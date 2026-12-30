# -*- coding: utf-8 -*-
"""混血架构测试：Python 编排 + Go 并发执行池 + C++ CPU worker。

需要本机有 g++ 与 go 才能构建混血组件；缺失时整组 skip（taskflow 其余测试仍可跑）。
"""
import json
import os
import queue
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from taskflow import GoScheduler, Runner, RunStore, Step, StepResult, WAITING
from taskflow.hybrid import normalize_job
from taskflow.state import STATUS_DONE, STATUS_FAILED, STATUS_WAITING

ROOT = Path(__file__).resolve().parents[1]


def _tool(name):
    if name == "g++":
        env = os.environ.get("TASKFLOW_GPP")
    elif name == "go":
        env = os.environ.get("TASKFLOW_GO")
    else:
        env = None
    return env or shutil.which(name)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    gpp = _tool("g++")
    go = _tool("go")
    if not gpp or not go:
        pytest.skip("缺少 g++ 或 go，跳过混血集成测试")
    out = tmp_path_factory.mktemp("hybrid_bin")
    exe = ".exe" if os.name == "nt" else ""
    cpp = out / ("cpu_worker" + exe)
    gobin = out / ("go_scheduler" + exe)
    r = subprocess.run([gpp, "-O3", "-std=c++17", "-o", str(cpp),
                        str(ROOT / "hybrid" / "cpp" / "cpu_worker.cpp")],
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("g++ 构建失败：" + (r.stderr or "")[-300:])
    r = subprocess.run([go, "build", "-o", str(gobin), "."],
                       cwd=str(ROOT / "hybrid" / "go_scheduler"),
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("go build 失败：" + (r.stderr or "")[-500:])
    return {"cpp": str(cpp), "go": str(gobin)}


def _fnv1a64(size, rounds):
    h = 14695981039346656037
    prime = 1099511628211
    mask = (1 << 64) - 1
    for _ in range(rounds):
        for i in range(size):
            h ^= (i * 31 + 7) & 0xFF
            h = (h * prime) & mask
    return "%016x" % h


class FakeScheduler:
    """可控的假 Go 调度器：按脚本返回结果（立即完成），用于测重试/降级/有界失败。"""

    def __init__(self, outcomes=None, workers=4, cpp_bin=None):
        self.outcomes = {k: list(v) for k, v in (outcomes or {}).items()}
        self.workers = workers
        self.cpp_bin = cpp_bin
        self.calls = []
        self._q = queue.Queue()

    def submit_job(self, job_id, job):
        self.calls.append((job_id, job))
        seq = self.outcomes.get(job_id)
        kind, payload = seq.pop(0) if seq else ("ok", {"id": job_id})
        if kind == "ok":
            self._q.put({"op": "result", "id": job_id, "ok": True,
                         "output": json.dumps(payload), "error": "",
                         "exit_code": 0, "elapsed_ms": 0})
        else:
            self._q.put({"op": "result", "id": job_id, "ok": False, "output": "",
                         "error": payload, "exit_code": 1, "elapsed_ms": 0})

    def get_event(self, timeout=None):
        try:
            return self._q.get(timeout=timeout)
        except queue.Empty:
            return None


def _sleep_steps(n, ms=100):
    return [Step("s%02d" % i, None, needs=[], job={"kind": "sleep", "ms": ms})
            for i in range(n)]


# --------------------------------------------------------------------------
# 端到端：Python plan → Go 并发池 → C++/Go 计算 → Python join → journal
# --------------------------------------------------------------------------
def test_hybrid_python_go_cpp_dag_and_idempotent(tmp_path, built):
    calls = []

    def plan(payload):
        calls.append("plan")
        return StepResult(data={"n": 2000})

    def join(payload):
        calls.append("join")
        prior = payload["prior"]
        return StepResult(data={"total": prior["p1"]["count"] + prior["p2"]["count"],
                                "jobs": sorted(prior)})

    steps = [
        Step("plan", plan, needs=[]),
        Step("p1", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 1000}),
        Step("p2", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 10000}),
        Step("h1", None, needs=["plan"], job={"kind": "go", "op": "hash", "size": 1000, "rounds": 3}),
        Step("join", join, needs=["p1", "p2", "h1"]),
    ]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=4) as sched:
        r = Runner(steps, tmp_path / "w", scheduler=sched, max_workers=4, fsync=False)
        st = r.run()
        assert st.status == STATUS_DONE
        assert sched.submitted == 3
        assert r.result_of("p1") == {"mode": "primes", "n": 1000, "count": 168, "sum": 76127}
        assert r.result_of("p2")["count"] == 1229
        assert r.result_of("h1") == {"op": "hash", "size": 1000, "rounds": 3,
                                     "hash": _fnv1a64(1000, 3), "bytes": 3000}
        assert r.result_of("join") == {"total": 168 + 1229, "jobs": ["h1", "p1", "p2"]}
        assert st.steps["p1"]["source"] == "hybrid:cpp"
        assert st.steps["h1"]["source"] == "hybrid:go"
        assert sorted(calls) == ["join", "plan"]
        assert len(st.steps) == 5

    store = RunStore(tmp_path / "w")
    try:
        loaded = store.load()
        lines = (tmp_path / "w" / "steps.jsonl").read_text(encoding="utf-8").splitlines()
    finally:
        store.close()
    assert loaded.status == STATUS_DONE and len(loaded.steps) == 5
    assert len([ln for ln in lines if ln.strip()]) == 5, "DONE 后 journal 应 compact 为每步一行"

    # 幂等复跑：Python 步骤跳过、Go/C++ 一次都不再调用
    calls.clear()
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=4) as sched2:
        r2 = Runner(steps, tmp_path / "w", scheduler=sched2, max_workers=4, fsync=False)
        st2 = r2.run()
        assert st2.status == STATUS_DONE and sched2.submitted == 0 and calls == []
        assert st2.steps["p1"]["key"] == st.steps["p1"]["key"]


def test_hybrid_hash_matches_python_reference(tmp_path, built):
    expected = _fnv1a64(4096, 3)
    steps = [
        Step("cpp_hash", None, needs=[], job={"kind": "cpp", "mode": "hash", "size": 4096, "rounds": 3}),
        Step("go_hash", None, needs=[], job={"kind": "go", "op": "hash", "size": 4096, "rounds": 3}),
    ]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        r = Runner(steps, tmp_path, scheduler=sched, max_workers=2, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("cpp_hash") == {"mode": "hash", "size": 4096, "rounds": 3,
                                       "hash": expected, "bytes": 12288}
    assert r.result_of("go_hash") == {"op": "hash", "size": 4096, "rounds": 3,
                                      "hash": expected, "bytes": 12288}


# --------------------------------------------------------------------------
# 并发：Go 池 sleep 控制变量测试 + C++ 真实 CPU 重活
# --------------------------------------------------------------------------
def test_hybrid_go_pool_concurrency_sleep(tmp_path, built):
    def run(workers, d):
        steps = _sleep_steps(8, 120)
        with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=workers) as sched:
            t0 = time.perf_counter()
            st = Runner(steps, d, scheduler=sched, max_workers=workers, fsync=False).run()
            dt = time.perf_counter() - t0
            return st, dt, sched.submitted

    st4, t4, sub4 = run(4, tmp_path / "w4")
    st1, t1, sub1 = run(1, tmp_path / "w1")
    assert st4.status == STATUS_DONE and st1.status == STATUS_DONE
    assert len(st4.steps) == 8 and len(st1.steps) == 8 and sub4 == 8 and sub1 == 8
    assert t4 < 0.85, "8×0.12s / 4 并发应约 0.3s，实际 %.3fs" % t4
    assert t1 > 0.85, "单 worker 串行应 ≥ 0.96s，实际 %.3fs" % t1
    assert t4 < t1 * 0.6


def test_hybrid_cpp_cpu_concurrency(tmp_path, built):
    def run(workers, d):
        steps = [Step("p%d" % i, None, needs=[],
                      job={"kind": "cpp", "mode": "hash", "size": 10000000, "rounds": 10})
                 for i in range(8)]
        with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=workers) as sched:
            t0 = time.perf_counter()
            r = Runner(steps, d, scheduler=sched, max_workers=workers, fsync=False)
            st = r.run()
            dt = time.perf_counter() - t0
            hashes = [r.result_of("p%d" % i)["hash"] for i in range(8)]
            return st, dt, hashes

    st1, t1, h1 = run(1, tmp_path / "w1")
    st8, t8, h8 = run(8, tmp_path / "w8")
    assert st1.status == STATUS_DONE and st8.status == STATUS_DONE
    assert h1 == h8 == ["e481fdedff14a325"] * 8
    assert t8 < t1 * 0.6, "8 个 CPU 重活并发应明显快于串行：serial=%.3fs parallel=%.3fs" % (t1, t8)


# --------------------------------------------------------------------------
# 失败/重试/降级/有界在途（FakeScheduler 精确控制）
# --------------------------------------------------------------------------
def test_hybrid_job_failure_retry_and_fallback_fake(tmp_path):
    def fb(payload):
        return StepResult(data={"fallback": True})

    fake = FakeScheduler({
        "j1": [("err", "boom1"), ("err", "boom2"), ("ok", {"v": 1})],
        "j2": [("err", "bad"), ("err", "bad")],
    })
    steps = [
        Step("j1", None, needs=[], job={"kind": "sleep", "ms": 1}, retries=2),
        Step("j2", None, needs=[], job={"kind": "sleep", "ms": 1}, retries=1, fallback=fb),
    ]
    tp = tmp_path / "trace.jsonl"
    st = Runner(steps, tmp_path / "w", scheduler=fake, max_workers=2,
                fsync=False, trace_path=str(tp)).run()
    assert st.status == STATUS_DONE
    assert st.steps["j1"]["attempts"] == 3 and st.steps["j1"]["data"] == {"v": 1}
    assert st.steps["j2"]["attempts"] == 2 and st.steps["j2"]["source"] == "fallback"
    assert st.steps["j2"]["data"] == {"fallback": True}
    assert [c[0] for c in fake.calls].count("j1") == 3
    assert [c[0] for c in fake.calls].count("j2") == 2
    events = [json.loads(ln) for ln in tp.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert sum(1 for e in events if e["event"] == "retry") == 3
    assert sum(1 for e in events if e["event"] == "fallback") == 1


def test_hybrid_failure_stops_queued_jobs_and_recovers_fake(tmp_path):
    fake = FakeScheduler({"j00": [("err", "boom")]})
    steps = [Step("j%02d" % i, None, needs=[], job={"kind": "sleep", "ms": 1}, retries=0)
             for i in range(10)]
    st = Runner(steps, tmp_path / "w", scheduler=fake, max_workers=2, fsync=False).run()
    assert st.status == STATUS_FAILED and "boom" in st.error
    assert len(fake.calls) == 2, "有界在途：失败后未开始的排队作业不应提交，实际 %d" % len(fake.calls)

    fake2 = FakeScheduler({})
    st2 = Runner(steps, tmp_path / "w", scheduler=fake2, max_workers=2, fsync=False).run()
    assert st2.status == STATUS_DONE and len(st2.steps) == 10
    # 恢复时只补跑 j00（失败）与未提交的 8 个作业；已完成的 j01 跳过
    assert len(fake2.calls) == 9, "应只补跑失败与未开始的作业，实际提交 %d" % len(fake2.calls)
    assert "j01" not in [c[0] for c in fake2.calls]


def test_hybrid_job_spec_changes_invalidate_key(tmp_path, built):
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        r1 = Runner([Step("p", None, needs=[], job={"kind": "cpp", "mode": "primes", "n": 1000})],
                    tmp_path / "w", scheduler=sched, max_workers=1, fsync=False)
        st1 = r1.run()
        assert st1.status == STATUS_DONE and r1.result_of("p")["count"] == 168
        r2 = Runner([Step("p", None, needs=[], job={"kind": "cpp", "mode": "primes", "n": 10000})],
                    tmp_path / "w", scheduler=sched, max_workers=1, fsync=False)
        st2 = r2.run()
        assert st2.status == STATUS_DONE and r2.result_of("p")["count"] == 1229
        assert sched.submitted == 2 and st2.steps["p"]["key"] != st1.steps["p"]["key"]


# --------------------------------------------------------------------------
# WAITING/审批、顺序↔并行 key、缓存
# --------------------------------------------------------------------------
def test_hybrid_waiting_then_approve(tmp_path, built):
    calls = {"gate": 0}

    def gate(payload):
        calls["gate"] += 1
        if not payload.get("approved"):
            return WAITING
        return StepResult(data={"approved": True, "note": payload.get("note")})

    steps = [Step("gate", gate, needs=[])]
    steps += [Step("j%d" % i, None, needs=["gate"], job={"kind": "sleep", "ms": 20}) for i in range(4)]
    steps.append(Step("join", lambda p: StepResult(data={"n": len(p["prior"])}),
                      needs=["j0", "j1", "j2", "j3"]))
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=4) as sched:
        r = Runner(steps, tmp_path / "w", scheduler=sched, max_workers=4, fsync=False)
        st = r.run()
        assert st.status == STATUS_WAITING and st.waiting_step == "gate"
        assert sched.submitted == 0, "gate 未批准前不应提交任何 Go 作业"
        r2 = Runner(steps, tmp_path / "w", scheduler=sched, max_workers=4, fsync=False)
        assert r2.approve("ok") is True
        st2 = r2.run()
        assert st2.status == STATUS_DONE and len(st2.steps) == 6
        assert sched.submitted == 4
        assert r2.result_of("gate") == {"approved": True, "note": "ok"}
        assert r2.result_of("join") == {"n": 4}
        assert calls["gate"] == 2


def test_hybrid_sequential_and_parallel_keys_match(tmp_path, built):
    steps = [
        Step("plan", lambda p: StepResult(data=1), needs=[]),
        Step("p1", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 1000}),
        Step("p2", None, needs=["plan"], job={"kind": "sleep", "ms": 5}),
        Step("join", lambda p: StepResult(data={"sum": p["prior"]["p1"]["count"] + p["prior"]["p2"]["ms"]}),
             needs=["p1", "p2"]),
    ]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=4) as s1:
        st1 = Runner(steps, tmp_path / "w", scheduler=s1, max_workers=1, fsync=False).run()
        assert st1.status == STATUS_DONE and s1.submitted == 2
        assert st1.steps["join"]["data"] == {"sum": 173}
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=4) as s2:
        st2 = Runner(steps, tmp_path / "w", scheduler=s2, max_workers=4, fsync=False).run()
        assert st2.status == STATUS_DONE and s2.submitted == 0
        assert st2.steps["join"]["key"] == st1.steps["join"]["key"]


def test_hybrid_cache_cross_workdir(tmp_path, built):
    steps = [
        Step("p1", None, needs=[], job={"kind": "cpp", "mode": "primes", "n": 1000}, cache=True),
        Step("h1", None, needs=[], job={"kind": "go", "op": "hash", "size": 100, "rounds": 2}, cache=True),
    ]
    cache_dir = str(tmp_path / "cache.jsonl")
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as s1:
        st1 = Runner(steps, tmp_path / "w1", cache_dir=cache_dir, scheduler=s1,
                     max_workers=2, fsync=False).run()
        assert st1.status == STATUS_DONE and s1.submitted == 2
        assert st1.steps["p1"]["source"] == "hybrid:cpp"
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as s2:
        st2 = Runner(steps, tmp_path / "w2", cache_dir=cache_dir, scheduler=s2,
                     max_workers=2, fsync=False).run()
        assert st2.status == STATUS_DONE and s2.submitted == 0
        assert st2.steps["p1"]["source"] == "cache" and st2.steps["h1"]["source"] == "cache"
        assert st2.total_tokens() == 0


def test_hybrid_backpressure_when_max_workers_exceeds_pool(tmp_path, built):
    """Go 池 1 worker、Runner max_workers=1500：1200 个作业 > jobs 队列容量 1024 也不应报“队列已满”。

    旧实现：Go 在 jobs channel 满时返回 ok=false（提交队列已满），超额提交会失败；
    现在 Go 阻塞提交（背压），worker 腾出位置后继续，Runner 的全部作业都能完成。
    """
    steps = [Step("b%04d" % i, None, needs=[], job={"kind": "sleep", "ms": 1})
             for i in range(1200)]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=1) as sched:
        r = Runner(steps, tmp_path / "bp", scheduler=sched, max_workers=1500, fsync=False)
        st = r.run()
        assert st.status == STATUS_DONE and len(st.steps) == 1200
        assert sched.submitted == 1200
        assert all(entry["data"] == {"op": "sleep", "ms": 1} for entry in st.steps.values())


# --------------------------------------------------------------------------
# 校验与协议故障
# --------------------------------------------------------------------------
def test_hybrid_job_validation(tmp_path):
    with pytest.raises(ValueError):
        Step("x", None)
    with pytest.raises(ValueError):
        Step("x", lambda p: 1, job={"kind": "sleep", "ms": 1})
    for bad in [
        {"kind": "cpp", "mode": "primes", "n": True},
        {"kind": "cpp", "mode": "primes", "n": 1},
        {"kind": "cpp", "mode": "primes", "n": 200000001},
        {"kind": "cpp", "mode": "nope"},
        {"kind": "go", "op": "hash", "size": "10", "rounds": 1},
        {"kind": "sleep", "ms": -1},
        {"kind": "sleep"},
        {"kind": "shell", "cmd": "whoami"},
        "sleep",
    ]:
        with pytest.raises(ValueError):
            Step("x", job=bad)
    # 白名单字段之外的多余键被丢弃（不会变成 argv/命令）
    assert normalize_job({"kind": "sleep", "ms": 5, "argv": ["rm", "-rf"]}) == {"kind": "sleep", "ms": 5}

    with pytest.raises(ValueError):
        Runner([Step("x", None, job={"kind": "sleep", "ms": 1})], tmp_path / "w0")
    with pytest.raises(ValueError):
        Runner([Step("x", None, job={"kind": "cpp", "mode": "primes", "n": 100})],
               tmp_path / "w1", scheduler=FakeScheduler(workers=1))


def test_go_scheduler_low_level_failure_and_ping(built):
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        assert sched.ping()["workers"] == 2
        sched.submit("bad", "cpp", {"bin": built["cpp"], "args": ["primes", "not-a-number"],
                                    "timeout_ms": 5000})
        msg = None
        deadline = time.time() + 10
        while time.time() < deadline:
            ev = sched.get_event(timeout=1.0)
            if ev is not None and ev.get("op") == "result" and ev.get("id") == "bad":
                msg = ev
                break
        assert msg is not None and msg["ok"] is False
        assert msg["exit_code"] == 2 and "不是整数" in msg["error"]
        assert sched.alive
        assert "go_scheduler" in sched.stderr_tail()
