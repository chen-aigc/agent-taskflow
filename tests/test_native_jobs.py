# -*- coding: utf-8 -*-
"""通用 JobKind / native worker 测试：行业自定义算子（C++/CUDA/任意可执行）可注册为 job kind。

native worker 契约：argv 启动（不经 shell）+ stdout 一行 JSON + 非 0 退出；Go 池与 Python 保底
都支持（硬超时、stdout/stderr 上限、失败语义一致）。C++ 参考 worker（hybrid/cpp/cpu_worker.cpp）
以 argv 方式注册为普通 job kind 验证；CUDA/GPU worker 是同一契约（见 docs/hybrid.md）。
"""
import json
import os
import sys
import time
from pathlib import Path

import pytest

from taskflow import (
    GoScheduler, PyScheduler, Runner, Step, StepResult, list_job_kinds, register_job_kind,
    unregister_job_kind,
)
from taskflow.jobs import job_to_wire
from taskflow.state import STATUS_DONE, STATUS_FAILED

WORKER_SRC = r'''
import json, sys, time
mode = sys.argv[1]
if mode == "sum_sq":
    n = int(sys.argv[2])
    print(json.dumps({"mode": "sum_sq", "n": n, "sum": sum(i * i for i in range(n))}))
elif mode == "sleep":
    time.sleep(float(sys.argv[2]))
    print(json.dumps({"mode": "sleep", "slept": float(sys.argv[2])}))
elif mode == "fail":
    print("boom", file=sys.stderr)
    sys.exit(3)
elif mode == "bad":
    print("not-json")
elif mode == "flood":
    sys.stdout.write("x" * (2 * 1024 * 1024))
elif mode == "mark":
    with open(sys.argv[2], "a", encoding="utf-8") as fh:
        fh.write("run\n")
    print(json.dumps({"mode": "mark", "ok": True}))
'''


@pytest.fixture()
def worker(tmp_path):
    p = tmp_path / "native_worker.py"
    p.write_text(WORKER_SRC, encoding="utf-8")
    return str(p)


@pytest.fixture()
def kinds():
    """注册自定义 kind 并在测试结束清理，避免污染全局注册表。"""
    registered = []

    def reg(name, normalize, argv, max_output=1 << 20):
        register_job_kind(name, normalize, argv, max_output=max_output)
        registered.append(name)
        return name

    yield reg
    for name in registered:
        unregister_job_kind(name)


def _sum_sq(kinds, worker):
    def normalize(job):
        n = job.get("n")
        if isinstance(n, bool) or not isinstance(n, int) or not (0 <= n <= 100000):
            raise ValueError("job.n 必须是 [0, 100000] 的整数：%r" % (n,))
        return {"n": n}

    return kinds("sum_sq", normalize,
                 lambda spec: [sys.executable, worker, "sum_sq", str(spec["n"])])


def _slow(kinds, worker):
    def normalize(job):
        secs = job.get("secs")
        if isinstance(secs, bool) or not isinstance(secs, (int, float)) or not (0 < secs <= 10):
            raise ValueError("job.secs 必须是 (0, 10] 的数值：%r" % (secs,))
        return {"secs": float(secs)}

    return kinds("slow_native", normalize,
                 lambda spec: [sys.executable, worker, "sleep", str(spec["secs"])])


def _mode_kind(kinds, worker, name, mode, max_output=1 << 20):
    return kinds(name, lambda job: {}, lambda spec: [sys.executable, worker, mode],
                 max_output=max_output)


def _one(sched, job_id, job, timeout_ms=None):
    if timeout_ms is None:
        sched.submit_job(job_id, job)
    else:
        sched.submit_job(job_id, job, timeout_ms=timeout_ms)
    ev = sched.get_event(timeout=20.0)
    assert ev is not None and ev.get("op") == "result" and ev.get("id") == job_id, ev
    return ev


def _fnv1a64(size, rounds):
    h = 14695981039346656037
    prime = 1099511628211
    mask = (1 << 64) - 1
    for _ in range(rounds):
        for i in range(size):
            h ^= (i * 31 + 7) & 0xFF
            h = (h * prime) & mask
    return "%016x" % h


# --------------------------------------------------------------------------
# 1) 注册/校验/argv/未知 kind/缺二进制/unregister
# --------------------------------------------------------------------------
def test_register_job_kind_validation_and_unknown_kind(kinds, worker, tmp_path):
    with pytest.raises(ValueError):
        register_job_kind("primes", lambda j: {}, lambda s: [sys.executable])   # 不能覆盖内置
    with pytest.raises(ValueError):
        register_job_kind("", lambda j: {}, lambda s: [sys.executable])
    with pytest.raises(TypeError):
        register_job_kind("bad", "not-callable", lambda s: [sys.executable])
    with pytest.raises(TypeError):
        register_job_kind("bad", lambda j: {}, None)
    for bad_max in (512, True, 10 ** 9):
        with pytest.raises(ValueError):
            register_job_kind("bad", lambda j: {}, lambda s: [sys.executable], max_output=bad_max)

    _sum_sq(kinds, worker)
    assert "sum_sq" in list_job_kinds()
    # 白名单：多余字段丢弃、kind 自动补上
    step = Step("a", None, needs=[], job={"kind": "sum_sq", "n": 10, "junk": "x", "argv": ["rm"]})
    assert step.job == {"kind": "sum_sq", "n": 10}
    for bad in ({"kind": "sum_sq", "n": "10"}, {"kind": "sum_sq", "n": -1},
                {"kind": "sum_sq", "n": True}, {"kind": "sum_sq", "n": 100001}, {"kind": "sum_sq"}):
        with pytest.raises(ValueError):
            Step("x", None, job=bad)
    kind, spec = job_to_wire({"kind": "sum_sq", "n": 10}, timeout_ms=5000)
    assert kind == "sum_sq"
    assert spec == {"mode": "oneshot", "argv": [sys.executable, worker, "sum_sq", "10"],
                    "timeout_ms": 5000, "max_output": 1 << 20}

    # 未知 kind：报错里提示 register_job_kind
    with pytest.raises(ValueError) as ei:
        Step("x", None, job={"kind": "no_such_kind"})
    assert "register_job_kind" in str(ei.value)

    # normalize 返回非 dict / 改 kind → 拒绝
    kinds("bad_norm", lambda job: "not-a-dict", lambda s: [sys.executable])
    with pytest.raises(ValueError):
        Step("x", None, job={"kind": "bad_norm"})
    kinds("bad_kind", lambda job: {"kind": "other"}, lambda s: [sys.executable])
    with pytest.raises(ValueError):
        Step("x", None, job={"kind": "bad_kind"})

    # worker 二进制不存在：Step 构造不报错（argv 在分发时才构造），job_to_wire/运行时报错
    missing = str(tmp_path / "missing_worker.exe")
    kinds("missing_bin", lambda job: {}, lambda s: [missing])
    with pytest.raises(ValueError) as ei:
        job_to_wire({"kind": "missing_bin"})
    assert "native worker 不存在" in str(ei.value)
    st = Runner([Step("m", None, needs=[], retries=0, job={"kind": "missing_bin"})],
                tmp_path / "w_missing", fsync=False).run()
    assert st.status == STATUS_FAILED and "native worker 不存在" in (st.error or "")

    # unregister 后不再可用
    assert unregister_job_kind("sum_sq") is True
    assert unregister_job_kind("sum_sq") is False
    with pytest.raises(ValueError):
        Step("x", None, job={"kind": "sum_sq", "n": 1})


# --------------------------------------------------------------------------
# 2) Runner 不传 scheduler：native job 走 Python 保底也能跑（含幂等）
# --------------------------------------------------------------------------
def test_native_job_runner_auto_python_fallback(kinds, worker, tmp_path):
    _sum_sq(kinds, worker)
    calls = []

    def plan(payload):
        calls.append("plan")
        return StepResult(data={"n": 10})

    def join(payload):
        calls.append("join")
        p = payload["prior"]
        return StepResult(data={"total": p["a"]["sum"] + p["b"]["sum"]})

    steps = [
        Step("plan", plan, needs=[]),
        Step("a", None, needs=["plan"], job={"kind": "sum_sq", "n": 10}),
        Step("b", None, needs=["plan"], job={"kind": "sum_sq", "n": 100}),
        Step("join", join, needs=["a", "b"]),
    ]
    wd = tmp_path / "w"
    r = Runner(steps, wd, fsync=False)           # 没有 scheduler，也没有 Go
    st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("a") == {"mode": "sum_sq", "n": 10, "sum": 285}
    assert r.result_of("b") == {"mode": "sum_sq", "n": 100, "sum": 328350}
    assert r.result_of("join") == {"total": 285 + 328350}
    assert st.steps["a"]["source"] == "native:sum_sq"
    assert st.steps["b"]["source"] == "native:sum_sq"
    assert sorted(calls) == ["join", "plan"]

    # 幂等复跑：job 不再执行（新 Runner 同 workdir，key 一致）
    calls.clear()
    st2 = Runner(steps, wd, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == []
    assert st2.steps["a"]["key"] == st.steps["a"]["key"]

    # 显式 PyScheduler + max_workers=2：并发执行 native worker
    steps2 = [Step("x", None, needs=[], job={"kind": "sum_sq", "n": 5}),
              Step("y", None, needs=[], job={"kind": "sum_sq", "n": 6})]
    with PyScheduler(workers=2) as sched:
        r2 = Runner(steps2, tmp_path / "w2", scheduler=sched, max_workers=2, fsync=False)
        st3 = r2.run()
    assert st3.status == STATUS_DONE and sched.submitted == 2
    assert r2.result_of("x")["sum"] == 30 and r2.result_of("y")["sum"] == 55


# --------------------------------------------------------------------------
# 3) 超时 → 重试 → fallback / failed（Python 引擎，native worker 硬超时杀进程）
# --------------------------------------------------------------------------
def test_native_job_timeout_retry_fallback(kinds, worker, tmp_path):
    _slow(kinds, worker)
    with PyScheduler(workers=1) as sched:
        ev = _one(sched, "t", {"kind": "slow_native", "secs": 5}, timeout_ms=150)
        assert ev["ok"] is False and ev["error"] == "native 超时（150ms）"

    fb_calls = []

    def fb(payload):
        fb_calls.append(payload["prior"])
        return {"fallback": True}

    steps = [Step("s", None, needs=[], timeout=0.15, retries=1, retry_delay=0.02, fallback=fb,
                  job={"kind": "slow_native", "secs": 5})]
    t0 = time.perf_counter()
    r = Runner(steps, tmp_path / "w_fb", fsync=False)
    st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("s") == {"fallback": True}
    assert st.steps["s"]["source"] == "fallback" and st.steps["s"]["attempts"] == 2
    assert len(fb_calls) == 1 and time.perf_counter() - t0 < 5.0

    steps2 = [Step("s", None, needs=[], timeout=0.15, retries=0,
                   job={"kind": "slow_native", "secs": 5})]
    st2 = Runner(steps2, tmp_path / "w_fail", fsync=False).run()
    assert st2.status == STATUS_FAILED
    assert "native 超时（150ms）" in (st2.error or "")


# --------------------------------------------------------------------------
# 4) worker 失败模式（Python 引擎）：非 0 退出 / 非 JSON / 输出洪泛 / 未知 kind
# --------------------------------------------------------------------------
def test_native_job_worker_failures_python_engine(kinds, worker):
    _sum_sq(kinds, worker)
    _mode_kind(kinds, worker, "fail_native", "fail")
    _mode_kind(kinds, worker, "bad_native", "bad")
    _mode_kind(kinds, worker, "flood_native", "flood")
    with PyScheduler(workers=1) as sched:
        ev = _one(sched, "f", {"kind": "fail_native"})
        assert ev["ok"] is False and "native 退出码 3" in ev["error"] and "boom" in ev["error"]
        ev = _one(sched, "b", {"kind": "bad_native"})
        assert ev["ok"] is False and ev["error"] == "native 输出不是合法 JSON"
        t0 = time.perf_counter()
        ev = _one(sched, "o", {"kind": "flood_native"})
        assert ev["ok"] is False and ev["error"] == "native 输出超过限制（stdout 1048576 / stderr 65536 字节）"
        assert time.perf_counter() - t0 < 10.0
        # 低层坏请求：未知 kind / argv 缺二进制 → ok=false，worker 不死
        sched.submit("u", "unknown_kind", {})
        ev = sched.get_event(timeout=10.0)
        assert ev["ok"] is False and "不支持的 job kind" in ev["error"]
        sched.submit("m", "any_native", {"argv": [str(Path("/nonexistent/tf_x"))],
                                         "timeout_ms": 2000})
        ev = sched.get_event(timeout=10.0)
        assert ev["ok"] is False and "无法启动 native worker" in ev["error"]
        ev = _one(sched, "ok", {"kind": "sum_sq", "n": 3})
        assert ev["ok"] is True and json.loads(ev["output"])["sum"] == 5


# --------------------------------------------------------------------------
# 5) Go 引擎：与 Python 引擎输出一致 + 超时/失败/洪泛文案一致
# --------------------------------------------------------------------------
def test_native_job_go_engine_parity_and_errors(kinds, worker, built, tmp_path):
    _sum_sq(kinds, worker)
    _slow(kinds, worker)
    _mode_kind(kinds, worker, "fail_native", "fail")
    _mode_kind(kinds, worker, "bad_native", "bad")
    _mode_kind(kinds, worker, "flood_native", "flood")
    with GoScheduler(built["go"], workers=2) as go, PyScheduler(workers=2) as py:
        for i, n in enumerate((0, 3, 10, 1234)):
            eg = _one(go, "g%d" % i, {"kind": "sum_sq", "n": n})
            ep = _one(py, "p%d" % i, {"kind": "sum_sq", "n": n})
            assert eg["ok"] is True and ep["ok"] is True, (eg, ep)
            assert json.loads(eg["output"]) == json.loads(ep["output"])
            assert eg["kind"] == ep["kind"] == "sum_sq"

        eg = _one(go, "to", {"kind": "slow_native", "secs": 5}, timeout_ms=150)
        ep = _one(py, "to", {"kind": "slow_native", "secs": 5}, timeout_ms=150)
        assert eg["ok"] is False and ep["ok"] is False
        assert eg["error"] == ep["error"] == "native 超时（150ms）"

        for sched in (go, py):
            ev = _one(sched, "f", {"kind": "fail_native"})
            assert ev["ok"] is False and "native 退出码 3" in ev["error"] and "boom" in ev["error"]
            ev = _one(sched, "b", {"kind": "bad_native"})
            assert ev["ok"] is False and ev["error"] == "native 输出不是合法 JSON"
            ev = _one(sched, "o", {"kind": "flood_native"})
            assert ev["ok"] is False
            assert ev["error"] == "native 输出超过限制（stdout 1048576 / stderr 65536 字节）"

    # Runner + GoScheduler：native kind 的 source 记为 native:<kind>
    steps = [Step("a", None, needs=[], job={"kind": "sum_sq", "n": 10}),
             Step("b", None, needs=["a"], job={"kind": "sum_sq", "n": 4})]
    with GoScheduler(built["go"], workers=2) as sched:
        r = Runner(steps, tmp_path / "w_runner", scheduler=sched, max_workers=2, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE
    assert st.steps["a"]["source"] == "native:sum_sq"
    assert r.result_of("b")["sum"] == 14


# --------------------------------------------------------------------------
# 6) C++ 参考 worker（hybrid/cpp/cpu_worker.cpp）注册为普通 job kind（Go 与 Python 引擎都行）
# --------------------------------------------------------------------------
def test_cpp_worker_registered_as_job_kind(kinds, cpp_worker, built, tmp_path):
    def norm_primes(job):
        n = job.get("n")
        if isinstance(n, bool) or not isinstance(n, int) or not (2 <= n <= 200000000):
            raise ValueError("job.n 必须是 [2, 200000000] 的整数：%r" % (n,))
        return {"n": n}

    def norm_hash(job):
        size, rounds = job.get("size"), job.get("rounds")
        if isinstance(size, bool) or not isinstance(size, int) or not (1 <= size <= 50000000):
            raise ValueError("job.size 必须是 [1, 50000000] 的整数：%r" % (size,))
        if isinstance(rounds, bool) or not isinstance(rounds, int) or not (1 <= rounds <= 100000):
            raise ValueError("job.rounds 必须是 [1, 100000] 的整数：%r" % (rounds,))
        return {"size": size, "rounds": rounds}

    kinds("cpp_primes", norm_primes, lambda s: [cpp_worker, "primes", str(s["n"])])
    kinds("cpp_hash", norm_hash,
          lambda s: [cpp_worker, "hash", str(s["size"]), str(s["rounds"])])

    def build_steps():
        return [
            Step("p", None, needs=[], job={"kind": "cpp_primes", "n": 100000}),
            Step("h", None, needs=[], job={"kind": "cpp_hash", "size": 4096, "rounds": 3}),
        ]

    # Go 引擎
    with GoScheduler(built["go"], workers=2) as sched:
        r = Runner(build_steps(), tmp_path / "w_go", scheduler=sched, max_workers=2, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("p")["count"] == 9592 and r.result_of("p")["sum"] == 454396537
    assert r.result_of("h")["hash"] == _fnv1a64(4096, 3)
    assert st.steps["p"]["source"] == "native:cpp_primes"
    assert st.steps["h"]["source"] == "native:cpp_hash"

    # Python 保底引擎（不传 scheduler）：同一 C++ worker 也能跑
    r2 = Runner(build_steps(), tmp_path / "w_py", fsync=False)
    st2 = r2.run()
    assert st2.status == STATUS_DONE
    assert r2.result_of("p") == r.result_of("p")
    assert r2.result_of("h") == r.result_of("h")
    assert st2.steps["p"]["source"] == "native:cpp_primes"

    # C++ worker 超时：Go 侧硬杀
    steps_to = [Step("to", None, needs=[], timeout=0.02, retries=0,
                     job={"kind": "cpp_hash", "size": 20000000, "rounds": 5000})]
    with GoScheduler(built["go"], workers=1) as sched3:
        st3 = Runner(steps_to, tmp_path / "w_to", scheduler=sched3, max_workers=1, fsync=False).run()
    assert st3.status == STATUS_FAILED and "native 超时（20ms）" in (st3.error or "")


# --------------------------------------------------------------------------
# 7) 并行 native worker + 幂等 + 跨引擎缓存
# --------------------------------------------------------------------------
def test_native_job_parallel_and_idempotent(kinds, worker, built, tmp_path):
    _slow(kinds, worker)

    def norm_mark(job):
        path = job.get("path")
        if not isinstance(path, str) or not path:
            raise ValueError("job.path 必须是非空字符串")
        return {"path": path}

    kinds("mark_native", norm_mark, lambda s: [sys.executable, worker, "mark", s["path"]])

    # 并发：4 个 0.4s 的 native worker；串行需 1.6s
    steps = [Step("s%d" % i, None, needs=[], job={"kind": "slow_native", "secs": 0.4})
             for i in range(4)]
    with GoScheduler(built["go"], workers=4) as sched:
        t0 = time.perf_counter()
        st = Runner(steps, tmp_path / "w_par_go", scheduler=sched, max_workers=4, fsync=False).run()
        dt_go = time.perf_counter() - t0
    assert st.status == STATUS_DONE and dt_go < 1.35, "Go 4 并发 native 应约 0.45s，实际 %.3fs" % dt_go
    with PyScheduler(workers=4) as sched:
        t0 = time.perf_counter()
        st = Runner(steps, tmp_path / "w_par_py", scheduler=sched, max_workers=4, fsync=False).run()
        dt_py = time.perf_counter() - t0
    assert st.status == STATUS_DONE and dt_py < 1.35, "Python 4 并发 native 应约 0.45s，实际 %.3fs" % dt_py

    # 幂等 + 缓存：worker 每次运行会写 marker 文件；复跑/缓存命中不重复执行
    marker = tmp_path / "marker.txt"
    mark_steps = [Step("m", None, needs=[], cache=True,
                       job={"kind": "mark_native", "path": str(marker)})]
    cache_dir = tmp_path / "cache"
    with GoScheduler(built["go"], workers=1) as sched:
        r = Runner(mark_steps, tmp_path / "w_mark", cache_dir=cache_dir, scheduler=sched,
                   max_workers=1, fsync=False)
        assert r.run().status == STATUS_DONE
        assert marker.read_text(encoding="utf-8").count("run") == 1
        assert r.run().status == STATUS_DONE
        assert marker.read_text(encoding="utf-8").count("run") == 1
    # 跨引擎缓存命中：Python 保底 + 新 workdir，同 key → source=cache，marker 仍 1 行
    with PyScheduler(workers=1) as sched:
        r2 = Runner(mark_steps, tmp_path / "w_mark2", cache_dir=cache_dir, scheduler=sched,
                    max_workers=1, fsync=False)
        st2 = r2.run()
    assert st2.status == STATUS_DONE
    assert st2.steps["m"]["source"] == "cache"
    assert marker.read_text(encoding="utf-8").count("run") == 1
