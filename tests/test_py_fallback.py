# -*- coding: utf-8 -*-
"""Python 保底执行器测试：没有 Go 二进制/工具链时，job 步骤仍可运行。

覆盖：内置操作与 Go 同值、自动/显式回退、并发 sleep、参数校验、超时、Runner 重试/降级、
open_scheduler 选择逻辑、以及（有 Go 时）Python 与 Go 结果/错误文案逐项对拍。
"""
import json
import time

import pytest

from taskflow import GoScheduler, PyScheduler, Runner, Step, StepResult, open_scheduler
from taskflow.state import STATUS_DONE, STATUS_FAILED


def _one(sched, job_id, job, timeout_ms=None):
    if timeout_ms is None:
        sched.submit_job(job_id, job)
    else:
        sched.submit_job(job_id, job, timeout_ms=timeout_ms)
    ev = sched.get_event(timeout=20.0)
    assert ev is not None and ev.get("op") == "result" and ev.get("id") == job_id, ev
    return ev


# --------------------------------------------------------------------------
# 1) 纯 Python 内置操作的确定性输出（不依赖 Go）
# --------------------------------------------------------------------------
def test_py_scheduler_golden_outputs():
    with PyScheduler(workers=2) as sched:
        assert sched.backend == "python" and sched.workers == 2 and sched.alive
        assert sched.ping()["workers"] == 2
        rows = [
            ({"kind": "primes", "n": 2}, {"mode": "primes", "n": 2, "count": 1, "sum": 2}),
            ({"kind": "primes", "n": 10}, {"mode": "primes", "n": 10, "count": 4, "sum": 17}),
            ({"kind": "primes", "n": 1000}, {"mode": "primes", "n": 1000, "count": 168, "sum": 76127}),
            ({"kind": "primes", "n": 1000000},
             {"mode": "primes", "n": 1000000, "count": 78498, "sum": 37550402023}),
            ({"kind": "hash", "size": 1024, "rounds": 3},
             {"mode": "hash", "size": 1024, "rounds": 3, "hash": "fc3a7d5677125325", "bytes": 3072}),
            ({"kind": "sleep", "ms": 5}, {"mode": "sleep", "ms": 5}),
        ]
        for i, (job, expected) in enumerate(rows):
            ev = _one(sched, "j%d" % i, job)
            assert ev["ok"] is True, ev
            assert json.loads(ev["output"]) == expected
            assert ev["kind"] == job["kind"] and ev["exit_code"] == 0
            assert isinstance(ev["elapsed_ms"], int) and ev["error"] == ""
        assert sched.submitted == len(rows)
    assert sched.alive is False


# --------------------------------------------------------------------------
# 2) Runner 不传 scheduler → 自动用 PyScheduler 保底（含幂等复跑）
# --------------------------------------------------------------------------
def test_runner_auto_python_fallback_and_idempotent(tmp_path):
    calls = []

    def plan(payload):
        calls.append("plan")
        return StepResult(data={"n": 1000})

    def join(payload):
        calls.append("join")
        prior = payload["prior"]
        return StepResult(data={"count": prior["p1"]["count"],
                                "hash": prior["h1"]["hash"], "jobs": sorted(prior)})

    steps = [
        Step("plan", plan, needs=[]),
        Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 1000}),
        Step("h1", None, needs=["plan"], job={"kind": "hash", "size": 1024, "rounds": 3}),
        Step("join", join, needs=["p1", "h1"]),
    ]
    wd = tmp_path / "w"
    r = Runner(steps, wd, fsync=False)          # 没有 scheduler，也没有 Go
    st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("p1") == {"mode": "primes", "n": 1000, "count": 168, "sum": 76127}
    assert r.result_of("h1") == {"mode": "hash", "size": 1024, "rounds": 3,
                                 "hash": "fc3a7d5677125325", "bytes": 3072}
    assert r.result_of("join") == {"count": 168, "hash": "fc3a7d5677125325", "jobs": ["h1", "p1"]}
    assert st.steps["p1"]["source"] == "python:primes"
    assert st.steps["h1"]["source"] == "python:hash"
    assert sorted(calls) == ["join", "plan"]

    # 幂等复跑：Python 步骤与 job 步骤都不再执行（新 Runner 同 workdir）
    calls.clear()
    st2 = Runner(steps, wd, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == []
    assert st2.steps["p1"]["key"] == st.steps["p1"]["key"]
    assert st2.steps["join"]["data"] == {"count": 168, "hash": "fc3a7d5677125325", "jobs": ["h1", "p1"]}


# --------------------------------------------------------------------------
# 3) 并发 sleep：Python 线程池同样受 workers 限制（sleep 释放 GIL）
# --------------------------------------------------------------------------
def test_py_scheduler_parallel_sleep(tmp_path):
    def run(workers, d):
        steps = [Step("s%02d" % i, None, needs=[], job={"kind": "sleep", "ms": 120})
                 for i in range(8)]
        with PyScheduler(workers=workers) as sched:
            t0 = time.perf_counter()
            st = Runner(steps, d, scheduler=sched, max_workers=workers, fsync=False).run()
            return st, time.perf_counter() - t0, sched.submitted

    st4, t4, sub4 = run(4, tmp_path / "w4")
    st1, t1, sub1 = run(1, tmp_path / "w1")
    assert st4.status == STATUS_DONE and st1.status == STATUS_DONE
    assert len(st4.steps) == 8 and len(st1.steps) == 8 and sub4 == 8 and sub1 == 8
    assert all(st4.steps["s%02d" % i]["source"] == "python:sleep" for i in range(8))
    assert t4 < 0.85, "8×0.12s / 4 并发应约 0.25s，实际 %.3fs" % t4
    assert t1 > 0.85, "单 worker 串行应 ≥ 0.96s，实际 %.3fs" % t1


# --------------------------------------------------------------------------
# 4) 低层校验：与 Go 同文案；坏 spec 回 ok=false 而不是打崩 worker
# --------------------------------------------------------------------------
def test_py_scheduler_validation_errors():
    with PyScheduler(workers=1) as sched:
        with pytest.raises(ValueError):
            sched.submit("", "sleep", {"ms": 0})
        with pytest.raises(ValueError):
            sched.submit_job("x", {"kind": "nope"})
        cases = [
            ("primes", {"n": -5}, "primes 参数越界: n=-5（要求 2 ≤ n ≤ 200000000）"),
            ("primes", {"n": 200000001}, "primes 参数越界: n=200000001（要求 2 ≤ n ≤ 200000000）"),
            ("primes", {"n": "1000"}, "spec 非法"),
            ("hash", {"size": 0, "rounds": 1}, "hash 参数越界: size=0 rounds=1"),
            ("hash", {"size": 1, "rounds": 0}, "hash 参数越界: size=1 rounds=0"),
            ("sleep", {"ms": -1}, "sleep 参数越界: ms=-1"),
            ("sleep", {"ms": 3600001}, "sleep 参数越界: ms=3600001"),
            ("nope", {}, '不支持的 job kind: "nope"（固定内置：primes / hash / sleep）'),
        ]
        for i, (kind, spec, expected) in enumerate(cases):
            sched.submit("bad%d" % i, kind, spec)
            ev = sched.get_event(timeout=10.0)
            assert ev is not None and ev["ok"] is False, ev
            assert expected in ev["error"], (expected, ev["error"])
            assert ev["output"] == ""
        # 校验失败后 worker 仍健康，后续合法作业正常
        ev = _one(sched, "ok", {"kind": "sleep", "ms": 0})
        assert ev["ok"] is True
    with pytest.raises(RuntimeError):
        sched.submit("late", "sleep", {"ms": 0})
    with pytest.raises(RuntimeError):
        sched.ping()


# --------------------------------------------------------------------------
# 5) 超时：primes / hash / sleep 各自协作检查 deadline，文案与 Go 一致
# --------------------------------------------------------------------------
def test_py_scheduler_timeouts():
    with PyScheduler(workers=2, job_timeout_ms=600000) as sched:
        t0 = time.perf_counter()
        ev = _one(sched, "s", {"kind": "sleep", "ms": 500}, timeout_ms=40)
        assert ev["ok"] is False and ev["error"] == "sleep 超时（40ms）"
        ev = _one(sched, "p", {"kind": "primes", "n": 80000000}, timeout_ms=40)
        assert ev["ok"] is False and ev["error"] == "primes 超时（40ms）"
        ev = _one(sched, "h", {"kind": "hash", "size": 50000000, "rounds": 1000}, timeout_ms=50)
        assert ev["ok"] is False and ev["error"] == "hash 超时（50ms）"
        assert time.perf_counter() - t0 < 10.0
        # 超时后同一 worker 仍可继续干活
        ev = _one(sched, "ok", {"kind": "primes", "n": 1000})
        assert ev["ok"] is True


# --------------------------------------------------------------------------
# 6) Runner 层：超时 → 重试 → fallback → failed（全走 Python 保底）
# --------------------------------------------------------------------------
def test_py_runner_timeout_retry_and_fallback(tmp_path):
    fb_calls = []

    def fb(payload):
        fb_calls.append(payload["prior"])
        return {"fallback": True}

    steps = [Step("s", None, needs=[], timeout=0.04, retries=1, retry_delay=0.01,
                  fallback=fb, job={"kind": "sleep", "ms": 500})]
    r = Runner(steps, tmp_path / "w_fb", fsync=False)
    st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("s") == {"fallback": True}
    assert st.steps["s"]["source"] == "fallback"
    assert st.steps["s"]["attempts"] == 2
    assert len(fb_calls) == 1

    steps2 = [Step("s", None, needs=[], timeout=0.04, retries=0,
                   job={"kind": "sleep", "ms": 500})]
    st2 = Runner(steps2, tmp_path / "w_fail", fsync=False).run()
    assert st2.status == STATUS_FAILED
    assert "sleep 超时（40ms）" in (st2.error or "")


# --------------------------------------------------------------------------
# 7) open_scheduler：Go 可用就用 Go；缺失/启动失败退回 Python（可关闭）
# --------------------------------------------------------------------------
def test_open_scheduler_chooses_go_or_python(tmp_path, built):
    s = open_scheduler(go_bin=None)
    try:
        assert isinstance(s, PyScheduler) and s.backend == "python"
        assert s.fallback_reason == "未提供 go_bin"
    finally:
        s.close()

    missing = tmp_path / "missing_go_scheduler.exe"
    with open_scheduler(go_bin=str(missing), workers=2) as s:
        assert isinstance(s, PyScheduler) and s.workers == 2
        assert "不存在" in s.fallback_reason
        assert _one(s, "x", {"kind": "primes", "n": 10})["ok"] is True
    with pytest.raises(FileNotFoundError):
        open_scheduler(go_bin=str(missing), python_fallback=False)

    broken = tmp_path / ("broken_scheduler.exe" if __import__("os").name == "nt" else "broken_scheduler")
    broken.write_text("not an executable", encoding="utf-8")
    with open_scheduler(go_bin=str(broken), workers=1) as s:
        assert isinstance(s, PyScheduler) and "启动失败" in s.fallback_reason
    with pytest.raises(Exception):
        open_scheduler(go_bin=str(broken), python_fallback=False)

    with open_scheduler(go_bin=built["go"], workers=2) as s:
        assert isinstance(s, GoScheduler) and s.backend == "go"
        ev = _one(s, "g", {"kind": "hash", "size": 1024, "rounds": 3})
        assert ev["ok"] is True and json.loads(ev["output"])["hash"] == "fc3a7d5677125325"


# --------------------------------------------------------------------------
# 8) Python 与 Go 对拍：同一 job 的输出、超时与参数错误文案一致
# --------------------------------------------------------------------------
def test_python_and_go_outputs_match(built):
    jobs = [
        {"kind": "primes", "n": 2},
        {"kind": "primes", "n": 10},
        {"kind": "primes", "n": 1000},
        {"kind": "primes", "n": 100000},
        {"kind": "hash", "size": 1024, "rounds": 3},
        {"kind": "hash", "size": 4096, "rounds": 7},
        {"kind": "sleep", "ms": 5},
    ]
    with GoScheduler(built["go"], workers=2) as go, PyScheduler(workers=2) as py:
        for i, job in enumerate(jobs):
            eg = _one(go, "j%d" % i, job)
            ep = _one(py, "j%d" % i, job)
            assert eg["ok"] is True and ep["ok"] is True, (eg, ep)
            assert json.loads(eg["output"]) == json.loads(ep["output"]), job
            assert eg["kind"] == ep["kind"]
        # 超时文案一致
        eg = _one(go, "to", {"kind": "sleep", "ms": 300}, timeout_ms=30)
        ep = _one(py, "to", {"kind": "sleep", "ms": 300}, timeout_ms=30)
        assert eg["ok"] is False and ep["ok"] is False
        assert eg["error"] == ep["error"] == "sleep 超时（30ms）"
        # 参数越界文案一致
        for sched, jid in ((go, "bad_go"), (py, "bad_py")):
            sched.submit(jid, "primes", {"n": 200000001})
        eg, ep = go.get_event(timeout=10.0), py.get_event(timeout=10.0)
        assert eg["ok"] is False and ep["ok"] is False
        assert eg["error"] == ep["error"]
