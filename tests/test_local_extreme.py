# -*- coding: utf-8 -*-
"""本地极致增强测试：Step timeout / retry backoff+jitter / version 失效（Python + 混血 job）。"""
import time

import pytest

from taskflow import GoScheduler, Runner, Step, StepResult
from taskflow.state import STATUS_DONE, STATUS_FAILED


def test_step_timeout_python_and_fallback(tmp_path):
    t0 = time.perf_counter()
    st = Runner([Step("slow", lambda p: (time.sleep(0.30), {"x": 1})[1], needs=[],
                     timeout=0.06, retries=0)], tmp_path / "w1", fsync=False).run()
    dt = time.perf_counter() - t0
    assert st.status == STATUS_FAILED and "步骤超时" in (st.error or "")
    assert dt < 0.25, "timeout=0.06 应在约 0.06s 返回，实际 %.3fs" % dt

    st2 = Runner([Step("fast", lambda p: StepResult(data={"ok": True}), needs=[],
                      timeout=1.0)], tmp_path / "w2", fsync=False).run()
    assert st2.status == STATUS_DONE

    st3 = Runner([Step("slow2", lambda p: (time.sleep(0.30), 1)[1], needs=[], timeout=0.05,
                      retries=0, fallback=lambda p: StepResult(data={"fallback": True}))],
                 tmp_path / "w3", fsync=False).run()
    assert st3.status == STATUS_DONE
    assert st3.steps["slow2"]["source"] == "fallback" and st3.steps["slow2"]["data"] == {"fallback": True}

    # 并行模式下同样生效
    steps = [Step("s1", lambda p: (time.sleep(0.30), 1)[1], needs=[], timeout=0.05, retries=0),
             Step("s2", lambda p: StepResult(data=2), needs=[])]
    st4 = Runner(steps, tmp_path / "w4", max_workers=2, fsync=False).run()
    assert st4.status == STATUS_FAILED and "s1" in (st4.error or "") and "步骤超时" in (st4.error or "")


def test_step_timeout_job_real(tmp_path, built):
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2, job_timeout_ms=600000) as sched:
        t0 = time.perf_counter()
        st = Runner([Step("sleep_to", None, needs=[], timeout=0.06, retries=0,
                          job={"kind": "sleep", "ms": 400})],
                    tmp_path / "w_sleep", scheduler=sched, max_workers=2, fsync=False).run()
        dt = time.perf_counter() - t0
        assert st.status == STATUS_FAILED and "sleep 超时（60ms）" in (st.error or "")
        assert dt < 0.4

        st = Runner([Step("cpp_to", None, needs=[], timeout=0.04, retries=0,
                          job={"kind": "cpp", "mode": "primes", "n": 80000000})],
                    tmp_path / "w_cpp", scheduler=sched, max_workers=2, fsync=False).run()
        assert st.status == STATUS_FAILED and "cpp 超时（40ms）" in (st.error or "")

        st = Runner([Step("go_to", None, needs=[], timeout=0.05, retries=0,
                          job={"kind": "go", "op": "hash", "size": 50000000, "rounds": 1000})],
                    tmp_path / "w_go", scheduler=sched, max_workers=2, fsync=False).run()
        assert st.status == STATUS_FAILED and "go 计算超时（50ms）" in (st.error or "")

        # 超时内正常完成，且调度器默认 job_timeout_ms=600000 不受影响
        st = Runner([Step("ok_job", None, needs=[], timeout=1.5,
                          job={"kind": "sleep", "ms": 10})],
                    tmp_path / "w_ok", scheduler=sched, max_workers=1, fsync=False).run()
        assert st.status == STATUS_DONE and sched.alive


def test_step_retry_backoff_python(tmp_path):
    calls = []

    def flaky(payload):
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("boom %d" % len(calls))
        return StepResult(data={"ok": True})

    r = Runner([Step("f", flaky, needs=[], retries=2, retry_delay=0.05, retry_backoff=2.0,
                     retry_max_delay=1.0, retry_jitter=0.0)],
               tmp_path / "w", fsync=False)
    t0 = time.perf_counter()
    st = r.run()
    dt = time.perf_counter() - t0
    assert st.status == STATUS_DONE and st.steps["f"]["attempts"] == 3 and len(calls) == 3
    assert 0.13 <= dt < 1.0, "应等待 0.05+0.10s 退避，实际 %.3fs" % dt
    delays = [round(x["delay"], 3) for x in r.trace.rows if x.get("event") == "retry"]
    assert delays == [0.05, 0.1], delays

    # retry_max_delay 封顶
    calls2 = []

    def flaky2(payload):
        calls2.append(1)
        if len(calls2) < 3:
            raise RuntimeError("boom")
        return StepResult(data=2)

    r2 = Runner([Step("g", flaky2, needs=[], retries=2, retry_delay=0.04, retry_backoff=10.0,
                      retry_max_delay=0.06, retry_jitter=0.0)],
                tmp_path / "w2", fsync=False)
    st2 = r2.run()
    delays2 = [round(x["delay"], 3) for x in r2.trace.rows if x.get("event") == "retry"]
    assert st2.status == STATUS_DONE and delays2 == [0.04, 0.06], delays2

    # jitter 在 [base*(1-j), base*(1+j)] 范围内；只影响等待时间，不影响结果
    calls3 = []

    def flaky3(payload):
        calls3.append(1)
        if len(calls3) < 2:
            raise RuntimeError("boom")
        return StepResult(data=3)

    r3 = Runner([Step("h", flaky3, needs=[], retries=1, retry_delay=0.05, retry_jitter=0.5)],
                tmp_path / "w3", fsync=False)
    st3 = r3.run()
    d3 = [x["delay"] for x in r3.trace.rows if x.get("event") == "retry"][0]
    assert st3.status == STATUS_DONE and 0.025 <= d3 <= 0.075, d3


def test_step_retry_backoff_job_and_fallback(tmp_path, built):
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2, job_timeout_ms=600000) as sched:
        step = Step("j", None, needs=[], timeout=0.05, retries=2, retry_delay=0.05,
                    retry_backoff=2.0, retry_max_delay=1.0, retry_jitter=0.0,
                    fallback=lambda p: StepResult(data={"fb": True}),
                    job={"kind": "sleep", "ms": 400})
        r = Runner([step], tmp_path / "w", scheduler=sched, max_workers=2, fsync=False)
        t0 = time.perf_counter()
        st = r.run()
        dt = time.perf_counter() - t0
        assert st.status == STATUS_DONE
        assert st.steps["j"]["attempts"] == 3 and st.steps["j"]["source"] == "fallback"
        assert st.steps["j"]["data"] == {"fb": True}
        delays = [round(x["delay"], 3) for x in r.trace.rows if x.get("event") == "retry"]
        assert delays == [0.05, 0.1], delays
        assert 0.28 <= dt < 1.5, "3 次 50ms 超时 + 0.05/0.10 退避，实际 %.3fs" % dt
        assert sched.alive


def test_step_version_invalidates_runs_cache_and_jobs(tmp_path, built):
    calls = []

    def fn(payload):
        calls.append(1)
        return StepResult(data={"n": len(calls)})

    def mk(ver):
        return [Step("a", fn, needs=[], version=ver), Step("b", fn, needs=["a"], version=ver)]

    wd = tmp_path / "w"
    assert Runner(mk("v1"), wd, max_workers=1, fsync=False).run().status == STATUS_DONE
    assert len(calls) == 2
    assert Runner(mk("v1"), wd, max_workers=1, fsync=False).run().status == STATUS_DONE
    assert len(calls) == 2, "同 version 应按输入 key 幂等跳过"
    st_v2 = Runner(mk("v2"), wd, max_workers=1, fsync=False).run()
    assert st_v2.status == STATUS_DONE and len(calls) == 4, "version 变化应让步骤重跑"

    # 顺序 ↔ 并行 key 一致（同 version）
    calls.clear()
    wd2 = tmp_path / "wp"
    assert Runner(mk("v3"), wd2, max_workers=1, fsync=False).run().status == STATUS_DONE
    assert len(calls) == 2
    assert Runner(mk("v3"), wd2, max_workers=4, fsync=False).run().status == STATUS_DONE
    assert len(calls) == 2, "顺序跑完后并行续跑应全部跳过"

    # 缓存：version 进 key → 改 version 缓存失效；不变则跨 workdir 命中
    calls.clear()
    cache = str(tmp_path / "c.jsonl")

    def cstep(ver):
        return [Step("a", fn, needs=[], cache=True, version=ver)]

    st = Runner(cstep("c1"), tmp_path / "wc1", cache_dir=cache, fsync=False).run()
    assert st.status == STATUS_DONE and len(calls) == 1
    st = Runner(cstep("c1"), tmp_path / "wc2", cache_dir=cache, fsync=False).run()
    assert st.status == STATUS_DONE and len(calls) == 1 and st.steps["a"]["source"] == "cache"
    st = Runner(cstep("c2"), tmp_path / "wc3", cache_dir=cache, fsync=False).run()
    assert st.status == STATUS_DONE and len(calls) == 2 and st.steps["a"]["source"] != "cache"

    # job 步骤：version 进 key → 改 version 会再次提交 Go 作业；不变则跳过
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        def jobstep(ver):
            return [Step("j", None, needs=[], version=ver, job={"kind": "sleep", "ms": 1})]

        wj = tmp_path / "wj"
        assert Runner(jobstep(1), wj, scheduler=sched, max_workers=2, fsync=False).run().status == STATUS_DONE
        s1 = sched.submitted
        assert s1 == 1
        assert Runner(jobstep(1), wj, scheduler=sched, max_workers=2, fsync=False).run().status == STATUS_DONE
        assert sched.submitted == s1
        assert Runner(jobstep(2), wj, scheduler=sched, max_workers=2, fsync=False).run().status == STATUS_DONE
        assert sched.submitted == s1 + 1


def test_step_timeout_and_retry_params_validation():
    def fn(payload):
        return StepResult(data=1)

    for bad_timeout in (0, -1, True, "1"):
        with pytest.raises(ValueError):
            Step("x", fn, timeout=bad_timeout)
    for kw in ({"retry_delay": -1}, {"retry_backoff": 0.5}, {"retry_max_delay": -0.1},
               {"retry_jitter": 1.1}, {"retry_jitter": -0.1}, {"version": True},
               {"version": {"v": 1}}, {"version": [1]}):
        with pytest.raises(ValueError):
            Step("x", fn, **kw)

    s = Step("x", fn, timeout=0.5, retry_delay=0.1, retry_backoff=1.5, retry_max_delay=5,
             retry_jitter=0.2, version="v1")
    assert s.timeout == 0.5 and s.retry_delay == 0.1 and s.retry_backoff == 1.5
    assert s.retry_max_delay == 5 and s.retry_jitter == 0.2 and s.version == "v1"
    d = Step("y", fn)
    assert d.timeout is None and d.version is None and d.retry_delay == 0.0
