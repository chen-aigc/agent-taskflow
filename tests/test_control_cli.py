# -*- coding: utf-8 -*-
"""P1 运行控制与运维 CLI：on_event 回调 / 成本预算 / 任务级超时与取消 / CLI。"""
import http.server
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from taskflow import Cache, GoScheduler, PyScheduler, RunStore, Runner, Step, StepResult, WAITING
from taskflow.state import STATUS_DONE, STATUS_FAILED, STATUS_PAUSED, STATUS_WAITING

ROOT = Path(__file__).resolve().parents[1]


def _cli(workdir, *args):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return subprocess.run([sys.executable, "-m", "taskflow", *[str(a) for a in args]],
                          cwd=str(ROOT), env=env, capture_output=True, text=True,
                          encoding="utf-8", errors="replace")


# --------------------------------------------------------------------------
# 1) on_event 回调：收到事件；回调异常不影响任务
# --------------------------------------------------------------------------
def test_on_event_callback_and_error_isolation(tmp_path):
    seen = []

    def on_event(name, fields):
        seen.append((name, dict(fields)))

    steps = [Step("a", lambda p: StepResult(data={"v": 1}, tokens=3, cost_si=5)),
             Step("b", lambda p: StepResult(data={"v": 2}), needs=["a"])]
    st = Runner(steps, tmp_path / "w1", fsync=False, on_event=on_event).run()
    assert st.status == STATUS_DONE
    names = [n for n, _ in seen]
    assert "run_start" in names and names.count("step_ok") == 2 and names[-1] == "done"
    ok_a = [f for n, f in seen if n == "step_ok" and f.get("step") == "a"][0]
    assert ok_a["tokens"] == 3 and ok_a["cost_si"] == 5
    done = [f for n, f in seen if n == "done"][0]
    assert done["tokens"] == 3 and done["cost_si"] == 5

    # 回调抛异常：任务照常完成，错误写 trace
    trace = tmp_path / "trace.jsonl"

    def bad_cb(name, fields):
        raise RuntimeError("cb boom")

    st2 = Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "w2", fsync=False,
                 on_event=bad_cb, trace_path=str(trace)).run()
    assert st2.status == STATUS_DONE
    assert "event_callback_error" in trace.read_text(encoding="utf-8")
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w3", on_event="not-callable")

    # 异步回调：慢回调不阻塞步骤调度；run() 返回前会排空，事件顺序不变
    async_seen = []
    step_times = []

    def rec(p):
        step_times.append(time.perf_counter())
        return StepResult(data=1)

    def slow_cb(name, fields):
        async_seen.append(name)
        if name == "step_ok":
            time.sleep(0.4)

    st3 = Runner([Step("a", rec), Step("b", rec)], tmp_path / "w_async", fsync=False,
                 on_event=slow_cb, on_event_async=True).run()
    assert st3.status == STATUS_DONE
    assert len(step_times) == 2 and step_times[1] - step_times[0] < 0.25, "异步回调不应阻塞步骤调度"
    assert "done" in async_seen and async_seen[-1] == "done"
    # 异步回调异常仍被隔离并写 trace
    atrace = tmp_path / "trace_async.jsonl"

    def bad_async(name, fields):
        raise RuntimeError("async boom")

    st4 = Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "w_async_bad", fsync=False,
                 on_event=bad_async, on_event_async=True, trace_path=str(atrace)).run()
    assert st4.status == STATUS_DONE and "event_callback_error" in atrace.read_text(encoding="utf-8")
    # events_max 自动裁剪：保留最近事件，done 不丢；两次裁剪间最多约 2× 上限
    wd_ev = tmp_path / "w_events_max"
    st5 = Runner([Step("s%d" % i, lambda p: StepResult(data=1)) for i in range(4)], wd_ev,
                 fsync=False, events_max=3).run()
    evs = RunStore(wd_ev).events()
    assert st5.status == STATUS_DONE and 1 <= len(evs) <= 6 and evs[-1]["event"] == "done"
    for bad in (0, -1, True, 1.5, "3"):
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_evbad", events_max=bad)
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w_evbad", on_event_async="yes")


# --------------------------------------------------------------------------
# 2) 成本预算：tokens / cost_si；超预算即停止提交新步骤并 failed
# --------------------------------------------------------------------------
def test_cost_and_token_budget(tmp_path):
    ran = []

    def mk(step_name, tokens, cost):
        def fn(payload):
            ran.append(step_name)
            return StepResult(data={"s": step_name}, tokens=tokens, cost_si=cost)
        return Step(step_name, fn)

    # tokens 超预算：a(60)+b(60)=120 > 100；c 不执行
    st = Runner([mk("a", 60, 0), mk("b", 60, 0), mk("c", 1, 0)], tmp_path / "w_tok",
                fsync=False, token_budget=100).run()
    assert st.status == STATUS_FAILED
    assert "成本超预算：tokens 120 > 100" in (st.error or "")
    assert ran == ["a", "b"]
    assert "c" not in st.steps

    # cost_si 超预算：a+b+c=120 > 100；d 不执行
    ran.clear()
    st = Runner([mk("a", 0, 40), mk("b", 0, 40), mk("c", 0, 40), mk("d", 0, 0)], tmp_path / "w_cost",
                fsync=False, cost_budget_si=100).run()
    assert st.status == STATUS_FAILED and "成本超预算：cost_si 120 > 100" in (st.error or "")
    assert ran == ["a", "b", "c"] and "d" not in st.steps

    # 未超预算：正常 done
    ran.clear()
    st = Runner([mk("a", 60, 0), mk("b", 40, 0)], tmp_path / "w_ok", fsync=False,
                token_budget=100).run()
    assert st.status == STATUS_DONE and ran == ["a", "b"]
    # state.json 的任务级汇总应与步骤合计一致（不是 0 或旧值）
    saved = json.loads((tmp_path / "w_ok" / "state.json").read_text(encoding="utf-8"))
    assert saved["tokens"] == 100 and saved["cost_si"] == 0

    # 预算失败具有粘性：同一 Runner 重跑不能把已超限任务跳过成 done
    wd_sticky = tmp_path / "w_sticky"
    r_sticky = Runner([mk("only", 60, 0)], wd_sticky, fsync=False, token_budget=50)
    st1 = r_sticky.run()
    assert st1.status == STATUS_FAILED and "成本超预算：tokens 60 > 50" in st1.error
    ran.clear()
    st2 = r_sticky.run()
    assert st2.status == STATUS_FAILED and "成本超预算：tokens 60 > 50" in st2.error
    assert ran == [], "已超预算任务重跑不应执行/跳过步骤后变成 done"
    # 放宽预算（新建 Runner）后可恢复，已成功步骤按 key 跳过；预算栏位随新上限生效
    st3 = Runner([mk("only", 60, 0)], wd_sticky, fsync=False, token_budget=100).run()
    assert st3.status == STATUS_DONE and ran == []

    # 并行模式同样在调度前检查预算（不能先启动一批步骤再说）
    ran.clear()
    wd_par = tmp_path / "w_par_budget"
    r_par = Runner([mk("only", 60, 0)], wd_par, fsync=False, token_budget=50, max_workers=2)
    assert r_par.run().status == STATUS_FAILED
    ran.clear()
    st_par = r_par.run()
    assert st_par.status == STATUS_FAILED and "成本超预算：tokens 60 > 50" in st_par.error
    assert ran == []

    for bad in (-1, True, 1.5, "10"):
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_bad", token_budget=bad)
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_bad", cost_budget_si=bad)

    # 单步预算：步骤自身 tokens/cost 超过 Step 预算 → failed；粘性；放宽后可继续
    def tok_a(p):
        return StepResult(data={"s": "a"}, tokens=30)

    def tok_b(p):
        return StepResult(data={"s": "b"}, tokens=1)

    wd_step_tok = tmp_path / "w_step_tok"
    r_st = Runner([Step("a", tok_a, needs=[], token_budget=20), Step("b", tok_b, needs=[])],
                  wd_step_tok, fsync=False)
    st_st = r_st.run()
    assert st_st.status == STATUS_FAILED and "步骤 a 超预算：tokens 30 > 20" in st_st.error
    assert "a" in st_st.steps and "b" not in st_st.steps
    st_st2 = r_st.run()
    assert st_st2.status == STATUS_FAILED and st_st2.error.startswith("步骤 a 超预算")
    st_st3 = Runner([Step("a", tok_a, needs=[], token_budget=50), Step("b", tok_b, needs=[])],
                    wd_step_tok, fsync=False).run()
    assert st_st3.status == STATUS_DONE and "b" in st_st3.steps
    wd_step_cost = tmp_path / "w_step_cost"
    st_c = Runner([Step("c", lambda p: StepResult(data=1, cost_si=9), needs=[], cost_budget_si=5),
                   Step("d", lambda p: StepResult(data=2), needs=[])], wd_step_cost, fsync=False).run()
    assert st_c.status == STATUS_FAILED and "步骤 c 超预算：cost_si 9 > 5" in st_c.error
    assert "d" not in st_c.steps
    for bad in (-1, True, 1.5, "10"):
        with pytest.raises(ValueError):
            Step("bad", lambda p: StepResult(data=1), token_budget=bad)
        with pytest.raises(ValueError):
            Step("bad", lambda p: StepResult(data=1), cost_budget_si=bad)

    # 并行预算超限：软放弃在跑线程，快速 failed（不等待慢步骤结束）
    def slow_budget(p):
        time.sleep(2.0)
        return StepResult(data=1)

    def quick_budget(p):
        return StepResult(data=2, tokens=60)

    t0 = time.perf_counter()
    st_pc = Runner([Step("quick", quick_budget, needs=[]),
                    Step("slow1", slow_budget, needs=[]),
                    Step("slow2", slow_budget, needs=[])],
                   tmp_path / "w_par_budget_cancel", max_workers=3, fsync=False, token_budget=50).run()
    dt = time.perf_counter() - t0
    assert st_pc.status == STATUS_FAILED and "成本超预算：tokens 60 > 50" in st_pc.error
    assert dt < 1.2, "预算超限应软放弃在跑线程并快速返回，实际 %.3fs" % dt


# --------------------------------------------------------------------------
# 3) 任务级超时：顺序（步骤间检查）/ 并行（放弃在跑 Python 线程，快速返回）
# --------------------------------------------------------------------------
def test_task_timeout_sequential_and_parallel(tmp_path):
    calls = []

    def slow(payload):
        calls.append("slow")
        # 留足余量：超时值需明显大于 Runner 启动/落盘开销（否则 20ms 级截止可能
        # 在第一步启动前就到期，测试会依赖机器速度而偶发失败），
        # 同时明显小于步骤耗时，保证第一步运行结束后能观察到超时。
        time.sleep(0.6)
        return StepResult(data={"slow": True})

    def after(payload):
        calls.append("after")
        return StepResult(data={"after": True})

    steps = [Step("slow", slow, needs=[]), Step("after", after, needs=[]) ]
    # 顺序模式：slow 跑完后发现已超时 → 不再执行 after；状态 failed
    r = Runner(steps, tmp_path / "w_seq", fsync=False, task_timeout=0.3)
    t0 = time.perf_counter()
    st = r.run()
    assert st.status == STATUS_FAILED and "任务超时（0.3s）" in (st.error or "")
    assert calls == ["slow"] and "after" not in st.steps
    assert time.perf_counter() - t0 < 1.5

    # run(timeout=...) 覆盖构造参数
    calls.clear()
    st = Runner(steps, tmp_path / "w_override", fsync=False).run(timeout=0.25)
    assert st.status == STATUS_FAILED and "任务超时（0.25s）" in (st.error or "")
    # 0.25s 截止足够让第一步通常已启动；但机器极慢时可能在启动前就到期，
    # 两种情况下都不应执行 after（这才是超时语义的核心）。
    assert calls in ([], ["slow"]) and "after" not in st.steps

    # 并行模式：4 个 0.7s 步骤同时跑；0.15s 到点放弃等待、快速返回 failed
    calls.clear()
    psteps = [Step("p%d" % i, slow, needs=[]) for i in range(4)]
    t0 = time.perf_counter()
    st = Runner(psteps, tmp_path / "w_par", max_workers=4, fsync=False,
                task_timeout=0.2).run()
    dt = time.perf_counter() - t0
    assert st.status == STATUS_FAILED and "任务超时（0.2s）" in (st.error or "")
    assert dt < 0.9, "并行任务超时应快速返回（不等在跑线程），实际 %.3fs" % dt
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w_bad", task_timeout=0)
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w_bad", task_timeout=True)
    with pytest.raises(ValueError):
        Runner([Step("x", lambda p: 1)], tmp_path / "w_bad2").run(timeout=-1)

    # 外部取消请求（.cancel）：顺序模式在当前步结束后、下一步开始前收尾为 failed
    calls.clear()
    cdir = tmp_path / "w_cancel_seq"
    cstarted = threading.Event()
    crelease = threading.Event()

    def slow_cancel_seq(p):
        calls.append("slow")
        cstarted.set()
        crelease.wait(3)
        return StepResult(data={"slow": True})

    r_cancel = Runner([Step("s1", slow_cancel_seq, needs=[]), Step("s2", after, needs=[])],
                      cdir, fsync=False)
    out = {}
    th = threading.Thread(target=lambda: out.setdefault("st", r_cancel.run()))
    th.start()
    assert cstarted.wait(2), "步骤未开始，无法测试取消"
    RunStore(cdir).request_cancel("不要了")
    crelease.set()
    th.join(timeout=5)
    stc = out["st"]
    assert stc.status == STATUS_FAILED and stc.error.startswith("任务已取消：不要了")
    assert calls == ["slow"] and "s2" not in stc.steps

    # 并行暂停：暂停请求后不再提交新步骤，等已在跑步骤收尾 → paused；再 run() 补齐剩余
    par_started = threading.Event()
    pcalls = []

    def slow_pause_par(p):
        pcalls.append(1)
        if len(pcalls) >= 2:
            par_started.set()
        time.sleep(0.5)
        return StepResult(data=1)

    psteps_par = [Step("p%d" % i, slow_pause_par, needs=[]) for i in range(4)]
    pwd = tmp_path / "w_pause_par"
    rp = Runner(psteps_par, pwd, max_workers=2, fsync=False)
    pout = {}
    pth = threading.Thread(target=lambda: pout.setdefault("st", rp.run()))
    pth.start()
    assert par_started.wait(2)
    RunStore(pwd).request_pause("p")
    pth.join(timeout=5)
    stp = pout["st"]
    assert stp.status == STATUS_PAUSED and len(pcalls) == 2 and len(stp.steps) == 2
    stp2 = Runner(psteps_par, pwd, max_workers=2, fsync=False).run()
    assert stp2.status == STATUS_DONE and len(pcalls) == 4 and len(stp2.steps) == 4

    # 并行模式条件跳过（walk handle_done 的 SKIPPED 分支）
    st_pw = Runner([Step("s", lambda p: StepResult(data=1), needs=[], when=lambda p: False),
                    Step("t", lambda p: StepResult(data=2), needs=[])],
                   tmp_path / "w_when_par", max_workers=2, fsync=False).run()
    assert st_pw.status == STATUS_DONE and st_pw.steps["s"]["source"] == "skipped"
    assert st_pw.steps["t"]["data"] == 2

    # 并行模式审批修改数据（approve(data=...)）：恢复时不执行该步、source=manual、下游取覆盖值
    wd_ovp = tmp_path / "w_override_par"
    ovp_runs = []

    def gate_par(p):
        ovp_runs.append(bool(p.get("approved")))
        return WAITING

    psteps_ov = [Step("gate", gate_par, needs=[]),
                 Step("after", lambda p: StepResult(data={"g": p["prior"]["gate"]}), needs=["gate"])]
    r_ovp = Runner(psteps_ov, wd_ovp, max_workers=2, fsync=False)
    assert r_ovp.run().status == STATUS_WAITING
    assert r_ovp.approve("修订", by="dave", data="edited") is True
    st_ovp = r_ovp.run()
    assert st_ovp.status == STATUS_DONE
    assert st_ovp.steps["gate"]["data"] == "edited" and st_ovp.steps["gate"]["source"] == "manual"
    assert st_ovp.steps["after"]["data"] == {"g": "edited"} and len(ovp_runs) == 1
    assert st_ovp.steps["gate"]["manual_by"] == "dave"

    # 并行模式动态 fan-out：按 prior 展开 items 并发 map，结果保序
    fsteps_p = [Step("seed", lambda p: StepResult(data=[3, 1, 2]), needs=[]),
                Step("map", lambda p: StepResult(data=p["item"] * 10), needs=["seed"],
                     fanout=lambda p: p["prior"]["seed"], fanout_workers=2),
                Step("join", lambda p: StepResult(data=p["prior"]["map"]), needs=["map"])]
    st_fp = Runner(fsteps_p, tmp_path / "w_fanout_par", max_workers=2, fsync=False).run()
    assert st_fp.status == STATUS_DONE, st_fp.error
    assert st_fp.steps["map"]["data"] == [30, 10, 20] and st_fp.steps["join"]["data"] == [30, 10, 20]

    # 并行模式子工作流：父步骤内嵌套 Runner（独立子目录），结果聚合、下游可读
    ssteps_p = [Step("seed", lambda p: StepResult(data=7), needs=[]),
                Step("wf", needs=["seed"], subflow=lambda p: [
                    Step("s1", lambda q: StepResult(data=q["context"]["prior"]["seed"] + 1), needs=[]),
                    Step("s2", lambda q: StepResult(data=q["context"]["prior"]["seed"] * 2), needs=[])]),
                Step("join", lambda p: StepResult(data=p["prior"]["wf"]), needs=["wf"])]
    st_sp = Runner(ssteps_p, tmp_path / "w_subflow_par", max_workers=2, fsync=False).run()
    assert st_sp.status == STATUS_DONE, st_sp.error
    assert st_sp.steps["wf"]["data"] == {"s1": 8, "s2": 14}
    assert st_sp.steps["wf"]["source"] == "subflow" and st_sp.steps["join"]["data"] == {"s1": 8, "s2": 14}


# --------------------------------------------------------------------------
# 4) 任务级超时 + job 步骤：取消在途 Go/Python job，快速失败；调度器仍可复用
# --------------------------------------------------------------------------
def test_task_timeout_hybrid_cancels_inflight_jobs(built, tmp_path):
    for eng, make in (("go", lambda: GoScheduler(built["go"], workers=2)),
                      ("python", lambda: PyScheduler(workers=2))):
        with make() as sched:
            steps = [Step("j%d" % i, None, needs=[], job={"kind": "sleep", "ms": 5000})
                     for i in range(2)]
            t0 = time.perf_counter()
            st = Runner(steps, tmp_path / ("w_to_" + eng), scheduler=sched, max_workers=2,
                        fsync=False, task_timeout=0.25).run()
            dt = time.perf_counter() - t0
            assert st.status == STATUS_FAILED and "任务超时（0.25s）" in (st.error or ""), (eng, st.error)
            assert dt < 2.0, "%s: 取消在途 job 应快速返回，实际 %.3fs" % (eng, dt)
            # 同一调度器仍可用：取消只影响被取消的 job
            steps2 = [Step("quick_ok", None, needs=[], job={"kind": "sleep", "ms": 5})]
            st2 = Runner(steps2, tmp_path / ("w_after_" + eng), scheduler=sched,
                         max_workers=1, fsync=False).run()
            assert st2.status == STATUS_DONE, (eng, st2.error)
            # 外部取消请求：在途 job 取消、快速返回 failed；同一调度器之后仍可复用
            wd_cancel = tmp_path / ("w_cancel_" + eng)
            csteps = [Step("c%d" % i, None, needs=[], job={"kind": "sleep", "ms": 5000})
                      for i in range(2)]
            out = {}
            rc = Runner(csteps, wd_cancel, scheduler=sched, max_workers=2, fsync=False)
            th = threading.Thread(target=lambda: out.setdefault("st", rc.run()))
            before_sub = sched.submitted
            th.start()
            wait_until = time.time() + 5
            while sched.submitted < before_sub + 1 and time.time() < wait_until:
                time.sleep(0.01)
            assert sched.submitted >= before_sub + 1, (eng, "job 未提交，无法测试取消")
            RunStore(wd_cancel).request_cancel("停止")
            th.join(timeout=5)
            stc = out["st"]
            assert stc.status == STATUS_FAILED and stc.error.startswith("任务已取消：停止"), (eng, stc.error)
            st3 = Runner([Step("quick_ok2", None, needs=[], job={"kind": "sleep", "ms": 5})],
                         tmp_path / ("w_after_cancel_" + eng), scheduler=sched,
                         max_workers=1, fsync=False).run()
            assert st3.status == STATUS_DONE, (eng, st3.error)
            # 暂停：在途 job 收尾后置 paused，不再提交依赖步骤；同一调度器 run() 续跑
            wd_pause_h = tmp_path / ("w_pause_" + eng)
            psteps_h = [Step("sleep0", None, needs=[], job={"kind": "sleep", "ms": 1200}),
                        Step("sleep1", None, needs=["sleep0"], job={"kind": "sleep", "ms": 5})]
            out_p = {}
            rp = Runner(psteps_h, wd_pause_h, scheduler=sched, max_workers=2, fsync=False)
            pt = threading.Thread(target=lambda: out_p.setdefault("st", rp.run()))
            before_sub = sched.submitted
            pt.start()
            wait_until = time.time() + 5
            while sched.submitted < before_sub + 1 and time.time() < wait_until:
                time.sleep(0.01)
            assert sched.submitted >= before_sub + 1, (eng, "job 未提交，无法测试暂停")
            RunStore(wd_pause_h).request_pause("p")
            pt.join(timeout=6)
            stp = out_p["st"]
            assert stp.status == STATUS_PAUSED and "sleep1" not in stp.steps, (eng, stp.status, stp.error)
            stp2 = Runner(psteps_h, wd_pause_h, scheduler=sched, max_workers=2, fsync=False).run()
            assert stp2.status == STATUS_DONE and "sleep1" in stp2.steps, (eng, stp2.error)
            # 预算超限：取消在途 job 并快速 failed，不再提交后续步骤；同一调度器仍可复用
            wd_budget_h = tmp_path / ("w_budget_" + eng)
            bsteps = [Step("tok", lambda p: StepResult(data=1, tokens=60), needs=[]),
                      Step("longj", None, needs=[], job={"kind": "sleep", "ms": 5000}),
                      Step("after", lambda p: StepResult(data=2), needs=[])]
            t0 = time.perf_counter()
            stb = Runner(bsteps, wd_budget_h, scheduler=sched, max_workers=2,
                         token_budget=50, fsync=False).run()
            dtb = time.perf_counter() - t0
            assert stb.status == STATUS_FAILED and "成本超预算：tokens 60 > 50" in stb.error, (eng, stb.error)
            assert dtb < 2.0, "%s: 预算超限应取消在途 job 并快速返回，实际 %.3fs" % (eng, dtb)
            assert "after" not in stb.steps
            stq = Runner([Step("quick_ok3", None, needs=[], job={"kind": "sleep", "ms": 5})],
                         tmp_path / ("w_after_budget_" + eng), scheduler=sched,
                         max_workers=1, fsync=False).run()
            assert stq.status == STATUS_DONE, (eng, stq.error)
            # 条件 job 步骤：when=False 不提交（source=skipped、data=None），when=True 正常执行
            wd_when_h = tmp_path / ("w_when_" + eng)
            before_sub = sched.submitted
            wsteps = [Step("skip_job", None, needs=[], job={"kind": "sleep", "ms": 5}, when=lambda p: False),
                      Step("run_job", None, needs=[], job={"kind": "sleep", "ms": 5}, when=lambda p: True),
                      Step("join_w", lambda p: StepResult(data={"skip": p["prior"].get("skip_job"),
                                                                "run": p["prior"].get("run_job")}),
                           needs=["skip_job", "run_job"])]
            stw = Runner(wsteps, wd_when_h, scheduler=sched, max_workers=2, fsync=False).run()
            assert stw.status == STATUS_DONE, (eng, stw.error)
            assert stw.steps["skip_job"]["source"] == "skipped" and stw.steps["skip_job"]["data"] is None
            assert stw.steps["run_job"]["source"].startswith(("hybrid:", "python:"))
            assert sched.submitted == before_sub + 1, "%s: when=False 的 job 不应提交" % eng
            assert stw.steps["join_w"]["data"]["skip"] is None and stw.steps["join_w"]["data"]["run"] is not None
            # 混血模式审批修改数据：人工覆盖步骤结果，不执行该步也不提交 job，下游取覆盖值
            wd_ovh = tmp_path / ("w_override_h_" + eng)
            ovh_runs = []

            def gate_h(p):
                ovh_runs.append(bool(p.get("approved")))
                return WAITING

            hsteps_ov = [Step("gate", gate_h, needs=[]),
                         Step("after", lambda p: StepResult(data={"g": p["prior"]["gate"]}), needs=["gate"])]
            r_ovh = Runner(hsteps_ov, wd_ovh, scheduler=sched, max_workers=2, fsync=False)
            assert r_ovh.run().status == STATUS_WAITING
            before_ov_sub = sched.submitted
            assert r_ovh.approve("修订", by="erin", data={"edited": True}) is True
            st_ovh = r_ovh.run()
            assert st_ovh.status == STATUS_DONE, (eng, st_ovh.error)
            assert st_ovh.steps["gate"]["data"] == {"edited": True}
            assert st_ovh.steps["gate"]["source"] == "manual" and st_ovh.steps["gate"]["manual_by"] == "erin"
            assert st_ovh.steps["after"]["data"] == {"g": {"edited": True}} and len(ovh_runs) == 1
            assert sched.submitted == before_ov_sub, "%s: 人工覆盖步骤不应提交 job" % eng
            # 混血模式动态 fan-out（Python 步骤内并发 map）
            hsteps_f = [Step("seed", lambda p: StepResult(data=[1, 2, 3]), needs=[]),
                        Step("map", lambda p: StepResult(data=p["item"] + 1), needs=["seed"],
                             fanout=lambda p: p["prior"]["seed"], fanout_workers=2),
                        Step("join", lambda p: StepResult(data=p["prior"]["map"]), needs=["map"])]
            st_fh = Runner(hsteps_f, tmp_path / ("w_fanout_h_" + eng), scheduler=sched,
                           max_workers=2, fsync=False).run()
            assert st_fh.status == STATUS_DONE, (eng, st_fh.error)
            assert st_fh.steps["map"]["data"] == [2, 3, 4] and st_fh.steps["join"]["data"] == [2, 3, 4]
            # 混血模式子工作流：子 Runner 自动管理自己的调度器（子 job 步骤可运行）
            hsteps_s = [Step("seed", lambda p: StepResult(data=7), needs=[]),
                        Step("wf", needs=["seed"], subflow=lambda p: [
                            Step("a", lambda q: StepResult(data=q["context"]["prior"]["seed"] + 1), needs=[]),
                            Step("j", None, needs=[], job={"kind": "sleep", "ms": 5}),
                            Step("mix", lambda q: StepResult(data={"a": q["prior"]["a"], "j": q["prior"]["j"]}),
                                 needs=["a", "j"])]),
                        Step("join", lambda p: StepResult(data=p["prior"]["wf"]), needs=["wf"])]
            st_sh = Runner(hsteps_s, tmp_path / ("w_subflow_h_" + eng), scheduler=sched,
                           max_workers=2, fsync=False).run()
            assert st_sh.status == STATUS_DONE, (eng, st_sh.error)
            assert st_sh.steps["wf"]["data"]["a"] == 8 and st_sh.steps["join"]["data"]["mix"]["a"] == 8
            assert st_sh.steps["wf"]["data"]["mix"]["j"]["mode"] == "sleep"


# --------------------------------------------------------------------------
# 5) CLI：inspect（JSON/文本）/ approve / events / trim-events / compact
# --------------------------------------------------------------------------
def test_cli_inspect_approve_events_trim_compact(tmp_path):
    wd = tmp_path / "task-cli"

    def gate(payload):
        if not payload.get("approved"):
            return WAITING
        return StepResult(data={"approved": True, "note": payload.get("note")}, source="manual")

    steps = [Step("a", lambda p: StepResult(data={"v": 1}, tokens=10, cost_si=20)),
             Step("gate", gate, needs=["a"])]
    st = Runner(steps, wd, fsync=False).run()
    assert st.status == STATUS_WAITING and st.waiting_step == "gate"

    # inspect --json
    r = _cli(wd, "inspect", wd, "--json")
    assert r.returncode == 0, r.stderr
    info = json.loads(r.stdout)
    assert info["status"] == "waiting" and info["waiting_step"] == "gate"
    assert info["tokens"] == 10 and info["cost_si"] == 20
    assert [s["name"] for s in info["steps"]] == ["a"]
    # inspect 文本
    r = _cli(wd, "inspect", wd)
    assert r.returncode == 0 and "status=waiting" in r.stdout and "gate" in r.stdout

    # metrics：只读导出（JSON / Prometheus 文本 / --out 原子写文件）
    r = _cli(wd, "metrics", wd)
    assert r.returncode == 0, r.stderr
    met = json.loads(r.stdout)
    assert met["status"] == "waiting" and met["steps_recorded"] == 1 and met["steps_ok"] == 1
    assert met["tokens"] == 10 and met["cost_si"] == 20 and met["trace"]["waits"] >= 1
    r = _cli(wd, "metrics", wd, "--format", "prometheus")
    assert r.returncode == 0 and 'taskflow_tokens_total{task_id="task",status="waiting"} 10' in r.stdout
    assert "# TYPE taskflow_tokens_total counter" in r.stdout and "taskflow_waits_total{" in r.stdout
    out_metrics = tmp_path / "metrics.prom"
    r = _cli(wd, "metrics", wd, "--format", "prometheus", "--out", str(out_metrics))
    assert r.returncode == 0 and out_metrics.read_text(encoding="utf-8") == r.stdout
    assert not out_metrics.with_name(out_metrics.name + ".tmp").exists()
    assert _cli(wd, "metrics", tmp_path / "nope").returncode == 2

    # approve --note --by：审批人记录进 waiting_input 与事件
    r = _cli(wd, "approve", wd, "--note", "可以", "--by", "alice")
    assert r.returncode == 0 and "已批准步骤 gate" in r.stdout
    raw = json.loads((wd / "state.json").read_text(encoding="utf-8"))
    assert raw["status"] == "running" and raw["approved_step"] == "gate"
    assert raw["waiting_input"]["approved_by"] == "alice" and raw["waiting_input"]["note"] == "可以"
    evs_ap = [e for e in RunStore(wd).events() if e.get("event") == "approve"]
    assert evs_ap and evs_ap[-1]["by"] == "alice" and evs_ap[-1]["note"] == "可以"
    # 再次 approve：不在 waiting → 1
    r = _cli(wd, "approve", wd)
    assert r.returncode == 1

    # approve --data / --data-file：人工修改步骤结果（不执行该步，source=manual，留痕并传给下游）
    wd_ov = tmp_path / "w_override_cli"
    ov_runs = []

    def gate_ov(payload):
        ov_runs.append(bool(payload.get("approved")))
        return WAITING

    assert Runner([Step("gate", gate_ov, needs=[])], wd_ov, fsync=False).run().status == STATUS_WAITING
    r = _cli(tmp_path, "approve", wd_ov, "--note", "人工修订", "--by", "alice",
             "--data", '{"text": "修订稿"}')
    assert r.returncode == 0 and "带人工修改数据" in r.stdout
    raw_ov = json.loads((wd_ov / "state.json").read_text(encoding="utf-8"))
    assert raw_ov["status"] == "running"
    assert raw_ov["waiting_input"]["has_override"] is True
    assert raw_ov["waiting_input"]["override_data"] == {"text": "修订稿"}
    assert raw_ov["waiting_input"]["override_source"] == "manual"
    st_ov = Runner([Step("gate", gate_ov, needs=[])], wd_ov, fsync=False).run()
    assert st_ov.status == STATUS_DONE
    assert st_ov.steps["gate"]["data"] == {"text": "修订稿"}
    assert st_ov.steps["gate"]["source"] == "manual"
    assert st_ov.steps["gate"]["manual"] is True and st_ov.steps["gate"]["manual_by"] == "alice"
    assert ov_runs == [False]  # 恢复时未执行 gate
    evs_ov = [e for e in RunStore(wd_ov).events() if e.get("event") == "manual_override"]
    assert evs_ov and evs_ov[-1]["by"] == "alice"
    # CLI approve/reject --notify-url：审批事件 webhook；失败只警告、不改退出码/状态
    got_hook = []

    class _HookHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n)
            try:
                got_hook.append(json.loads(body.decode("utf-8")))
            except Exception:  # noqa: BLE001
                pass
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _HookHandler)
    th_srv = threading.Thread(target=srv.serve_forever, daemon=True)
    th_srv.start()
    try:
        hook_url = "http://127.0.0.1:%d/hook" % srv.server_address[1]
        wd_cn = tmp_path / "w_cli_notify"
        assert Runner([Step("gate", gate, needs=[])], wd_cn, fsync=False).run().status == STATUS_WAITING
        r = _cli(tmp_path, "approve", wd_cn, "--note", "ok", "--by", "alice", "--notify-url", hook_url)
        assert r.returncode == 0
        assert any(e.get("event") == "approve" and e.get("by") == "alice" and e.get("task") == "task"
                   for e in got_hook), got_hook
        wd_cn2 = tmp_path / "w_cli_notify_rej"
        assert Runner([Step("gate", gate, needs=[])], wd_cn2, fsync=False).run().status == STATUS_WAITING
        r = _cli(tmp_path, "reject", wd_cn2, "--note", "no", "--by", "bob", "--notify-url", hook_url)
        assert r.returncode == 0
        assert any(e.get("event") == "rejected" and e.get("by") == "bob" for e in got_hook), got_hook
        # 非法 URL 在改状态前返回 2
        wd_cn3 = tmp_path / "w_cli_notify_bad"
        assert Runner([Step("gate", gate, needs=[])], wd_cn3, fsync=False).run().status == STATUS_WAITING
        assert _cli(tmp_path, "approve", wd_cn3, "--notify-url", "ftp://x").returncode == 2
        assert json.loads((wd_cn3 / "state.json").read_text(encoding="utf-8"))["status"] == "waiting"
        # 不可达 URL：只警告，审批仍成功
        r_warn = _cli(tmp_path, "approve", wd_cn3, "--note", "ok",
                      "--notify-url", "http://127.0.0.1:1/hook", "--notify-timeout", "0.3")
        assert r_warn.returncode == 0 and "webhook" in (r_warn.stderr or ""), (r_warn.returncode, r_warn.stderr)
    finally:
        srv.shutdown()
        srv.server_close()

    # --data-file 读取 JSON；与 --data 互斥；坏 JSON → 2 且不改状态
    wd_ov2 = tmp_path / "w_override_file"
    assert Runner([Step("gate", lambda p: WAITING, needs=[])], wd_ov2, fsync=False).run().status == STATUS_WAITING
    payload_file = tmp_path / "approve_data.json"
    payload_file.write_text('{"text": "文件修订"}', encoding="utf-8")
    r = _cli(tmp_path, "approve", wd_ov2, "--by", "bob", "--data-file", str(payload_file))
    assert r.returncode == 0
    st_ov2 = Runner([Step("gate", lambda p: WAITING, needs=[])], wd_ov2, fsync=False).run()
    assert st_ov2.steps["gate"]["data"] == {"text": "文件修订"} and st_ov2.steps["gate"]["manual_by"] == "bob"
    wd_ov3 = tmp_path / "w_override_bad"
    assert Runner([Step("gate", lambda p: WAITING, needs=[])], wd_ov3, fsync=False).run().status == STATUS_WAITING
    assert _cli(tmp_path, "approve", wd_ov3, "--data", "{not json").returncode == 2
    assert _cli(tmp_path, "approve", wd_ov3, "--data", "1", "--data-file", str(payload_file)).returncode == 2
    raw_bad = json.loads((wd_ov3 / "state.json").read_text(encoding="utf-8"))
    assert raw_bad["status"] == "waiting" and raw_bad["waiting_input"].get("has_override") is None

    # reject waiting：置 failed（错误 人工拒绝：note）；事件/trace 记录 step/note/by
    wd_rej = tmp_path / "w_reject_cli"
    assert Runner([Step("gate", lambda p: WAITING, needs=[])], wd_rej, fsync=False).run().status == STATUS_WAITING
    r = _cli(tmp_path, "reject", wd_rej, "--note", "不行", "--by", "bob")
    assert r.returncode == 0 and "已拒绝步骤 gate" in r.stdout
    raw_rej = json.loads((wd_rej / "state.json").read_text(encoding="utf-8"))
    assert raw_rej["status"] == "failed" and raw_rej["error"] == "人工拒绝：不行"
    assert raw_rej["waiting_step"] == "" and raw_rej["approved_step"] == "" and raw_rej["waiting_input"] == {}
    evs_rej = RunStore(wd_rej).events()
    rej = [e for e in evs_rej if e.get("event") == "rejected"]
    assert rej and rej[-1]["step"] == "gate" and rej[-1]["by"] == "bob" and rej[-1]["note"] == "不行"
    assert evs_rej[-1]["event"] == "failed" and evs_rej[-1]["error"] == "人工拒绝：不行"
    r = _cli(tmp_path, "reject", wd_rej)
    assert r.returncode == 1
    # 拒绝后重新 run()：该步再次执行并回到 waiting
    assert Runner([Step("gate", lambda p: WAITING, needs=[])], wd_rej, fsync=False).run().status == STATUS_WAITING

    # 用新 Runner 续跑：gate 收到批准标记与 note
    r2 = Runner(steps, wd, fsync=False)
    st2 = r2.run()
    assert st2.status == STATUS_DONE and r2.result_of("gate") == {"approved": True, "note": "可以"}

    # events --tail：合法 JSON 行、最后是 done
    r = _cli(wd, "events", wd, "--tail", "5")
    assert r.returncode == 0
    lines = [ln for ln in r.stdout.splitlines() if ln.strip()]
    assert 1 <= len(lines) <= 5
    evs = [json.loads(ln) for ln in lines]
    assert evs[-1].get("event") == "done" or evs[-1].get("kind") == "done" or "done" in lines[-1]

    # trim-events --keep 3
    r = _cli(wd, "trim-events", wd, "--keep", "3")
    assert r.returncode == 0
    info = json.loads(r.stdout)
    assert info["kept"] == 3
    r = _cli(wd, "events", wd, "--tail", "0")
    assert len([ln for ln in r.stdout.splitlines() if ln.strip()]) == 3

    # compact
    r = _cli(wd, "compact", wd)
    assert r.returncode == 0 and "steps" in json.loads(r.stdout)

    # cancel waiting：CLI 直接置 failed（无需启动 Runner）；再次 cancel 返回 1
    wd_wait = tmp_path / "w_wait_cancel"
    assert Runner([Step("gate", lambda p: WAITING, needs=[])], wd_wait, fsync=False).run().status == STATUS_WAITING
    r = _cli(tmp_path, "cancel", wd_wait, "--note", "不需要")
    assert r.returncode == 0 and "已取消等待中的任务" in r.stdout
    raw = json.loads((wd_wait / "state.json").read_text(encoding="utf-8"))
    assert raw["status"] == "failed" and raw["error"] == "任务已取消：不需要"
    assert raw["waiting_step"] == "" and raw["approved_step"] == ""
    r = _cli(tmp_path, "cancel", wd_wait)
    assert r.returncode == 1

    # cancel 运行中任务：CLI 只能拿到锁冲突 → 写 .cancel；Runner 在步骤间收尾为 failed
    wd_run = tmp_path / "w_run_cancel"
    started = threading.Event()
    release = threading.Event()

    def slow_cancel(p):
        started.set()
        release.wait(3)
        return StepResult(data={"slow": True})

    rr = Runner([Step("slow", slow_cancel, needs=[]),
                 Step("after", lambda p: StepResult(data={"after": True}), needs=[])],
                wd_run, fsync=False)
    out = {}
    th = threading.Thread(target=lambda: out.setdefault("st", rr.run()))
    th.start()
    assert started.wait(2)
    r = _cli(tmp_path, "cancel", wd_run, "--note", "停止")
    assert r.returncode == 0 and "取消请求" in r.stdout
    release.set()
    th.join(timeout=5)
    st_run = out["st"]
    assert st_run.status == STATUS_FAILED and st_run.error.startswith("任务已取消：停止")
    assert "after" not in st_run.steps

    # pause 运行中任务：CLI 写 .pause；Runner 在步骤间置 paused；resume 后 run() 续跑
    wd_pause = tmp_path / "w_pause_run"
    pstarted = threading.Event()
    prelease = threading.Event()
    pcalls = []

    def slow_pause(p):
        pcalls.append("slow")
        pstarted.set()
        prelease.wait(3)
        return StepResult(data="slow-ok")

    def after_pause(p):
        pcalls.append("after")
        return StepResult(data="after-ok")

    psteps = [Step("slow", slow_pause, needs=[]), Step("after", after_pause, needs=[])]
    rp = Runner(psteps, wd_pause, fsync=False)
    pout = {}
    pth = threading.Thread(target=lambda: pout.setdefault("st", rp.run()))
    pth.start()
    assert pstarted.wait(2)
    r = _cli(tmp_path, "pause", wd_pause, "--note", "稍后")
    assert r.returncode == 0 and "暂停请求" in r.stdout
    prelease.set()
    pth.join(timeout=5)
    st_p = pout["st"]
    assert st_p.status == STATUS_PAUSED and "after" not in st_p.steps and pcalls == ["slow"]
    # 再次 pause：已 paused 返回 0；resume 置 running；run() 续跑剩余步骤
    assert _cli(tmp_path, "pause", wd_pause).returncode == 0
    r = _cli(tmp_path, "resume", wd_pause)
    assert r.returncode == 0 and "running" in r.stdout
    st_p2 = Runner(psteps, wd_pause, fsync=False).run()
    assert st_p2.status == STATUS_DONE and st_p2.steps["after"]["data"] == "after-ok"
    assert pcalls == ["slow", "after"]
    assert _cli(tmp_path, "resume", wd_pause).returncode == 1
    assert _cli(tmp_path, "pause", wd_pause).returncode == 1

    # list：只读扫描 runs 目录；--json 与文本输出
    runs_root = tmp_path / "runs-list"
    wd_done = runs_root / "done-task"
    wd_wait2 = runs_root / "waiting-task"
    Runner([Step("a", lambda p: StepResult(data={"v": 1}, tokens=7, cost_si=8), needs=[])],
           wd_done, fsync=False).run()
    Runner([Step("gate", lambda p: WAITING, needs=[])], wd_wait2, fsync=False).run()
    r = _cli(tmp_path, "list", runs_root, "--json")
    assert r.returncode == 0, r.stderr
    rows = json.loads(r.stdout)
    assert [Path(x["workdir"]).name for x in rows] == ["done-task", "waiting-task"]
    by_name = {Path(x["workdir"]).name: x for x in rows}
    assert by_name["done-task"]["status"] == "done" and by_name["done-task"]["tokens"] == 7
    assert by_name["waiting-task"]["status"] == "waiting" and by_name["waiting-task"]["waiting_step"] == "gate"
    r = _cli(tmp_path, "list", runs_root)
    assert r.returncode == 0 and "done-task" in r.stdout and "waiting-task" in r.stdout
    r = _cli(tmp_path, "list", tmp_path / "no-such-runs")
    assert r.returncode == 2

    # cache-stats：只读查看缓存文件条目/字节数
    cp = tmp_path / "cache-stats.jsonl"
    cc = Cache(cp)
    cc.put("k1", {"v": 1})
    cc.put("k2", 2)
    cc.close()
    r = _cli(tmp_path, "cache-stats", cp, "--json")
    assert r.returncode == 0, r.stderr
    cs = json.loads(r.stdout)
    assert cs["entries"] == 2 and cs["bytes"] > 0 and cs["max_entries"] is None
    r = _cli(tmp_path, "cache-stats", cp)
    assert r.returncode == 0 and "entries=2" in r.stdout
    r = _cli(tmp_path, "cache-stats", tmp_path / "nope.jsonl")
    assert r.returncode == 2

    # cache-prune：默认预览（不重写）；--apply 才按 max-entries/ttl 重写
    cp2 = tmp_path / "cache-prune.jsonl"
    c2 = Cache(cp2)
    c2.put("a", 1)
    c2.put("b", 2)
    c2.close()
    r = _cli(tmp_path, "cache-prune", cp2, "--max-entries", "1")
    assert r.returncode == 0, r.stderr
    pr = json.loads(r.stdout)
    assert pr["dry_run"] is True and pr["before_entries"] == 2 and pr["kept"] == 1
    assert pr["dropped_max_entries"] == 1
    c3 = Cache(cp2)
    assert set(c3.data) == {"a", "b"}
    c3.close()
    r = _cli(tmp_path, "cache-prune", cp2, "--max-entries", "1", "--apply")
    assert r.returncode == 0, r.stderr
    pr = json.loads(r.stdout)
    assert pr["dry_run"] is False and pr["kept"] == 1 and pr["bytes_after"] > 0
    c4 = Cache(cp2)
    assert set(c4.data) == {"b"}
    c4.close()
    assert _cli(tmp_path, "cache-prune", cp2, "--ttl-seconds", "0").returncode == 2
    assert _cli(tmp_path, "cache-prune", cp2, "--max-entries", "0").returncode == 2
    assert _cli(tmp_path, "cache-prune", tmp_path / "nope.jsonl").returncode == 2

    # gc：默认只预览（不删）；--apply 才删除；只清理指定状态/年龄的任务；busy 目录跳过
    r = _cli(tmp_path, "gc", runs_root, "--older-than-days", "0", "--status", "done")
    assert r.returncode == 0, r.stderr
    gc_info = json.loads(r.stdout)
    assert gc_info["dry_run"] is True and gc_info["deleted"] == []
    assert [Path(x["workdir"]).name for x in gc_info["candidates"]] == ["done-task"]
    assert (wd_done / "state.json").exists(), "dry-run 不得删除任务目录"
    r = _cli(tmp_path, "gc", runs_root, "--older-than-days", "0", "--status", "done", "--apply")
    assert r.returncode == 0, r.stderr
    gc_info = json.loads(r.stdout)
    assert [Path(x["workdir"]).name for x in gc_info["deleted"]] == ["done-task"]
    assert not wd_done.exists(), "--apply 应删除符合条件的任务目录"
    assert (wd_wait2 / "state.json").exists(), "未选中的 waiting 任务不得被删除"
    busy_wd = runs_root / "busy-task"
    Runner([Step("a", lambda p: StepResult(data=1))], busy_wd, fsync=False).run()
    holder = RunStore(busy_wd)
    holder.acquire_lock(0)
    try:
        r = _cli(tmp_path, "gc", runs_root, "--older-than-days", "0", "--status", "done", "--apply")
        assert r.returncode == 0
        gc_info = json.loads(r.stdout)
        assert any(Path(x["workdir"]).name == "busy-task" and x["reason"] == "busy"
                   for x in gc_info["skipped"])
        assert (busy_wd / "state.json").exists(), "持锁中的任务目录不得被删除"
    finally:
        holder.release_lock()
        holder.close()
    r = _cli(tmp_path, "gc", runs_root, "--older-than-days", "-1")
    assert r.returncode == 2
    r = _cli(tmp_path, "gc", runs_root, "--status", "bogus")
    assert r.returncode == 2
    r = _cli(tmp_path, "gc", tmp_path / "no-such-runs")
    assert r.returncode == 2

    # 错误路径：不是任务目录 / 不存在
    r = _cli(tmp_path, "inspect", tmp_path / "nope")
    assert r.returncode == 2 and "错误" in r.stderr
    r = _cli(tmp_path / "not_a_task", "inspect", tmp_path)
    assert r.returncode == 2
    # 帮助
    r = _cli(tmp_path, "--help")
    assert r.returncode == 0 and "inspect" in r.stdout and "approve" in r.stdout
    assert "cancel" in r.stdout and "list" in r.stdout
