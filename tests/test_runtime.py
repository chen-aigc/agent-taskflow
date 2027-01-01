# -*- coding: utf-8 -*-
"""通用运行时的测试：状态持久化 / 幂等跳过 / 重试 / 降级 / 人工确认 / 崩溃续跑。

为什么这些必须测：
    「重启后接着跑」是这个模块存在的唯一理由。一旦状态写坏、key 算错、
    或者跳过逻辑有 bug，表现是「重复执行/漏执行」—— 这类问题在生产里
    就是重复扣费或数据错乱，必须用测试钉死。
"""
import http.server
import json
import os
import subprocess
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from taskflow import (  # noqa: E402
    Cache, RunStore, Runner, Step, StepResult, TaskState, Trace, WAITING, render_prometheus,
)
from taskflow.state import STATUS_DONE, STATUS_FAILED, STATUS_RUNNING, STATUS_WAITING  # noqa: E402


def _proc_step_ok(payload):
    """Step(process=True) 测试用模块级函数（必须可 pickle）。"""
    return StepResult(data={"sum": payload["prior"]["seed"] + 1}, tokens=3, cost_si=4,
                      source="process-step")


def _proc_step_sleep(payload):
    """写 PID 后长睡，用于验证超时/取消会杀掉子进程。"""
    import os
    import time
    with open(payload["context"]["path"], "w", encoding="utf-8") as fh:
        fh.write(str(os.getpid()))
    time.sleep(30)
    return StepResult(data="late")


def _proc_step_waiting(payload):
    if not payload.get("approved"):
        return WAITING
    return StepResult(data="process-approved")


def test_state_atomic_roundtrip(tmp_path):
    store = RunStore(tmp_path)
    st = TaskState(task_id="t1", status=STATUS_RUNNING, cursor=2)
    st.steps["a"] = {"ok": True, "data": {"x": 1}}
    store.save(st)
    assert store.backup_path.is_file(), "成功保存后应生成 state.json.bak"
    loaded = store.load()
    assert loaded.task_id == "t1"
    assert loaded.steps["a"]["data"] == {"x": 1}
    # 坏 state.json：优先从 state.json.bak 恢复任务级字段，并叠加 journal 步骤
    store.state_path.write_text("{broken", encoding="utf-8")
    recovered = store.load()
    assert recovered is not None and recovered.key_scheme == 2
    assert recovered.steps["a"]["data"] == {"x": 1}
    assert recovered.task_id == "t1" and recovered.status == STATUS_RUNNING and recovered.cursor == 2
    # state.json 被删除：仍从备份恢复任务级字段
    store.state_path.unlink()
    recovered_backup = store.load()
    assert recovered_backup.task_id == "t1" and recovered_backup.status == STATUS_RUNNING
    assert recovered_backup.steps["a"]["data"] == {"x": 1}
    # state.json 与备份都损坏：退回 journal-only（任务级字段丢失，步骤仍恢复）
    store.backup_path.write_text("{broken", encoding="utf-8")
    recovered_journal = store.load()
    assert recovered_journal is not None and recovered_journal.task_id == "" and recovered_journal.status == "pending"
    assert recovered_journal.steps["a"]["data"] == {"x": 1}
    # 没有 journal 时坏 state 才当作没有状态（见 test_state_wrong_types_do_not_crash_runner 第一轮）
    # journal 条目结构合法但成本字段类型损坏：汇总按 0 跳过，不让任务收尾/预算/CLI 崩掉
    bad_wd = tmp_path / "w_bad_tokens"
    bad_wd.mkdir()
    (bad_wd / "steps.jsonl").write_text(
        '{"name": "ghost", "state": {"ok": true, "tokens": "oops", "cost_si": "bad"}}\n'
        '{"name": "good", "state": {"ok": true, "tokens": 3, "cost_si": 4}}\n',
        encoding="utf-8")
    bad_store = RunStore(bad_wd)
    loaded_bad = bad_store.load()
    bad_store.close()
    assert loaded_bad is not None
    assert loaded_bad.total_tokens() == 3 and loaded_bad.total_cost_si() == 4


def test_runner_runs_steps_in_order(tmp_path):
    calls = []

    def make(name):
        def fn(_payload):
            calls.append(name)
            return StepResult(data=name, tokens=10)
        return fn

    steps = [Step("a", make("a")), Step("b", make("b"))]
    r = Runner(steps, tmp_path)
    st = r.run()
    assert st.status == STATUS_DONE
    assert calls == ["a", "b"]

    # 条件分支 when：False 的步骤跳过并记录 skipped（data=None），下游可读到 None；复跑幂等不求值 when
    ran = []
    when_calls = []

    def branch_a(p):
        ran.append("a")
        return StepResult(data="A")

    def branch_b(p):
        ran.append("b")
        return StepResult(data="B")

    def join_c(p):
        ran.append("c")
        return StepResult(data={"a": p["prior"].get("a"), "b": p["prior"].get("b")})

    wd_when = tmp_path / "w_when"
    steps_w = [
        Step("a", branch_a, needs=[], when=lambda p: when_calls.append("a") or False),
        Step("b", branch_b, needs=[], when=lambda p: when_calls.append("b") or True),
        Step("join", join_c, needs=["a", "b"]),
    ]
    st_w = Runner(steps_w, wd_when, fsync=False).run()
    assert st_w.status == STATUS_DONE and ran == ["b", "c"]
    assert st_w.steps["a"]["source"] == "skipped" and st_w.steps["a"]["skipped"] is True
    assert st_w.steps["a"]["data"] is None and st_w.steps["join"]["data"] == {"a": None, "b": "B"}
    when_calls.clear()
    ran.clear()
    st_w2 = Runner(steps_w, wd_when, fsync=False).run()
    assert st_w2.status == STATUS_DONE and ran == [] and when_calls == []
    # 条件求值异常：按步骤异常进入重试/失败
    def boom_when(p):
        raise RuntimeError("条件坏了")

    st_we = Runner([Step("x", lambda p: StepResult(data=1), needs=[], when=boom_when, retries=1)],
                   tmp_path / "w_when_err", fsync=False).run()
    assert st_we.status == STATUS_FAILED and "条件坏了" in st_we.error
    with pytest.raises(ValueError):
        Step("bad", lambda p: StepResult(data=1), when="not-callable")

    # 动态 fan-out：运行时按 prior 展开 items，并发 map（Barrier 证明并发）、按序聚合、成本求和
    barrier = threading.Barrier(3)
    seen_fan = []

    def fan_items(p):
        return list(p["prior"]["src"])

    def fan_map(p):
        barrier.wait(timeout=5)
        seen_fan.append((p["index"], p["item"], p["total"]))
        return StepResult(data=p["item"] * 2, tokens=1, cost_si=2)

    wd_fan = tmp_path / "w_fanout"
    fsteps = [
        Step("src", lambda p: StepResult(data=[1, 2, 3]), needs=[]),
        Step("map", fan_map, needs=["src"], fanout=fan_items, fanout_workers=3),
        Step("join", lambda p: StepResult(data=p["prior"]["map"]), needs=["map"]),
    ]
    st_fan = Runner(fsteps, wd_fan, fsync=False).run()
    assert st_fan.status == STATUS_DONE, st_fan.error
    assert st_fan.steps["map"]["data"] == [2, 4, 6] and st_fan.steps["map"]["source"] == "fanout"
    assert st_fan.steps["map"]["tokens"] == 3 and st_fan.steps["map"]["cost_si"] == 6
    assert st_fan.steps["join"]["data"] == [2, 4, 6]
    assert sorted(seen_fan) == [(0, 1, 3), (1, 2, 3), (2, 3, 3)]
    seen_fan.clear()
    st_fan2 = Runner(fsteps, wd_fan, fsync=False).run()
    assert st_fan2.status == STATUS_DONE and seen_fan == []   # 幂等复跑不重跑 fanout

    # fan-out 原子单步：任一 item 异常 → 整个步骤按 retries 重试；耗尽后走 fallback
    attempts_fan = []

    def flaky_item(p):
        attempts_fan.append(p["index"])
        if p["index"] == 1 and attempts_fan.count(1) == 1:
            raise RuntimeError("偶发 item 失败")
        return StepResult(data=p["item"])

    st_fr = Runner([Step("m", flaky_item, needs=[], fanout=lambda p: ["a", "b"],
                         retries=1, fanout_workers=2)],
                   tmp_path / "w_fan_retry", fsync=False).run()
    assert st_fr.status == STATUS_DONE and st_fr.steps["m"]["data"] == ["a", "b"]
    assert attempts_fan.count(1) == 2 and st_fr.steps["m"]["attempts"] == 2
    def boom_item(p):
        raise RuntimeError("item 坏")

    st_fb = Runner([Step("m", boom_item,
                         needs=[], fanout=lambda p: [1, 2], retries=0,
                         fallback=lambda p: StepResult(data="fb"))],
                   tmp_path / "w_fan_fb", fsync=False).run()
    assert st_fb.status == STATUS_DONE and st_fb.steps["m"]["data"] == "fb"
    assert st_fb.steps["m"]["source"] == "fallback"
    st_fe = Runner([Step("m", lambda p: StepResult(data=p["item"]), needs=[],
                         fanout=lambda p: [], retries=0)],
                   tmp_path / "w_fan_empty", fsync=False).run()
    assert st_fe.status == STATUS_DONE and st_fe.steps["m"]["data"] == []
    st_fbad = Runner([Step("m", lambda p: StepResult(data=1), needs=[],
                           fanout=lambda p: "not-list", retries=0)],
                     tmp_path / "w_fan_bad", fsync=False).run()
    assert st_fbad.status == STATUS_FAILED and "必须返回 list/tuple" in st_fbad.error
    st_fwait = Runner([Step("m", lambda p: WAITING, needs=[], fanout=lambda p: [1], retries=0)],
                      tmp_path / "w_fan_wait", fsync=False).run()
    assert st_fwait.status == STATUS_FAILED and "WAITING" in st_fwait.error
    with pytest.raises(ValueError):
        Step("bad", lambda p: 1, fanout="no")
    with pytest.raises(ValueError):
        Step("bad", lambda p: 1, fanout=lambda p: [], fanout_workers=0)
    with pytest.raises(ValueError):
        Step("bad", lambda p: 1, fanout=lambda p: [], fanout_workers=True)
    with pytest.raises(ValueError):
        Step("bad", None, job={"kind": "sleep", "ms": 1}, fanout=lambda p: [])

    # 子工作流 subflow：父步骤内运行嵌套 Runner（独立 subflows/wf-<hash>/ 状态、trace、cache），
    # 结果聚合为 {子步骤名: data}、成本求和、source="subflow"；父步骤幂等复跑不重建子工作流
    sub_calls = []

    def sub_spec(p):
        sub_calls.append(p["prior"]["seed"])
        return [Step("s1", lambda q: StepResult(data=q["context"]["prior"]["seed"] + 1, tokens=2, cost_si=3), needs=[]),
                Step("s2", lambda q: StepResult(data=q["context"]["prior"]["seed"] * 10), needs=[])]

    wd_sub = tmp_path / "w_subflow"
    ssteps = [Step("seed", lambda p: StepResult(data=5), needs=[]),
              Step("wf", subflow=sub_spec, needs=["seed"]),
              Step("after", lambda p: StepResult(data=p["prior"]["wf"]), needs=["wf"])]
    st_sub = Runner(ssteps, wd_sub, fsync=False).run()
    assert st_sub.status == STATUS_DONE, st_sub.error
    assert st_sub.steps["wf"]["data"] == {"s1": 6, "s2": 50}
    assert st_sub.steps["wf"]["source"] == "subflow"
    assert st_sub.steps["wf"]["tokens"] == 2 and st_sub.steps["wf"]["cost_si"] == 3
    assert st_sub.steps["after"]["data"] == {"s1": 6, "s2": 50}
    wf_dirs = list((wd_sub / "subflows").iterdir())
    assert len(wf_dirs) == 1 and (wf_dirs[0] / "state.json").is_file() and (wf_dirs[0] / "trace.jsonl").is_file()
    assert json.loads((wf_dirs[0] / "state.json").read_text(encoding="utf-8"))["status"] == "done"
    sub_calls.clear()
    st_sub2 = Runner(ssteps, wd_sub, fsync=False).run()
    assert st_sub2.status == STATUS_DONE and sub_calls == []   # 父步骤幂等跳过，不再构造子工作流
    # 静态 Step 列表 subflow 与参数/边界校验
    st_static = Runner([Step("wf", subflow=[Step("a", lambda p: StepResult(data=1))], needs=[])],
                       tmp_path / "w_sub_static", fsync=False).run()
    assert st_static.status == STATUS_DONE and st_static.steps["wf"]["data"] == {"a": 1}
    with pytest.raises(ValueError):
        Step("bad", subflow=[])
    with pytest.raises(ValueError):
        Step("bad", subflow=[Step("a", lambda p: 1), Step("a", lambda p: 2)])
    with pytest.raises(ValueError):
        Step("bad", lambda p: 1, subflow=[Step("a", lambda p: 1)])
    with pytest.raises(ValueError):
        Step("bad", None, job={"kind": "sleep", "ms": 1}, subflow=[Step("a", lambda p: 1)])
    with pytest.raises(ValueError):
        Step("bad", subflow=[Step("a", lambda p: 1)], fanout=lambda p: [1])
    # 子工作流失败 → 父步骤按 retries 重试/fallback；非法子工作流定义按普通步骤异常处理
    def boom_sub(q):
        raise RuntimeError("子失败")

    st_sf = Runner([Step("wf", subflow=lambda p: [Step("boom", boom_sub, retries=0)],
                         fallback=lambda p: StepResult(data="fb"), retries=0, needs=[])],
                   tmp_path / "w_sub_fail", fsync=False).run()
    assert st_sf.status == STATUS_DONE and st_sf.steps["wf"]["data"] == "fb"
    assert st_sf.steps["wf"]["source"] == "fallback"
    st_sbad = Runner([Step("wf", subflow=lambda p: "nope", retries=0, needs=[])],
                     tmp_path / "w_sub_bad", fsync=False).run()
    assert st_sbad.status == STATUS_FAILED and "Step 的 list/tuple" in st_sbad.error

    # 进程级硬超时/取消（Step.process=True）：独立子进程运行，超时或 .cancel 时杀子进程树
    wd_proc = tmp_path / "w_proc"
    st_proc = Runner([Step("seed", lambda p: StepResult(data=41), needs=[]),
                      Step("calc", _proc_step_ok, needs=["seed"], process=True)],
                     wd_proc, fsync=False).run()
    assert st_proc.status == STATUS_DONE, st_proc.error
    assert st_proc.steps["calc"]["data"] == {"sum": 42}
    assert st_proc.steps["calc"]["tokens"] == 3 and st_proc.steps["calc"]["cost_si"] == 4
    assert st_proc.steps["calc"]["source"] == "process-step"

    def _pid_alive(pid):
        if os.name == "nt":
            r = subprocess.run(["tasklist", "/FI", "PID eq %d" % pid], capture_output=True,
                               text=True, encoding="utf-8", errors="replace")
            return str(pid) in (r.stdout or "")
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    pid_file = tmp_path / "proc_timeout_pid.txt"
    t0 = time.perf_counter()
    st_pt = Runner([Step("slow", _proc_step_sleep, needs=[], process=True, timeout=1.5, retries=0)],
                   tmp_path / "w_proc_timeout", context={"path": str(pid_file)}, fsync=False).run()
    dt_pt = time.perf_counter() - t0
    assert st_pt.status == STATUS_FAILED and "步骤超时" in (st_pt.error or "") and dt_pt < 5.0
    assert pid_file.is_file(), "子进程应在超时前写出 PID"
    pid = int(pid_file.read_text(encoding="utf-8"))
    time.sleep(0.2)
    assert not _pid_alive(pid), "超时后子进程应被杀死（pid=%d）" % pid

    # 外部 .cancel：运行中的进程步骤被硬取消（子进程被杀、任务 failed）
    pid_file2 = tmp_path / "proc_cancel_pid.txt"
    wd_pc = tmp_path / "w_proc_cancel"
    r_pc = Runner([Step("slow", _proc_step_sleep, needs=[], process=True)],
                  wd_pc, context={"path": str(pid_file2)}, fsync=False)
    box_pc = {}
    th_pc = threading.Thread(target=lambda: box_pc.setdefault("st", r_pc.run()))
    th_pc.start()
    wait_until = time.time() + 8
    while time.time() < wait_until and not pid_file2.is_file():
        time.sleep(0.05)
    assert pid_file2.is_file(), "子进程未在预期时间启动"
    RunStore(wd_pc).request_cancel("stop")
    th_pc.join(timeout=8)
    st_pc = box_pc.get("st")
    assert st_pc is not None and st_pc.status == STATUS_FAILED and "任务已取消" in (st_pc.error or "")
    pid2 = int(pid_file2.read_text(encoding="utf-8"))
    time.sleep(0.2)
    assert not _pid_alive(pid2), "取消后子进程应被杀死（pid=%d）" % pid2

    # process 步骤支持 WAITING 审批
    wd_pw = tmp_path / "w_proc_wait"
    r_pw = Runner([Step("gate", _proc_step_waiting, needs=[], process=True)], wd_pw, fsync=False)
    assert r_pw.run().status == STATUS_WAITING
    assert r_pw.approve("ok", by="alice") is True
    st_pw = r_pw.run()
    assert st_pw.status == STATUS_DONE and st_pw.steps["gate"]["data"] == "process-approved"

    # 参数/边界：process 非 bool、与 job/fanout/subflow 互斥；不可 pickle 的 lambda 按步骤失败处理
    with pytest.raises(ValueError):
        Step("bad", _proc_step_ok, process="yes")
    with pytest.raises(ValueError):
        Step("bad", _proc_step_ok, job={"kind": "sleep", "ms": 1}, process=True)
    with pytest.raises(ValueError):
        Step("bad", _proc_step_ok, fanout=lambda p: [1], process=True)
    with pytest.raises(ValueError):
        Step("bad", _proc_step_ok, subflow=[Step("a", lambda p: 1)], process=True)
    st_pbad = Runner([Step("bad", lambda p: StepResult(data=1), needs=[], process=True, retries=0)],
                     tmp_path / "w_proc_bad", fsync=False).run()
    assert st_pbad.status == STATUS_FAILED and "可 pickle" in (st_pbad.error or "")
    assert st.total_tokens() == 20


def test_runner_skips_completed_steps_on_resume(tmp_path):
    calls = []

    def first(_p):
        calls.append("first")
        return StepResult(data=1)

    def second(_p):
        calls.append("second")
        return StepResult(data=2)

    steps = [Step("first", first), Step("second", second)]
    Runner(steps, tmp_path).run()
    # 第二次（同一 workdir）：两步都已完成 → 不应再执行
    calls.clear()
    st = Runner(steps, tmp_path).run()
    assert calls == []
    assert st.status == STATUS_DONE


def test_runner_retries_then_succeeds(tmp_path):
    state = {"n": 0}

    def flaky(_p):
        state["n"] += 1
        if state["n"] < 3:
            raise RuntimeError("临时失败")
        return StepResult(data="ok")

    st = Runner([Step("flaky", flaky, retries=3)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert state["n"] == 3


def test_runner_falls_back_after_retries(tmp_path):
    def always_fail(_p):
        raise RuntimeError("挂了")

    def fallback(_p):
        return StepResult(data="降级结果")

    st = Runner([Step("x", always_fail, retries=1, fallback=fallback)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert st.steps["x"]["data"] == "降级结果"
    assert st.steps["x"]["ok"] is True


def test_runner_fails_without_fallback(tmp_path):
    def always_fail(_p):
        raise RuntimeError("无处降级")

    st = Runner([Step("x", always_fail, retries=0)], tmp_path).run()
    assert st.status == STATUS_FAILED
    assert "无处降级" in st.error


def test_runner_human_in_the_loop(tmp_path):
    def needs_approval(payload):
        if not payload.get("approved"):
            return WAITING
        return StepResult(data="approved-ok")

    r = Runner([Step("confirm", needs_approval)], tmp_path)
    st = r.run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "confirm"

    # 重新加载 runner（模拟进程重启）再 approve
    r2 = Runner([Step("confirm", needs_approval)], tmp_path)
    assert r2.approve("同意") is True
    st2 = r2.run()
    assert st2.status == STATUS_DONE
    assert st2.steps["confirm"]["data"] == "approved-ok"

    # 在 waiting 之前构造的 Runner，内存状态已过期；approve() 必须重新读盘并持锁，
    # 不能因为本地 state 还是 pending 而静默返回 False。
    stale_dir = tmp_path / "stale_approve"
    waiting_runner = Runner([Step("confirm", needs_approval)], stale_dir)
    stale_runner = Runner([Step("confirm", needs_approval)], stale_dir)
    assert waiting_runner.run().status == STATUS_WAITING
    assert stale_runner.approve("同意") is True
    st_stale = stale_runner.run()
    assert st_stale.status == STATUS_DONE and st_stale.steps["confirm"]["data"] == "approved-ok"

    # workdir 被其他写者占用时，approve() 应抛 RuntimeError（不能无锁覆盖），释放后可正常批准
    busy_dir = tmp_path / "busy_approve"
    approver = Runner([Step("confirm", needs_approval)], busy_dir, lock_timeout=0.1)
    holder = Runner([Step("confirm", needs_approval)], busy_dir)
    assert approver.run().status == STATUS_WAITING
    holder.store.acquire_lock(0)
    try:
        with pytest.raises(RuntimeError):
            approver.approve("同意")
    finally:
        holder.store.release_lock()
    assert Runner([Step("confirm", needs_approval)], busy_dir).approve("同意") is True

    # 磁盘状态（state.json 与备份）被删除/清空后，不能凭内存里的旧 waiting 状态批准并重建 state.json
    gone_dir = tmp_path / "gone_approve"
    gone_runner = Runner([Step("confirm", needs_approval)], gone_dir)
    assert gone_runner.run().status == STATUS_WAITING
    (gone_dir / "state.json").unlink()
    (gone_dir / "state.json.bak").unlink()
    assert gone_runner.approve("同意") is False
    assert not (gone_dir / "state.json").exists()

    # wait_timeout：等待超过上限后 run()/approve() 收尾为 failed（错误含“等待人工确认超时”）
    to_dir = tmp_path / "wait_timeout"
    r_to = Runner([Step("confirm", needs_approval)], to_dir, wait_timeout=0.1)
    assert r_to.run().status == STATUS_WAITING
    time.sleep(0.15)
    st_to = Runner([Step("confirm", needs_approval)], to_dir, wait_timeout=0.1).run()
    assert st_to.status == STATUS_FAILED and st_to.error.startswith("等待人工确认超时")
    assert st_to.waiting_step == "" and st_to.approved_step == ""
    to_dir2 = tmp_path / "wait_timeout_approve"
    r_to2 = Runner([Step("confirm", needs_approval)], to_dir2, wait_timeout=0.1)
    assert r_to2.run().status == STATUS_WAITING
    time.sleep(0.15)
    assert Runner([Step("confirm", needs_approval)], to_dir2, wait_timeout=0.1).approve("迟了") is False
    raw_to = json.loads((to_dir2 / "state.json").read_text(encoding="utf-8"))
    assert raw_to["status"] == "failed" and raw_to["error"].startswith("等待人工确认超时")
    for bad in (0, -1, True, "5"):
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_to_bad", wait_timeout=bad)

    # reject/退回 + 审批人 by：reject 置 failed 清空审批字段；重新 run 可再次等待；approve 记录 approved_by
    rej_dir = tmp_path / "runner_reject"
    r_rej = Runner([Step("confirm", needs_approval)], rej_dir)
    assert r_rej.run().status == STATUS_WAITING
    assert r_rej.reject("退回修改", by="bob") is True
    raw_rej = json.loads((rej_dir / "state.json").read_text(encoding="utf-8"))
    assert raw_rej["status"] == "failed" and raw_rej["error"] == "人工拒绝：退回修改"
    assert raw_rej["waiting_step"] == "" and raw_rej["approved_step"] == "" and raw_rej["waiting_input"] == {}
    assert r_rej.reject("x") is False
    assert Runner([Step("confirm", needs_approval)], rej_dir).run().status == STATUS_WAITING
    r_by = Runner([Step("confirm", needs_approval)], rej_dir)
    assert r_by.approve("同意", by="alice") is True
    raw_by = json.loads((rej_dir / "state.json").read_text(encoding="utf-8"))
    assert raw_by["status"] == "running" and raw_by["waiting_input"]["approved_by"] == "alice"
    assert raw_by["waiting_input"]["note"] == "同意"
    with pytest.raises(ValueError):
        r_by.reject("x", by=123)

    # approve(data=...)：审批时可修改步骤结果 —— 恢复时不执行该步，source="manual"、留痕 manual_by/manual_note，
    # 下游 prior 读到人工修订值；不带 data 仍照旧执行（上面用例已覆盖）
    ov_dir = tmp_path / "runner_override"
    ov_calls = []

    def gate(payload):
        ov_calls.append(dict(payload))
        if not payload.get("approved"):
            return WAITING
        return StepResult(data="original")

    def after(payload):
        return StepResult(data={"gate": payload["prior"]["gate"]})

    r_ov = Runner([Step("gate", gate), Step("after", after)], ov_dir)
    assert r_ov.run().status == STATUS_WAITING
    # 未带 data 的非法参数/不可序列化数据：不落盘、不改状态
    with pytest.raises(ValueError):
        r_ov.approve("x", data={1, 2})
    with pytest.raises(ValueError):
        r_ov.approve("x", source=123, data="v")
    assert json.loads((ov_dir / "state.json").read_text(encoding="utf-8"))["status"] == "waiting"
    assert r_ov.approve("人工修订", by="carol", data={"text": "改好了"}) is True
    st_ov = r_ov.run()
    assert st_ov.status == STATUS_DONE
    g_ov = st_ov.steps["gate"]
    assert g_ov["data"] == {"text": "改好了"} and g_ov["source"] == "manual"
    assert g_ov["manual"] is True and g_ov["manual_by"] == "carol" and g_ov["manual_note"] == "人工修订"
    assert st_ov.steps["after"]["data"] == {"gate": {"text": "改好了"}}
    assert all(not c.get("approved") for c in ov_calls)
    evs_ov = [e for e in RunStore(ov_dir).events() if e.get("event") == "manual_override"]
    assert evs_ov and evs_ov[-1]["step"] == "gate" and evs_ov[-1]["by"] == "carol"
    assert any(row.get("event") == "manual_override" and row.get("by") == "carol" for row in r_ov.trace.rows)
    # 幂等复跑：不重跑 gate/after，覆盖值保留
    st_ov2 = Runner([Step("gate", gate), Step("after", after)], ov_dir).run()
    assert st_ov2.status == STATUS_DONE and st_ov2.steps["gate"]["data"] == {"text": "改好了"}
    assert all(not c.get("approved") for c in ov_calls)
    # 非 waiting 状态 approve(data=...) 返回 False
    assert r_ov.approve("x", data="y") is False

    # 审批 webhook 通知：wait/approve/rejected POST JSON（默认事件），失败只写 trace、不阻塞任务
    notified = []

    class _NotifyHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n)
            try:
                notified.append(json.loads(body.decode("utf-8")))
            except Exception:  # noqa: BLE001
                notified.append({"raw": body.decode("utf-8", "replace")})
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _NotifyHandler)
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_thread.start()
    try:
        hook_url = "http://127.0.0.1:%d/hook" % srv.server_address[1]
        wd_nt = tmp_path / "runner_notify"
        r_nt = Runner([Step("confirm", needs_approval)], wd_nt, notify_url=hook_url, notify_timeout=2.0)
        assert r_nt.run().status == STATUS_WAITING
        assert any(e.get("event") == "wait" and e.get("step") == "confirm" and e.get("task") == "task"
                   for e in notified)
        assert r_nt.approve("通知同意", by="nina") is True
        assert any(e.get("event") == "approve" and e.get("by") == "nina" and e.get("note") == "通知同意"
                   for e in notified)
        assert r_nt.run().status == STATUS_DONE
        wd_nt2 = tmp_path / "runner_notify_rej"
        r_nt2 = Runner([Step("confirm", needs_approval)], wd_nt2, notify_url=hook_url, notify_timeout=2.0)
        assert r_nt2.run().status == STATUS_WAITING
        assert r_nt2.reject("不行", by="bob") is True
        assert any(e.get("event") == "rejected" and e.get("by") == "bob" for e in notified)
        assert not any(e.get("event") == "done" for e in notified)   # 默认不通知 done
        # notify_events 可定制
        wd_nt3 = tmp_path / "runner_notify_custom"
        r_nt3 = Runner([Step("x", lambda p: StepResult(data=1), needs=[])], wd_nt3,
                       notify_url=hook_url, notify_events=("done",), notify_timeout=2.0)
        assert r_nt3.run().status == STATUS_DONE
        assert any(e.get("event") == "done" for e in notified)
        # 通知失败不阻塞任务：不可达 URL 只写 trace notify_error
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        dead_port = sock.getsockname()[1]
        sock.close()
        wd_nt4 = tmp_path / "runner_notify_bad"
        r_nt4 = Runner([Step("confirm", needs_approval)], wd_nt4,
                       notify_url="http://127.0.0.1:%d/hook" % dead_port, notify_timeout=0.3)
        assert r_nt4.run().status == STATUS_WAITING
        assert any(row.get("event") == "notify_error" for row in r_nt4.trace.rows)
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_nt_bad", notify_url="ftp://x")
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_nt_bad2", notify_url=hook_url, notify_timeout=0)
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_nt_bad3", notify_events="wait")
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_nt_bad4", notify_events=[123])
    finally:
        srv.shutdown()
        srv.server_close()

    # 子工作流审批：子 gate WAITING → 父步骤 WAITING；父 approve(note, by) 后重跑把审批转发给子 Runner
    wd_subw = tmp_path / "subflow_wait"
    sub_gate_payloads = []

    def sub_gate(q):
        sub_gate_payloads.append({"approved": q.get("approved"), "note": q.get("note")})
        if not q.get("approved"):
            return WAITING
        return StepResult(data="child-ok")

    def sub_wait_spec(p):
        return [Step("cg", sub_gate, needs=[]),
                Step("cg2", lambda q: StepResult(data=q["prior"]["cg"] + "!"), needs=["cg"])]

    r_sw = Runner([Step("parent0", lambda p: StepResult(data="P0"), needs=[]),
                   Step("wf", subflow=sub_wait_spec, needs=["parent0"])],
                  wd_subw, fsync=False)
    st_sw = r_sw.run()
    assert st_sw.status == STATUS_WAITING and st_sw.waiting_step == "wf"
    wf_dir_sw = next((wd_subw / "subflows").iterdir())
    child_raw = json.loads((wf_dir_sw / "state.json").read_text(encoding="utf-8"))
    assert child_raw["status"] == "waiting" and child_raw["waiting_step"] == "cg"
    assert r_sw.approve("子审批通过", by="alice") is True
    st_sw2 = r_sw.run()
    assert st_sw2.status == STATUS_DONE, st_sw2.error
    assert st_sw2.steps["wf"]["data"] == {"cg": "child-ok", "cg2": "child-ok!"}
    assert st_sw2.steps["wf"]["source"] == "subflow"
    child_state = RunStore(wf_dir_sw).load()
    assert child_state.status == STATUS_DONE and child_state.steps["cg"]["data"] == "child-ok"
    assert any(r.get("approved") and r.get("note") == "子审批通过" for r in sub_gate_payloads)
    child_trace = [json.loads(line) for line in (wf_dir_sw / "trace.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    assert any(row.get("event") == "approve" and row.get("by") == "alice" for row in child_trace)


def test_runner_crash_then_resume(tmp_path):
    """模拟「第一步完成后进程崩溃」：新 Runner 应从第二步继续，不重跑第一步。"""
    calls = []

    def a(_p):
        calls.append("a")
        return StepResult(data="A")

    def b(_p):
        calls.append("b")
        return StepResult(data="B")

    # 只跑第一步：构造一个只含 a 的 runner
    Runner([Step("a", a)], tmp_path).run()
    # 再跑完整两步（模拟重启后的续跑）
    st = Runner([Step("a", a), Step("b", b)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert calls == ["a", "b"]     # a 只执行了一次


def test_runner_reruns_when_input_changes(tmp_path):
    """输入变了就必须重跑（否则会复用过期结果）。"""
    calls = []

    def a(_p):
        calls.append("a")
        return StepResult(data="A")

    steps = [Step("a", a)]
    Runner(steps, tmp_path, context={"v": 1}).run()
    Runner(steps, tmp_path, context={"v": 2}).run()
    assert calls == ["a", "a"]


def test_cache_and_trace(tmp_path):
    c = Cache(tmp_path / "c.jsonl")
    assert c.get("k") is None
    c.put("k", {"v": 1}, tokens=7)
    assert c.get("k") == {"v": 1}
    assert c.stats()["hits"] == 1
    c.close()

    t = Trace(tmp_path / "t.jsonl")
    t.log("step_ok", step="a")
    t.log("retry", step="a")
    t.log("cache_hit", step="a")
    s = t.summary()
    assert s["steps"] == 1 and s["retries"] == 1 and s["cache_hits"] == 1
    t.close()

    # 缓存治理：FIFO（默认）/ LRU 淘汰、TTL 过期、单条大小上限、Runner 参数校验
    cf = Cache(tmp_path / "c_fifo.jsonl", max_entries=2)
    cf.put("a", 1)
    cf.put("b", 2)
    assert cf.get("a") == 1
    cf.put("c", 3)
    assert cf.has("b") and cf.has("c") and not cf.has("a")
    cf.close()
    cl = Cache(tmp_path / "c_lru.jsonl", max_entries=2, policy="lru")
    cl.put("a", 1)
    cl.put("b", 2)
    assert cl.get("a") == 1
    cl.put("c", 3)
    assert cl.has("a") and cl.has("c") and not cl.has("b")
    cl.close()
    ct = Cache(tmp_path / "c_ttl.jsonl", ttl_seconds=0.2)
    ct.put("k", {"v": 1})
    assert ct.get("k") == {"v": 1}
    time.sleep(0.25)
    assert ct.get("k") is None and ct.expirations >= 1
    ct.close()
    cb = Cache(tmp_path / "c_size.jsonl", max_entry_bytes=60)
    with pytest.raises(ValueError):
        cb.put("big", "x" * 100)
    cb.put("ok", 1)
    assert cb.get("ok") == 1 and not cb.has("big")
    cb.close()
    for bad in (0, -1, True, "10"):
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_cbad", cache_dir=str(tmp_path / "c.jsonl"), cache_ttl_seconds=bad)
    for bad in (0, -1, True, 1.5, "10"):
        with pytest.raises(ValueError):
            Runner([], tmp_path / "w_cbad", cache_dir=str(tmp_path / "c.jsonl"), cache_max_entry_bytes=bad)
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w_cbad", cache_dir=str(tmp_path / "c.jsonl"), cache_policy="random")

    # Trace(max_rows) 只保留最近 rows（内存有界），文件仍完整
    t2 = Trace(tmp_path / "t_cap.jsonl", max_rows=2)
    for i in range(4):
        t2.log("step_ok", step="s%d" % i)
    assert [r["step"] for r in t2.rows] == ["s2", "s3"]
    assert len((tmp_path / "t_cap.jsonl").read_text(encoding="utf-8").splitlines()) == 4
    assert t2.summary()["events"] == 2
    with pytest.raises(ValueError):
        Trace(max_rows=0)
    t2.close()
    rcap = Runner([Step("a", lambda p: StepResult(data=1)), Step("b", lambda p: StepResult(data=2))],
                  tmp_path / "w_trace_cap", trace_path=str(tmp_path / "rt.jsonl"), trace_max_rows=1,
                  fsync=False)
    assert rcap.run().status == STATUS_DONE and len(rcap.trace.rows) <= 1
    with pytest.raises(ValueError):
        Runner([], tmp_path / "w_tbad", trace_max_rows=0)

    # metrics()：JSON 可序列化指标快照（状态/步数/成本/trace 汇总）
    r_met = Runner([Step("a", lambda p: StepResult(data=1, tokens=4, cost_si=5))],
                   tmp_path / "w_metrics", fsync=False)
    st_met = r_met.run()
    m = r_met.metrics()
    assert st_met.status == STATUS_DONE
    assert m["status"] == "done" and m["steps_planned"] == 1 and m["steps_recorded"] == 1 and m["steps_ok"] == 1
    assert m["tokens"] == 4 and m["cost_si"] == 5 and m["trace"]["steps"] == 1 and m["duration_s"] >= 0
    json.dumps(m)
    prom = r_met.metrics_prometheus()
    assert 'taskflow_steps_planned{task_id="task",status="done"} 1' in prom
    assert 'taskflow_tokens_total{task_id="task",status="done"} 4' in prom
    assert "# TYPE taskflow_tokens_total counter" in prom and prom.endswith("\n")
    esc = render_prometheus({"task_id": 'a"b\nc', "status": "x", "steps_planned": 2, "trace": {}})
    assert 'taskflow_steps_planned{task_id="a\\"b\\nc",status="x"} 2' in esc


# --------------------------------------------------------------------------
# 2026-12-30 边界/缺陷回归：审批隔离、state 校验、缓存接通、输入契约
# --------------------------------------------------------------------------
def test_approval_does_not_leak_to_next_gate(tmp_path):
    """两个都要人工确认的步骤：批准 gate1 不能把 gate2 一起放行。"""
    calls = []

    def gate(name):
        def fn(payload):
            calls.append((name, payload.get("approved"), payload.get("note")))
            if not payload.get("approved"):
                return WAITING
            return StepResult(data=name + "-ok")
        return fn

    steps = [Step("gate1", gate("gate1")), Step("gate2", gate("gate2"))]
    r = Runner(steps, tmp_path)
    assert r.run().status == STATUS_WAITING
    assert r.approve("第一次确认") is True
    st = r.run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "gate2"
    assert calls[-1] == ("gate2", False, ""), "gate2 不应收到 gate1 的 approved/note"

    r2 = Runner(steps, tmp_path)
    assert r2.approve("第二次确认") is True
    st = r2.run()
    assert st.status == STATUS_DONE
    gate2_calls = [c for c in calls if c[0] == "gate2"]
    assert gate2_calls[-1] == ("gate2", True, "第二次确认")


def test_approve_event_records_step_name(tmp_path):
    r = Runner([Step("confirm", lambda p: WAITING)], tmp_path)
    assert r.run().status == STATUS_WAITING
    assert r.approve("同意") is True
    ev = [e for e in RunStore(tmp_path).events() if e.get("event") == "approve"]
    assert ev and ev[0]["step"] == "confirm" and ev[0]["note"] == "同意"
    tr = [row for row in r.trace.rows if row.get("event") == "approve"]
    assert tr and tr[0]["step"] == "confirm"


def test_approval_clears_after_done_and_new_step_not_approved(tmp_path):
    def gate(payload):
        return WAITING if not payload.get("approved") else StepResult(data="ok")

    def after(payload):
        return StepResult(data={"approved": payload.get("approved"), "note": payload.get("note")})

    r = Runner([Step("gate", gate)], tmp_path)
    r.run()
    r.approve("ok")
    assert r.run().status == STATUS_DONE
    st = Runner([Step("gate", gate), Step("after", after)], tmp_path).run()
    assert st.status == STATUS_DONE
    assert st.steps["after"]["data"] == {"approved": False, "note": ""}


def test_approval_clears_after_failure(tmp_path):
    """批准后该步失败 → 审批消息不残留；重试该步时必须重新等人工确认。"""
    fail = {"on": True}

    def gate1(payload):
        return WAITING if not payload.get("approved") else StepResult(data="g1")

    def gate2(payload):
        if fail["on"]:
            raise RuntimeError("下游失败")
        return WAITING if not payload.get("approved") else StepResult(data="g2")

    steps = [Step("gate1", gate1), Step("gate2", gate2, retries=0)]
    r = Runner(steps, tmp_path)
    assert r.run().status == STATUS_WAITING
    r.approve("g1-ok")
    assert r.run().status == STATUS_FAILED
    fail["on"] = False
    st = Runner(steps, tmp_path).run()
    assert st.status == STATUS_WAITING
    assert st.waiting_step == "gate2"


def test_state_wrong_types_do_not_crash_runner(tmp_path):
    store = RunStore(tmp_path)
    for i, raw in enumerate(({"cursor": "abc"}, {"steps": []}, {"status": "weird"}, {"waiting_input": []})):
        store.state_path.write_text(json.dumps(raw), encoding="utf-8")
        if i == 0:
            assert store.load() is None, raw          # 没有 journal：坏 state 当无状态
        else:
            rec = store.load()                        # 有 journal：从 journal 恢复已完成步骤
            assert rec is not None and rec.steps["a"]["ok"] is True, raw
        calls = []
        st = Runner([Step("a", lambda p: calls.append(1) or StepResult(data=1))], tmp_path).run()
        assert st.status == STATUS_DONE and calls == ([] if i > 0 else [1])


def test_state_unknown_field_is_ignored_not_reset(tmp_path):
    store = RunStore(tmp_path)
    store.state_path.write_text(json.dumps(
        {"task_id": "t9", "status": "running", "cursor": 0, "steps": {}, "future_field": 123}),
        encoding="utf-8")
    st = store.load()
    assert st is not None and st.task_id == "t9"
    assert not hasattr(st, "future_field")


def test_duplicate_step_names_rejected(tmp_path):
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1)), Step("a", lambda p: StepResult(data=2))], tmp_path)
    with pytest.raises(ValueError):
        Runner([Step("", lambda p: StepResult(data=1))], tmp_path)


def test_nonserializable_context_rejected_at_init(tmp_path):
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1))], tmp_path, context={"bad": {1, 2}})


def test_nonserializable_step_data_marks_failed_not_crash(tmp_path):
    called = []

    def bad(payload):
        return StepResult(data={1, 2}, error="集合不是 JSON")

    def after(payload):
        called.append("after")
        return StepResult(data=1)

    st = Runner([Step("bad", bad), Step("after", after)], tmp_path).run()
    assert st.status == STATUS_FAILED
    assert "JSON" in st.error
    assert called == []
    disk = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert disk["status"] == "failed"
    assert disk["cursor"] == 0


def test_runner_cache_hit_across_workdirs(tmp_path):
    calls = []

    def expensive(payload):
        calls.append(payload["context"]["v"])
        return StepResult(data={"v": payload["context"]["v"]}, tokens=100, source="llm")

    steps = [Step("expensive", expensive, cache=True)]
    cache = str(tmp_path / "cache.jsonl")
    st1 = Runner(steps, tmp_path / "w1", context={"v": 1}, cache_dir=cache).run()
    r2 = Runner(steps, tmp_path / "w2", context={"v": 1}, cache_dir=cache,
                trace_path=str(tmp_path / "trace2.jsonl"))
    st2 = r2.run()
    assert calls == [1], "第二个 workdir 同输入应命中缓存，不再调用"
    assert st2.status == STATUS_DONE
    assert st2.steps["expensive"]["source"] == "cache"
    assert st2.steps["expensive"]["data"] == {"v": 1}
    assert st2.total_tokens() == 0, "缓存命中本次没有真实花费"
    assert r2.trace.summary()["cache_hits"] == 1
    assert st1.total_tokens() == 100

    st3 = Runner(steps, tmp_path / "w3", context={"v": 2}, cache_dir=cache).run()
    assert calls == [1, 2]
    assert st3.steps["expensive"]["source"] == "llm"
    assert st3.total_tokens() == 100


def test_cache_must_be_opted_in_per_step(tmp_path):
    calls = []

    def fn(payload):
        calls.append(1)
        return StepResult(data=1, tokens=10)

    cache = str(tmp_path / "c.jsonl")
    Runner([Step("x", fn)], tmp_path / "w1", cache_dir=cache).run()
    Runner([Step("x", fn)], tmp_path / "w2", cache_dir=cache).run()
    assert calls == [1, 1], "默认不缓存（避免有副作用/人工步骤被跳过）"
    assert not Path(cache).exists()


def test_fallback_result_is_not_cached(tmp_path):
    calls = {"main": 0, "fallback": 0}

    def main(payload):
        calls["main"] += 1
        raise RuntimeError("no")

    def fb(payload):
        calls["fallback"] += 1
        return StepResult(data="fallback")

    steps = [Step("x", main, retries=0, fallback=fb, cache=True)]
    cache = str(tmp_path / "c.jsonl")
    st1 = Runner(steps, tmp_path / "w1", cache_dir=cache).run()
    st2 = Runner(steps, tmp_path / "w2", cache_dir=cache).run()
    assert st1.status == STATUS_DONE and st2.status == STATUS_DONE
    assert calls == {"main": 2, "fallback": 2}, "降级结果不应被缓存（不然以后永远不再试主路径）"
    assert st2.steps["x"]["source"] == "fallback"


def test_cache_put_failure_does_not_dirty_memory(tmp_path):
    c = Cache(tmp_path / "c.jsonl")
    with pytest.raises(TypeError):
        c.put("k", {1, 2})
    assert not c.has("k") and c.get("k") is None
    c.close()


# --------------------------------------------------------------------------
# 2026-12-30 性能优化：步骤数据分文件 + 增量指纹链（key_scheme=2）；旧任务兼容
# --------------------------------------------------------------------------
def test_state_v2_metadata_only_and_load_reconstructs(tmp_path):
    calls = []

    def mk(name):
        def fn(payload):
            calls.append(name)
            return StepResult(data={"name": name}, tokens=2)
        return fn

    steps = [Step("a", mk("a")), Step("b", mk("b"))]
    st = Runner(steps, tmp_path).run()
    assert st.status == STATUS_DONE
    raw = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert raw["key_scheme"] == 2
    assert "steps" not in raw, "state.json 只存任务级字段，不内联步骤数据/元数据"
    assert (tmp_path / "state.json").stat().st_size < 2000
    rows = [json.loads(line) for line in (tmp_path / "steps.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    by_name = {r["name"]: r["state"] for r in rows}
    assert set(by_name) == {"a", "b"}
    for name in ("a", "b"):
        assert by_name[name]["data"] == {"name": name}, "步骤数据追加在 steps.jsonl"
        assert by_name[name].get("data_fp")
    loaded = RunStore(tmp_path).load()
    assert loaded.steps["a"]["data"] == {"name": "a"}
    assert loaded.steps["b"]["data"] == {"name": "b"}
    assert loaded.total_tokens() == 4

    calls.clear()
    r2 = Runner(steps, tmp_path)
    st2 = r2.run()
    assert calls == [] and st2.status == STATUS_DONE
    assert r2.result_of("b") == {"name": "b"}


def test_state_v2_multi_step_rerun_on_context_change(tmp_path):
    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data=tag + str(payload["context"]["v"]))
        return fn

    steps = [Step("a", mk("a")), Step("b", mk("b"))]
    Runner(steps, tmp_path, context={"v": 1}).run()
    calls.clear()
    Runner(steps, tmp_path, context={"v": 1}).run()
    assert calls == [], "同输入重跑应全部幂等跳过"
    Runner(steps, tmp_path, context={"v": 2}).run()
    assert calls == ["a", "b"], "context 变化 → 指纹链变化 → 全部重跑"


def test_legacy_state_scheme1_still_skips_and_runs_new_step(tmp_path):
    """旧格式 state.json（无 key_scheme、内联 data、旧 key 算法）升级后仍能跳过已完成步骤。"""
    from taskflow.cache import fingerprint

    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data=tag)
        return fn

    ctx = {"v": 1}
    key_a = fingerprint({"step": "a", "context": ctx, "prior": {}})
    key_b = fingerprint({"step": "b", "context": ctx, "prior": {"a": "A"}})
    old = {
        "task_id": "legacy", "status": "done", "cursor": 2,
        "steps": {
            "a": {"key": key_a, "ok": True, "data": "A", "attempts": 1, "tokens": 0,
                  "cost_si": 0, "error": "", "ts": 0.0, "source": ""},
            "b": {"key": key_b, "ok": True, "data": "B", "attempts": 1, "tokens": 0,
                  "cost_si": 0, "error": "", "ts": 0.0, "source": ""},
        },
        "waiting_step": "", "waiting_input": {}, "tokens": 0, "cost_si": 0, "error": "",
    }
    (tmp_path / "state.json").write_text(json.dumps(old, ensure_ascii=False), encoding="utf-8")

    st = Runner([Step("a", mk("a")), Step("b", mk("b"))], tmp_path, context=ctx).run()
    assert st.status == STATUS_DONE and calls == []
    raw = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert raw.get("key_scheme", 1) == 1 and "data" in raw["steps"]["a"], "旧任务保持旧格式"

    st2 = Runner([Step("a", mk("a")), Step("b", mk("b")), Step("c", mk("c"))], tmp_path,
                 context=ctx).run()
    assert st2.status == STATUS_DONE and calls == ["c"], "旧任务新增步骤照常执行"

    # 离线迁移脚本：scheme1 → scheme2；迁移后同 context 新 Runner 全部按新 key 跳过
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUTF8"] = "1"
    script = str(ROOT / "scripts" / "migrate_state_v1_to_v2.py")
    # 错配 context：旧 key 校验失败，拒绝迁移（返回 4）
    r = subprocess.run([sys.executable, script, str(tmp_path), "--context-json", '{"v": 99}'],
                       capture_output=True, text=True, encoding="utf-8", env=env)
    assert r.returncode == 4
    # dry-run 不改文件
    r = subprocess.run([sys.executable, script, str(tmp_path), "--context-json", json.dumps(ctx), "--dry-run"],
                       capture_output=True, text=True, encoding="utf-8", env=env)
    assert r.returncode == 0 and json.loads(r.stdout)["dry_run"] is True
    assert json.loads((tmp_path / "state.json").read_text(encoding="utf-8")).get("key_scheme", 1) == 1
    # 正式迁移
    r = subprocess.run([sys.executable, script, str(tmp_path), "--context-json", json.dumps(ctx)],
                       capture_output=True, text=True, encoding="utf-8", env=env)
    assert r.returncode == 0, r.stdout + r.stderr
    out = json.loads(r.stdout)
    assert out["migrated"] is True and out["count"] == 3
    raw2 = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert raw2["key_scheme"] == 2 and "steps" not in raw2
    assert (tmp_path / "state.json.v1.bak").is_file() and (tmp_path / "steps.jsonl").is_file()
    # 再次迁移：无需迁移
    r = subprocess.run([sys.executable, script, str(tmp_path), "--context-json", json.dumps(ctx)],
                       capture_output=True, text=True, encoding="utf-8", env=env)
    assert r.returncode == 0 and json.loads(r.stdout)["migrated"] is False
    calls.clear()
    st3 = Runner([Step("a", mk("a")), Step("b", mk("b")), Step("c", mk("c"))], tmp_path,
                 context=ctx, fsync=False).run()
    assert st3.status == STATUS_DONE and calls == [], "迁移后同 context 应全部按新 key 跳过"
    # --spec 模式：带 version 的旧任务也能迁移并保持幂等跳过
    from taskflow.runner import _add_step_version

    spec_dir = tmp_path / "legacy_spec"
    spec_dir.mkdir()
    k_spec = fingerprint(_add_step_version({"step": "a", "context": ctx, "prior": {}},
                                           Step("a", mk("a"), version="v2")))
    (spec_dir / "state.json").write_text(json.dumps({
        "task_id": "legacy-spec", "status": "done", "cursor": 1,
        "steps": {"a": {"key": k_spec, "ok": True, "data": "A", "attempts": 1, "tokens": 1,
                        "cost_si": 2, "error": "", "ts": 0.0, "source": ""}},
        "waiting_step": "", "waiting_input": {}, "tokens": 1, "cost_si": 2, "error": "",
    }, ensure_ascii=False), encoding="utf-8")
    spec_file = tmp_path / "legacy_spec.py"
    spec_file.write_text(
        "from taskflow import Step\n"
        "steps = [Step('a', lambda p: None, needs=[], version='v2')]\n"
        "context = {'v': 1}\n", encoding="utf-8")
    r = subprocess.run([sys.executable, script, str(spec_dir), "--spec", str(spec_file)],
                       capture_output=True, text=True, encoding="utf-8", env=env)
    assert r.returncode == 0, r.stdout + r.stderr
    calls.clear()
    st4 = Runner([Step("a", mk("a"), needs=[], version="v2")], spec_dir, context=ctx, fsync=False).run()
    assert st4.status == STATUS_DONE and calls == [], "spec 迁移后同 version/context 应跳过"


def test_journal_partial_tail_line_is_ignored(tmp_path):
    """journal 尾部半行（崩溃时写一半）应被忽略，已有完整步骤仍可恢复。"""
    def a(payload):
        return StepResult(data="A")

    def b(payload):
        return StepResult(data="B")

    st = Runner([Step("a", a), Step("b", b)], tmp_path).run()
    assert st.status == STATUS_DONE
    with (tmp_path / "steps.jsonl").open("a", encoding="utf-8") as fh:
        fh.write('{"name": "c", "state": {"ok": tru')   # 模拟写到一半被杀
    loaded = RunStore(tmp_path).load()
    assert loaded is not None
    assert loaded.steps["a"]["data"] == "A" and loaded.steps["b"]["data"] == "B"
    assert "c" not in loaded.steps
    calls = []
    st2 = Runner([Step("a", a), Step("b", b), Step("c", lambda p: calls.append(1) or StepResult(data="C"))], tmp_path).run()
    assert st2.status == STATUS_DONE and calls == [1]


def test_done_auto_compacts_journal(tmp_path):
    """改输入重跑后：DONE 自动把 journal 压回每步一行，只留最新结果。"""
    def mk(tag):
        def fn(payload):
            return StepResult(data={"tag": tag, "v": payload["context"]["v"], "pad": "x" * 200})
        return fn

    steps = [Step("a", mk("a")), Step("b", mk("b"))]
    Runner(steps, tmp_path, context={"v": 1}).run()
    assert len((tmp_path / "steps.jsonl").read_text(encoding="utf-8").splitlines()) == 2
    Runner(steps, tmp_path, context={"v": 2}).run()
    lines = [json.loads(l) for l in (tmp_path / "steps.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    assert len(lines) == 2, "两次完整运行后 DONE 压缩为每步一行，而不是 4 行"
    by_name = {r["name"]: r["state"] for r in lines}
    assert by_name["a"]["data"]["v"] == 2 and by_name["b"]["data"]["v"] == 2
    loaded = RunStore(tmp_path).load()
    assert loaded.steps["a"]["data"]["v"] == 2 and loaded.steps["b"]["data"]["v"] == 2


def test_compact_manual_dedupes_latest(tmp_path):
    def a(payload):
        return StepResult(data="A1")

    def b(payload):
        return StepResult(data="B1")

    Runner([Step("a", a), Step("b", b)], tmp_path).run()
    # 模拟 journal 里已有同一步骤的旧行（比如上次重跑追加但还没到 DONE 就压缩）
    with (tmp_path / "steps.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"name": "a", "state": {"key": "old", "ok": True, "data": "A0"}}) + "\n")
        fh.write(json.dumps({"name": "b", "state": {"key": "new", "ok": True, "data": "B2"}}) + "\n")
    assert len((tmp_path / "steps.jsonl").read_text(encoding="utf-8").splitlines()) == 4
    info = RunStore(tmp_path).compact()
    assert info["steps"] == 2 and info["after"] < info["before"]
    lines = [json.loads(l) for l in (tmp_path / "steps.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    assert len(lines) == 2
    loaded = RunStore(tmp_path).load()
    assert loaded.steps["a"]["data"] == "A0" and loaded.steps["b"]["data"] == "B2"


def test_compact_on_empty_dir_and_waiting_state(tmp_path):
    from taskflow import RunStore

    info = RunStore(tmp_path / "empty").compact()
    assert info["steps"] == 0 and info["before"] == 0 and info["after"] == 0
    assert RunStore(tmp_path / "empty").load() is None

    def a(payload):
        return StepResult(data="A")

    def gate(payload):
        return WAITING if not payload.get("approved") else StepResult(data="G")

    d = tmp_path / "wait"
    r = Runner([Step("a", a), Step("gate", gate)], d)
    st = r.run()
    assert st.status == STATUS_WAITING
    assert len((d / "steps.jsonl").read_text(encoding="utf-8").splitlines()) == 1   # 只有 a
    # 等待期间手动压缩（不传 state）：已完成步骤仍在，任务仍可继续
    RunStore(d).compact()
    st2 = Runner([Step("a", a), Step("gate", gate)], d)
    assert st2.approve("ok") is True
    st3 = st2.run()
    assert st3.status == STATUS_DONE and st3.steps["gate"]["data"] == "G"
    assert len((d / "steps.jsonl").read_text(encoding="utf-8").splitlines()) == 2


# --------------------------------------------------------------------------
# 2026-12-30 极致优化：fsync 可选 / 句柄复用 / scheme2 跳过不构造 payload
# --------------------------------------------------------------------------
def test_fsync_flag_controls_os_fsync(tmp_path, monkeypatch):
    import taskflow.state as sm

    calls = []
    monkeypatch.setattr(sm.os, "fsync", lambda fd: calls.append(fd))

    st = Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "safe").run()
    assert st.status == STATUS_DONE
    assert len(calls) >= 1, "默认 fsync=True 应调用 os.fsync（掉电安全）"

    calls.clear()
    d = tmp_path / "fast"
    st2 = Runner([Step("a", lambda p: StepResult(data=1))], d, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == [], "fsync=False 不调用 os.fsync"
    assert RunStore(d).load().steps["a"]["data"] == 1, "fsync=False 仍能正常读回"
    # 幂等复跑也不调用 fsync
    Runner([Step("a", lambda p: StepResult(data=1))], d, fsync=False).run()
    assert calls == []


def test_store_handles_closed_after_run(tmp_path):
    r = Runner([Step("a", lambda p: StepResult(data=1)), Step("b", lambda p: StepResult(data=2))], tmp_path)
    r.run()
    assert r.store._steps_fh is None and r.store._events_fh is None, "run 结束应关闭文件句柄"
    assert len(RunStore(tmp_path).events()) >= 3


def test_scheme2_skip_does_not_build_payload(tmp_path, monkeypatch):
    """已完成的步骤在 scheme2 重扫时只算 key/链，不构造 prior payload。"""
    steps = [Step("a", lambda p: StepResult(data="A")),
             Step("b", lambda p: StepResult(data="B")),
             Step("c", lambda p: StepResult(data="C"))]
    Runner(steps, tmp_path).run()
    r2 = Runner(steps, tmp_path)
    calls = []
    orig = r2._step_input

    def spy(st, step):
        calls.append(step.name)
        return orig(st, step)

    monkeypatch.setattr(r2, "_step_input", spy)
    st = r2.run()
    assert st.status == STATUS_DONE
    assert calls == [], "全部跳过时不应构造任何 payload"


def test_deep_nested_json_fails_gracefully(tmp_path):
    """超深嵌套：若解释器 json 抛 RecursionError → 步骤 failed / context 初始化 ValueError；
    若当前解释器能序列化（不同 Python 版本/平台行为可能不同）→ 任务正常完成、不崩溃。
    这里只测库对 RecursionError 的兜底，不假设某个固定深度必然触发。
    """
    def deep(n):
        root = []
        cur = root
        for _ in range(n):
            nxt = []
            cur.append(nxt)
            cur = nxt
        return root

    d = deep(3000)
    try:
        json.dumps(d)
        serializable = True
    except RecursionError:
        serializable = False
    if serializable:
        st = Runner([Step("deep", lambda p: StepResult(data=d))], tmp_path / "data",
                    fsync=False).run()
        assert st.status == STATUS_DONE
        st2 = Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "ctx",
                     context={"deep": d}, fsync=False).run()
        assert st2.status == STATUS_DONE
        return

    st = Runner([Step("deep", lambda p: StepResult(data=d))], tmp_path / "data").run()
    assert st.status == STATUS_FAILED
    assert "JSON" in st.error
    disk = json.loads((tmp_path / "data" / "state.json").read_text(encoding="utf-8"))
    assert disk["status"] == "failed"
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "ctx", context={"deep": d})


# --------------------------------------------------------------------------
# 2026-12-30 分支 feat/needs-and-lock：Step(needs) / workdir 单写者锁 / events 裁剪
# --------------------------------------------------------------------------
def test_step_needs_limits_prior_payload(tmp_path):
    seen = {}

    def mk(tag):
        def fn(payload):
            seen[tag] = sorted((payload.get("prior") or {}).keys())
            return StepResult(data=tag)
        return fn

    steps = [
        Step("a", mk("a")),
        Step("b", mk("b"), needs=["a"]),
        Step("c", mk("c"), needs=[]),
        Step("d", mk("d")),                # needs=None：拿全部前序（兼容旧行为）
    ]
    st = Runner(steps, tmp_path).run()
    assert st.status == STATUS_DONE
    assert seen == {"a": [], "b": ["a"], "c": [], "d": ["a", "b", "c"]}

    seen.clear()
    st2 = Runner(steps, tmp_path).run()
    assert st2.status == STATUS_DONE and seen == {}, "needs 步骤同样幂等跳过"


def test_step_needs_validation(tmp_path):
    fn = lambda p: StepResult(data=1)  # noqa: E731
    with pytest.raises(ValueError):
        Step("x", fn, needs="a")            # 单个字符串不接受
    with pytest.raises(ValueError):
        Runner([Step("a", fn), Step("b", fn, needs=["a", "a"])], tmp_path / "dup")
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=["b"]), Step("b", fn)], tmp_path / "forward")
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=["a"])], tmp_path / "self")
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=["nope"])], tmp_path / "unknown")
    with pytest.raises(ValueError):
        Runner([Step("a", fn), Step("b", fn, needs=[""])], tmp_path / "empty")


def test_workdir_lock_blocks_concurrent_runner(tmp_path):
    import threading

    started = threading.Event()
    release = threading.Event()

    def slow(payload):
        started.set()
        release.wait(3)
        return StepResult(data=1)

    d = tmp_path / "shared"
    r1 = Runner([Step("slow", slow, retries=0)], d)
    errs = []

    def run1():
        try:
            r1.run()
        except Exception as exc:  # noqa: BLE001
            errs.append(exc)

    t = threading.Thread(target=run1)
    t.start()
    try:
        assert started.wait(2), "第一个 Runner 应已进入步骤执行（持锁）"
        r2 = Runner([Step("slow", slow, retries=0)], d)
        with pytest.raises(RuntimeError):
            r2.run()
    finally:
        release.set()
        t.join(5)
    assert not errs, errs
    # 锁释放后，新 Runner 可以正常恢复/幂等完成
    st = Runner([Step("slow", slow, retries=0)], d).run()
    assert st.status == STATUS_DONE
    assert r1.store._lock_fh is None


def test_workdir_lock_released_on_failure(tmp_path):
    def boom(payload):
        raise RuntimeError("fail")

    d = tmp_path / "fail"
    st = Runner([Step("x", boom, retries=0)], d).run()
    assert st.status == STATUS_FAILED
    # 失败后锁已释放，新 Runner 可重试
    st2 = Runner([Step("x", lambda p: StepResult(data="ok"))], d).run()
    assert st2.status == STATUS_DONE


def test_trim_events_keeps_latest(tmp_path):
    s = RunStore(tmp_path)
    for i in range(10):
        s.event("e", i=i)
    info = s.trim_events(keep_last=3)
    assert info["kept"] == 3 and info["removed"] == 7
    rows = s.events()
    assert [r["i"] for r in rows] == [7, 8, 9]
    assert s.trim_events(0)["kept"] == 0 and s.events() == []
    assert RunStore(tmp_path / "empty").trim_events()["kept"] == 0


# --------------------------------------------------------------------------
# 2026-12-30 继续抬：cache 上限/淘汰/compact + 锁等待超时
# --------------------------------------------------------------------------
def test_cache_max_entries_evicts_and_compacts(tmp_path):
    p = tmp_path / "cache.jsonl"
    c = Cache(p, max_entries=2)
    c.put("a", 1, tokens=3)
    c.put("b", 2)
    c.put("c", 3)
    assert not c.has("a") and c.has("b") and c.has("c")
    assert c.get("a") is None
    assert c.evictions == 1
    c.close()

    c2 = Cache(p, max_entries=2)          # 墓碑生效：淘汰的 a 不会复活
    assert not c2.has("a") and c2.get("b") == 2 and c2.get("c") == 3
    lines_before = len([l for l in p.read_text(encoding="utf-8").splitlines() if l.strip()])
    info = c2.compact()
    assert info["entries"] == 2
    lines_after = len([l for l in p.read_text(encoding="utf-8").splitlines() if l.strip()])
    assert lines_before == 4 and lines_after == 2   # a、墓碑、b、c -> 只剩 b、c

    c3 = Cache(p, max_entries=2)
    assert not c3.has("a") and c3.has("b") and c3.has("c")
    with pytest.raises(ValueError):
        Cache(tmp_path / "bad.jsonl", max_entries=0)
    c2.close()
    c3.close()


def test_cache_auto_compacts_when_tombstones_many(tmp_path):
    p = tmp_path / "auto.jsonl"
    c = Cache(p, max_entries=10)
    for i in range(100):
        c.put("k%03d" % i, {"i": i})
    c.close()
    lines = len([l for l in p.read_text(encoding="utf-8").splitlines() if l.strip()])
    assert c.evictions == 90 and len(c.data) == 10
    assert lines < 100, "墓碑超过阈值后应自动 compact，文件不再只增不减"
    c2 = Cache(p, max_entries=10)
    assert len(c2.data) == 10
    for i in range(90, 100):
        assert c2.get("k%03d" % i) == {"i": i}
    c2.close()


def test_runner_cache_max_entries_param(tmp_path):
    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data=tag, tokens=1)
        return fn

    cache = str(tmp_path / "c.jsonl")
    r1 = Runner([Step("a", mk("a"), cache=True), Step("b", mk("b"), cache=True)],
                tmp_path / "w1", cache_dir=cache, cache_max_entries=2)
    st = r1.run()
    assert st.status == STATUS_DONE and r1.cache.max_entries == 2
    assert len(r1.cache.data) == 2

    calls.clear()
    Runner([Step("a", mk("a"), cache=True)], tmp_path / "w2", cache_dir=cache).run()
    assert calls == [], "w2 只跑 a，应命中缓存"


def test_lock_timeout_fails_after_waiting(tmp_path):
    import threading
    import time

    started = threading.Event()
    release = threading.Event()

    def slow(payload):
        started.set()
        release.wait(3)
        return StepResult(data=1)

    d = tmp_path / "d"
    r1 = Runner([Step("slow", slow, retries=0)], d)
    t = threading.Thread(target=r1.run)
    t.start()
    try:
        assert started.wait(2)
        r2 = Runner([Step("slow", slow, retries=0)], d, lock_timeout=0.15)
        t0 = time.perf_counter()
        with pytest.raises(RuntimeError):
            r2.run()
        waited = time.perf_counter() - t0
        assert waited >= 0.1, "lock_timeout 应等待接近 0.15s 才失败，而不是立即失败"
    finally:
        release.set()
        t.join(5)
    assert r1.state.status == STATUS_DONE


def test_lock_timeout_waits_until_released(tmp_path):
    import threading
    import time

    started = threading.Event()
    release = threading.Event()
    calls = []

    def slow(payload):
        calls.append(1)
        started.set()
        release.wait(3)
        return StepResult(data=1)

    d = tmp_path / "wait"
    r1 = Runner([Step("slow", slow, retries=0)], d)
    t = threading.Thread(target=r1.run)
    t.start()
    try:
        assert started.wait(2)
        threading.Timer(0.2, release.set).start()
        r2 = Runner([Step("slow", slow, retries=0)], d, lock_timeout=2.0)
        t0 = time.perf_counter()
        st = r2.run()          # r2 在 r1 完成前构造并等锁；拿到锁后重读 state=done → 幂等跳过
        waited = time.perf_counter() - t0
        assert st.status == STATUS_DONE and waited >= 0.15
        assert len(calls) == 1, "拿到锁后应重新读盘，看到 r1 已完成 → 幂等跳过，不重复执行"
    finally:
        release.set()
        t.join(5)


# --------------------------------------------------------------------------
# 2026-12-30 分支 feat/parallel-dag：单机并行 DAG（ThreadPoolExecutor）
# --------------------------------------------------------------------------
def test_parallel_runs_concurrently_with_limit(tmp_path):
    import threading
    import time

    lock = threading.Lock()
    stat = {"active": 0, "max": 0}

    def mk(i):
        def fn(payload):
            with lock:
                stat["active"] += 1
                stat["max"] = max(stat["max"], stat["active"])
            time.sleep(0.12)
            with lock:
                stat["active"] -= 1
            return StepResult(data=i)
        return fn

    steps = [Step("s%d" % i, mk(i), needs=[]) for i in range(6)]
    st = Runner(steps, tmp_path, max_workers=3).run()
    assert st.status == STATUS_DONE
    # 并发事实由 max_active 证明；不要用墙钟上限（Windows runner 负载高时会误报）
    assert 2 <= stat["max"] <= 3, "应真的并行，且不超过 max_workers=3"


def test_parallel_dag_dependencies_and_join(tmp_path):
    import time

    seen = {}

    def mk(tag, sleep=0):
        def fn(payload):
            if sleep:
                time.sleep(sleep)
            seen[tag] = sorted((payload.get("prior") or {}).keys())
            return StepResult(data=tag)
        return fn

    steps = [
        Step("a", mk("a", 0.05), needs=[]),
        Step("b", mk("b", 0.05), needs=[]),
        Step("c", mk("c", 0.05), needs=[]),
        Step("d", mk("d"), needs=["a", "b", "c"]),   # join：等三个都完成
        Step("e", mk("e"), needs=["d"]),
    ]
    st = Runner(steps, tmp_path, max_workers=3).run()
    assert st.status == STATUS_DONE
    assert seen == {"a": [], "b": [], "c": [], "d": ["a", "b", "c"], "e": ["d"]}
    assert st.steps["d"]["data"] == "d" and st.steps["e"]["data"] == "e"


def test_parallel_and_sequential_keys_interchangeable(tmp_path):
    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data=tag + str(payload["context"].get("v", "")))
        return fn

    steps = [
        Step("a", mk("a"), needs=[]),
        Step("b", mk("b"), needs=[]),
        Step("c", mk("c"), needs=["a", "b"]),
        Step("d", mk("d")),                    # needs=None：依赖全部前序（在并行模式下仍串行）
    ]
    ctx = {"v": 1}
    st = Runner(steps, tmp_path / "p", context=ctx, max_workers=3).run()
    assert st.status == STATUS_DONE
    calls.clear()
    st2 = Runner(steps, tmp_path / "p", context=ctx, max_workers=1).run()
    assert st2.status == STATUS_DONE and calls == [], "并行跑完后顺序续跑应全部跳过（key 一致）"

    st3 = Runner(steps, tmp_path / "s", context=ctx, max_workers=1).run()
    assert st3.status == STATUS_DONE
    calls.clear()
    st4 = Runner(steps, tmp_path / "s", context=ctx, max_workers=3).run()
    assert st4.status == STATUS_DONE and calls == [], "顺序跑完后并行重跑应全部跳过（key 一致）"


def test_parallel_failure_then_resume(tmp_path):
    import time

    fail = {"on": True}
    calls = []

    def mk(tag, sleep=0):
        def fn(payload):
            calls.append(tag)
            if tag == "a" and sleep:
                time.sleep(sleep)
            if tag == "b" and fail["on"]:
                raise RuntimeError("b boom")
            return StepResult(data=tag)
        return fn

    steps = [
        Step("a", mk("a", 0.08), needs=[]),
        Step("b", mk("b"), needs=[]),
        Step("c", mk("c"), needs=["a"]),
        Step("d", mk("d"), needs=["b"]),
    ]
    d = tmp_path / "fail"
    st = Runner(steps, d, max_workers=2).run()
    assert st.status == STATUS_FAILED
    assert "b boom" in st.error
    assert "d" not in st.steps, "依赖失败步骤的 d 不应被执行"

    calls.clear()
    fail["on"] = False
    st2 = Runner(steps, d, max_workers=2).run()
    assert st2.status == STATUS_DONE
    assert "a" not in calls, "已完成的 a 应幂等跳过"
    assert set(calls) == {"b", "c", "d"}, "只重跑失败 b 与未执行 c、d"


def test_parallel_waiting_then_approve(tmp_path):
    calls = {}

    def mk(tag, gate=False):
        def fn(payload):
            calls[tag] = calls.get(tag, 0) + 1
            if gate and not payload.get("approved"):
                return WAITING
            return StepResult(data=[tag, payload.get("note") or ""])
        return fn

    steps = [
        Step("a", mk("a"), needs=[]),
        Step("g", mk("g", True), needs=[]),
        Step("b", mk("b"), needs=[]),
    ]
    d = tmp_path / "wait"
    r = Runner(steps, d, max_workers=2)
    st = r.run()
    assert st.status == STATUS_WAITING and st.waiting_step == "g"

    r2 = Runner(steps, d, max_workers=2)
    assert r2.approve("同意") is True
    st2 = r2.run()
    assert st2.status == STATUS_DONE
    assert st2.steps["g"]["data"] == ["g", "同意"]
    assert calls["g"] == 2 and calls["a"] == 1 and calls["b"] == 1, "非 gate 步骤只执行一次"


def test_parallel_default_needs_remain_sequential(tmp_path):
    import threading
    import time

    order = []
    lock = threading.Lock()

    def mk(tag):
        def fn(payload):
            with lock:
                order.append(("start", tag))
            time.sleep(0.03)
            with lock:
                order.append(("end", tag))
            return StepResult(data=tag)
        return fn

    steps = [Step("a", mk("a"), needs=[]), Step("b", mk("b")), Step("c", mk("c"))]
    st = Runner(steps, tmp_path, max_workers=4).run()
    assert st.status == STATUS_DONE
    assert order == [("start", "a"), ("end", "a"), ("start", "b"), ("end", "b"),
                     ("start", "c"), ("end", "c")], "needs=None 依赖全部前序，仍应串行"


def test_parallel_trace_and_events_thread_safe(tmp_path):
    import json as _json

    calls = {"n": 0}

    def flaky(payload):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("retry me")
        return StepResult(data=1)

    def mk(i):
        def fn(payload):
            return StepResult(data=payload["context"]["n"] + i)
        return fn

    steps = [Step("a", flaky, retries=3, needs=[]),
             Step("b", mk(1), needs=[]),
             Step("c", mk(2), needs=[])]
    tp = tmp_path / "trace.jsonl"
    st = Runner(steps, tmp_path, context={"n": 1}, max_workers=3, trace_path=str(tp)).run()
    assert st.status == STATUS_DONE and st.steps["a"]["attempts"] == 3
    rows = [_json.loads(l) for l in tp.read_text(encoding="utf-8").splitlines() if l.strip()]
    assert any(r.get("event") == "retry" for r in rows)
    ev = RunStore(tmp_path).events()
    assert all("event" in e for e in ev)


def test_parallel_requires_scheme2_and_valid_workers(tmp_path):
    with pytest.raises(ValueError):
        Runner([Step("a", lambda p: StepResult(data=1))], tmp_path / "v", max_workers=0)
    d = tmp_path / "legacy"
    d.mkdir()
    (d / "state.json").write_text(json.dumps(
        {"task_id": "legacy", "status": "pending", "cursor": 0, "steps": {}}), encoding="utf-8")
    r = Runner([Step("a", lambda p: StepResult(data=1))], d, max_workers=2)
    with pytest.raises(ValueError):
        r.run()


def test_parallel_cache_hits_across_workdirs(tmp_path):
    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data=tag, tokens=5)
        return fn

    steps = [
        Step("a", mk("a"), needs=[], cache=True),
        Step("b", mk("b"), needs=[], cache=True),
        Step("c", mk("c"), needs=["a", "b"], cache=True),
    ]
    cache = str(tmp_path / "cache.jsonl")
    st1 = Runner(steps, tmp_path / "w1", cache_dir=cache, max_workers=3).run()
    assert st1.status == STATUS_DONE and sorted(calls) == ["a", "b", "c"]
    calls.clear()
    st2 = Runner(steps, tmp_path / "w2", cache_dir=cache, max_workers=3).run()
    assert st2.status == STATUS_DONE and calls == [], "并发 DAG 下同输入应全部命中缓存"
    assert st2.total_tokens() == 0


def test_parallel_failure_stops_queued_steps(tmp_path):
    """有界在途：一个步骤失败后，未开始排队的步骤不应被执行（最多 max_workers 个在途）。"""
    import threading
    import time

    calls = []
    lock = threading.Lock()
    fail = {"on": True}

    def mk(i):
        def fn(payload):
            with lock:
                calls.append(i)
            if i == 0 and fail["on"]:
                raise RuntimeError("boom")
            time.sleep(0.03)
            return StepResult(data=i)
        return fn

    steps = [Step("s%02d" % i, mk(i), needs=[], retries=0) for i in range(50)]
    d = tmp_path / "bounded"
    st = Runner(steps, d, max_workers=4, fsync=False).run()
    assert st.status == STATUS_FAILED and "boom" in st.error
    assert len(calls) <= 4, "未开始的排队步骤不应执行：实际调用 %s" % sorted(calls)
    first = set(calls)

    calls.clear()
    fail["on"] = False
    st2 = Runner(steps, d, max_workers=4, fsync=False).run()
    assert st2.status == STATUS_DONE and len(st2.steps) == 50
    assert set(calls) == set(range(50)) - (first - {0}), "只补跑失败步骤与未开始步骤"


def test_parallel_waiting_stops_queued_steps(tmp_path):
    import threading
    import time

    calls = []
    lock = threading.Lock()

    def mk(i):
        def fn(payload):
            with lock:
                calls.append(i)
            if i == 0 and not payload.get("approved"):
                return WAITING
            time.sleep(0.02)
            return StepResult(data=i)
        return fn

    steps = [Step("s%02d" % i, mk(i), needs=[]) for i in range(50)]
    d = tmp_path / "waitq"
    r = Runner(steps, d, max_workers=4, fsync=False)
    st = r.run()
    assert st.status == STATUS_WAITING and st.waiting_step == "s00"
    assert len(calls) <= 4, "WAITING 后未开始排队的步骤不应执行"
    first = set(calls)

    calls.clear()
    r2 = Runner(steps, d, max_workers=4, fsync=False)
    r2.approve("ok")
    st2 = r2.run()
    assert st2.status == STATUS_DONE and len(st2.steps) == 50
    assert set(calls) == set(range(50)) - (first - {0})
