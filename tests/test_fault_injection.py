# -*- coding: utf-8 -*-
"""故障注入测试：state.json 损坏/删除、journal 坏行、worker 崩溃风暴、写入失败、kill Go（native daemon）。"""
import errno
import json
import os
import stat
import sys
import threading
import time

import pytest

from taskflow import GoScheduler, RunStore, Runner, Step, StepResult, register_job_kind, unregister_job_kind
from taskflow.state import STATUS_DONE, STATUS_FAILED

CRASH_WORKER_SRC = r'''
import sys
with open(sys.argv[1], "a", encoding="utf-8") as fh:
    fh.write("crash\n")
sys.stderr.write("worker crash storm\n")
sys.exit(4)
'''

DAEMON_WORKER_SRC = r'''
import json, os, sys, time
print(json.dumps({"op": "ready"}), flush=True)
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if req.get("op") == "shutdown":
        break
    spec = req.get("spec") or {}
    ms = int(spec.get("sleep_ms", 0))
    if ms:
        time.sleep(ms / 1000.0)
    print(json.dumps({"op": "result", "id": req.get("id", ""), "ok": True,
                      "data": {"mode": "ok", "pid": os.getpid()}}), flush=True)
'''


def _mk(name, calls, tokens=2, cost=3):
    def fn(payload):
        calls.append(name)
        return StepResult(data={"s": name}, tokens=tokens, cost_si=cost)
    return Step(name, fn)


# --------------------------------------------------------------------------
# 1) state.json 损坏/被删：从 steps.jsonl 重放出已完成步骤，不重复执行
# --------------------------------------------------------------------------
def test_corrupt_or_deleted_state_json_recovers_from_journal(tmp_path):
    wd = tmp_path / "w"
    calls = []
    st = Runner([_mk("a", calls), _mk("b", calls)], wd, fsync=False).run()
    assert st.status == STATUS_DONE and calls == ["a", "b"]

    # state.json 被截断/写坏
    (wd / "state.json").write_text("{ this is not json", encoding="utf-8")
    from taskflow import RunStore
    loaded_bad = RunStore(wd).load()
    assert loaded_bad is not None and loaded_bad.task_id == "task" and loaded_bad.status == STATUS_DONE
    calls.clear()
    st2 = Runner([_mk("a", calls), _mk("b", calls), _mk("c", calls)], wd, fsync=False).run()
    assert st2.status == STATUS_DONE
    assert calls == ["c"], "损坏 state 后应跳过 journal 里已完成的 a/b，只补跑 c"
    assert st2.task_id == "task" and st2.steps["a"]["data"] == {"s": "a"}
    assert st2.total_tokens() == 6 and st2.total_cost_si() == 9
    # state.json 已修复，再跑全部跳过
    calls.clear()
    st3 = Runner([_mk("a", calls), _mk("b", calls), _mk("c", calls)], wd, fsync=False).run()
    assert st3.status == STATUS_DONE and calls == []

    # state.json 被整个删除
    (wd / "state.json").unlink()
    calls.clear()
    st4 = Runner([_mk("a", calls), _mk("b", calls), _mk("c", calls), _mk("d", calls)],
                 wd, fsync=False).run()
    assert st4.status == STATUS_DONE and calls == ["d"]


# --------------------------------------------------------------------------
# 2) journal 坏行/半行/非法 UTF-8：只跳过坏行，已完成步骤不重跑
# --------------------------------------------------------------------------
def test_journal_bad_lines_only_skip_bad_rows(tmp_path):
    wd = tmp_path / "w"
    calls = []
    st = Runner([_mk("a", calls), _mk("b", calls)], wd, fsync=False).run()
    assert st.status == STATUS_DONE
    jpath = wd / "steps.jsonl"
    with jpath.open("ab") as fh:
        fh.write(b'{"name": "half", "state": {"ok": tru')          # 写入一半
        fh.write(b"\xff\xfe not utf8\n")                            # 非法 UTF-8
        fh.write(b'{"name": "badjson", "state": }\n')              # 坏 JSON
        fh.write(b'{"name": 123, "state": {}}\n')                  # 结构不对
    calls.clear()
    st2 = Runner([_mk("a", calls), _mk("b", calls), _mk("c", calls)],
                 wd, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == ["c"]
    # DONE 自动 compact 清掉坏行；journal 只剩有效步骤
    rows = []
    for line in jpath.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line)["name"])
    assert rows == ["a", "b", "c"], rows


# --------------------------------------------------------------------------
# 3) worker 崩溃风暴：每次 attempt 起 worker 都崩 → 重试 → fallback；之后仍可正常用
# --------------------------------------------------------------------------
def test_worker_crash_storm_retries_then_fallback(tmp_path):
    marker = tmp_path / "crash_marker.txt"
    crash_py = tmp_path / "crash_worker.py"
    crash_py.write_text(CRASH_WORKER_SRC, encoding="utf-8")
    good_py = tmp_path / "good_worker.py"
    good_py.write_text(DAEMON_WORKER_SRC, encoding="utf-8")
    registered = []
    try:
        register_job_kind("crash_d", lambda job: {}, worker=[sys.executable, str(crash_py), str(marker)],
                          worker_args=(), mode="daemon", startup_timeout_ms=3000)
        registered.append("crash_d")
        register_job_kind("good_d", lambda job: {"sleep_ms": 0}, worker=[sys.executable, str(good_py)],
                          worker_args=("--daemon",), mode="daemon", startup_timeout_ms=3000)
        registered.append("good_d")
        trace = tmp_path / "trace.jsonl"
        calls = []

        def fb(payload):
            calls.append("fb")
            return {"fb": True}

        steps = [Step("x", None, needs=[], retries=2, retry_delay=0.01, fallback=fb,
                      job={"kind": "crash_d"})]
        r = Runner(steps, tmp_path / "w_crash", fsync=False, trace_path=str(trace))
        st = r.run()
        assert st.status == STATUS_DONE
        assert r.result_of("x") == {"fb": True}
        assert st.steps["x"]["source"] == "fallback" and st.steps["x"]["attempts"] == 3
        assert calls == ["fb"]
        assert marker.read_text(encoding="utf-8").count("crash") == 3, "每次 attempt 都应重起 worker"
        ttext = trace.read_text(encoding="utf-8")
        assert "native worker 启动失败" in ttext
        assert ttext.count('"event": "retry"') == 2
        # 崩溃风暴后，同一进程内其它 kind 正常
        st2 = Runner([Step("ok", None, needs=[], job={"kind": "good_d"})],
                     tmp_path / "w_good", fsync=False).run()
        assert st2.status == STATUS_DONE and st2.steps["ok"]["source"] == "native:good_d"
    finally:
        for name in registered:
            unregister_job_kind(name)


# --------------------------------------------------------------------------
# 4) 写失败（journal 只读）：fail-fast 抛 OSError；恢复权限后续跑不重跑已完成步骤
# --------------------------------------------------------------------------
def test_write_failure_fail_fast_then_recover(tmp_path, monkeypatch):
    wd = tmp_path / "w"
    calls = []
    st = Runner([_mk("a", calls)], wd, fsync=False).run()
    assert st.status == STATUS_DONE and calls == ["a"]
    jpath = wd / "steps.jsonl"
    os.chmod(jpath, stat.S_IREAD if os.name == "nt" else 0o444)
    try:
        with pytest.raises(OSError):
            Runner([_mk("a", calls), _mk("b", calls)], wd, fsync=False).run()
    finally:
        os.chmod(jpath, (stat.S_IREAD | stat.S_IWRITE) if os.name == "nt" else 0o644)
    calls.clear()
    st2 = Runner([_mk("a", calls), _mk("b", calls)], wd, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == ["b"], "权限恢复后应跳过 a、只补跑 b"
    assert st2.steps["a"]["data"] == {"s": "a"} and st2.steps["b"]["data"] == {"s": "b"}

    # 模拟磁盘满（ENOSPC）：state.json 原子写失败 → OSError fail-fast；
    # 旧 state.json 保持完整、锁已释放；恢复正常后重跑只补未完成步骤
    import taskflow.state as state_mod

    real_write = state_mod._atomic_write_text
    calls2 = []
    wd2 = tmp_path / "w_enospc"
    st0 = Runner([_mk("a", calls2)], wd2, fsync=False).run()
    assert st0.status == STATUS_DONE and calls2 == ["a"]
    old_state_text = (wd2 / "state.json").read_text(encoding="utf-8")

    def boom(path, text, fsync=True):
        if str(path).endswith("state.json"):
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write(path, text, fsync=fsync)

    monkeypatch.setattr(state_mod, "_atomic_write_text", boom)
    with pytest.raises(OSError) as excinfo:
        Runner([_mk("a", calls2), _mk("b", calls2)], wd2, fsync=False).run()
    assert excinfo.value.errno == errno.ENOSPC
    assert (wd2 / "state.json").read_text(encoding="utf-8") == old_state_text, "state.json 原子写失败不得损坏旧文件"
    monkeypatch.setattr(state_mod, "_atomic_write_text", real_write)
    st3 = Runner([_mk("a", calls2), _mk("b", calls2)], wd2, fsync=False).run()
    assert st3.status == STATUS_DONE and calls2 == ["a", "b"], "恢复后应跳过已完成的 a，只补跑 b"

    # state.json 写成功但 state.json.bak 原子写失败（ENOSPC）：同样 fail-fast；恢复后不重复已完成步骤
    real_write2 = state_mod._atomic_write_text
    calls3 = []
    wd3 = tmp_path / "w_bak_enospc"
    st_b0 = Runner([_mk("a", calls3)], wd3, fsync=False).run()
    assert st_b0.status == STATUS_DONE and calls3 == ["a"]

    def boom_bak(path, text, fsync=True):
        if str(path).endswith("state.json.bak"):
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write2(path, text, fsync=fsync)

    monkeypatch.setattr(state_mod, "_atomic_write_text", boom_bak)
    with pytest.raises(OSError) as excinfo_bak:
        Runner([_mk("a", calls3), _mk("b", calls3)], wd3, fsync=False).run()
    assert excinfo_bak.value.errno == errno.ENOSPC
    monkeypatch.setattr(state_mod, "_atomic_write_text", real_write2)
    st_b2 = Runner([_mk("a", calls3), _mk("b", calls3)], wd3, fsync=False).run()
    assert st_b2.status == STATUS_DONE and calls3 == ["a", "b"], "备份写失败恢复后应跳过已完成步骤"


# --------------------------------------------------------------------------
# 5) Go 调度器在 native daemon 作业中途被杀：自动回退 PyScheduler 续跑完成；新调度器重跑幂等
# --------------------------------------------------------------------------
def test_kill_go_during_native_daemon_and_resume(built, tmp_path):
    worker_py = tmp_path / "slow_worker.py"
    worker_py.write_text(DAEMON_WORKER_SRC, encoding="utf-8")
    register_job_kind("slow_d", lambda job: {"sleep_ms": 800},
                      worker=[sys.executable, str(worker_py)], worker_args=("--daemon",),
                      mode="daemon", startup_timeout_ms=3000)
    try:
        steps = [Step("n0", None, needs=[], job={"kind": "slow_d"}),
                 Step("n1", None, needs=[], job={"kind": "slow_d"})]
        wd = tmp_path / "w_kill"
        sched = GoScheduler(built["go"], workers=2)
        out = {}

        def run_first():
            out["st"] = Runner(steps, wd, scheduler=sched, max_workers=2, fsync=False).run()

        t = threading.Thread(target=run_first)
        t.start()
        time.sleep(0.35)
        sched._proc.kill()          # 模拟 Go 进程被外部杀掉
        sched._proc.wait(timeout=5)
        t.join(timeout=15)
        st = out["st"]
        sched.close()
        assert st.status == STATUS_DONE, st.error
        assert len(st.steps) == 2 and all(st.steps[k]["source"] == "native:slow_d" for k in ("n0", "n1"))
        evs_fb = [e for e in RunStore(wd).events() if e.get("event") == "scheduler_fallback"]
        assert evs_fb and evs_fb[-1].get("from_backend") == "go" and evs_fb[-1].get("to_backend") == "python"
        assert str(evs_fb[-1].get("error") or "")
        # 新 Go 调度器 + 同 workdir 重跑：已完成步骤幂等跳过
        with GoScheduler(built["go"], workers=2) as sched2:
            r2 = Runner(steps, wd, scheduler=sched2, max_workers=2, fsync=False)
            st2 = r2.run()
            assert st2.status == STATUS_DONE and len(st2.steps) == 2
            assert st2.steps["n0"]["source"] == "native:slow_d"
    finally:
        unregister_job_kind("slow_d")
