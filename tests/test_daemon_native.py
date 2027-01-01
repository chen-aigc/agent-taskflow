# -*- coding: utf-8 -*-
"""常驻 native worker（daemon 热池）+ worker 身份进 key + 进程树回收 测试。

worker 契约（JSON Lines）：启动打印 {"op":"ready"}；请求 {"op":"run","id","spec"}；
响应 {"op":"result","id","ok":true,"data":...} / {"ok":false,"error":...}；{"op":"shutdown"} 退出。
同一个 worker 顺序复用多个 job（这里用返回的 pid 证明复用/重起）；Go 池与 Python 保底都要满足。
"""
import json
import os
import shutil
import sys
import time
from pathlib import Path

import pytest

from taskflow import (
    GoScheduler, PyScheduler, Runner, Step, register_job_kind, unregister_job_kind,
)
from taskflow.jobs import job_to_wire
from taskflow.state import STATUS_DONE, STATUS_FAILED

DAEMON_SRC = r'''
import json, os, sys, time
V1 = "--v1" in sys.argv
BADPROTO = "--badproto" in sys.argv
def main():
    if BADPROTO:
        print(json.dumps({"op": "ready", "protocol": 9}), flush=True)
    elif V1:
        print(json.dumps({"op": "ready"}), flush=True)
    else:
        print(json.dumps({"op": "ready", "protocol": 2}), flush=True)
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            print(json.dumps({"op": "result", "id": "", "ok": False, "error": "bad json"}), flush=True)
            continue
        op = req.get("op"); rid = req.get("id", "")
        if op == "shutdown":
            return
        if op != "run":
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": "bad op"}), flush=True)
            continue
        spec = req.get("spec") or {}
        mode = spec.get("mode")
        if spec.get("sleep_ms") and mode != "heartbeat":
            time.sleep(spec["sleep_ms"] / 1000.0)
        if mode == "fail":
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": "daemon boom"}), flush=True)
            continue
        if mode == "badjson":
            print("not-json", flush=True)
            return
        if mode == "crash":
            sys.stderr.write("daemon crashed\n"); sys.stderr.flush(); sys.exit(4)
        if mode == "flood":
            sys.stdout.write("x" * (2 * 1024 * 1024) + "\n"); sys.stdout.flush(); continue
        if mode == "mark":
            with open(spec["path"], "a", encoding="utf-8") as fh:
                fh.write("run\n")
        if mode == "progress":
            for i in range(2):
                print(json.dumps({"op": "progress", "id": rid, "data": {"i": i}}), flush=True)
        if mode == "v2":
            print(json.dumps({"op": "progress", "id": rid, "data": {"p": 1}}), flush=True)
            print(json.dumps({"op": "heartbeat", "id": rid, "data": {"hb": 1}}), flush=True)
            print(json.dumps({"op": "partial", "id": rid, "data": {"part": [1, 2]}}), flush=True)
            print(json.dumps({"op": "heartbeat", "id": rid}), flush=True)
        if mode == "heartbeat":
            total = (spec.get("sleep_ms") or 0) / 1000.0
            start = time.monotonic()
            while time.monotonic() - start < total:
                time.sleep(0.08)
                print(json.dumps({"op": "heartbeat", "id": rid,
                                  "data": {"t": round(time.monotonic() - start, 2)}}), flush=True)
        data = {"pid": os.getpid(), "mode": mode, "n": spec.get("n"),
                "protocol_seen": req.get("protocol"),
                "env": {"TF_TEST_ENV": os.environ.get("TF_TEST_ENV"),
                        "CUDA_VISIBLE_DEVICES": os.environ.get("CUDA_VISIBLE_DEVICES")}}
        print(json.dumps({"op": "result", "id": rid, "ok": True, "data": data}), flush=True)
main()
'''

MARK_ONESHOT_SRC = r'''
import json, os, sys
with open(sys.argv[1], "a", encoding="utf-8") as fh:
    fh.write("run\n")
print(json.dumps({"ok": True, "pid": os.getpid()}))
'''

SILENT_SRC = r'''
import time
time.sleep(10)
'''

BADREADY_SRC = r'''
import time
print("hello - not json", flush=True)
time.sleep(10)
'''

TREE_SRC = r'''
import json, subprocess, sys, time
hb = sys.argv[1]
code = "import sys, time\nwhile True:\n    open(sys.argv[1], 'a').write('x')\n    time.sleep(0.1)\n"
child = subprocess.Popen([sys.executable, "-c", code, hb])
time.sleep(30)
print(json.dumps({"ok": True}))
'''


@pytest.fixture()
def kinds():
    registered = []

    def reg(name, normalize, argv=None, max_output=1 << 20, **kwargs):
        register_job_kind(name, normalize, argv, max_output=max_output, **kwargs)
        registered.append(name)
        return name

    yield reg
    for name in registered:
        unregister_job_kind(name)


@pytest.fixture()
def worker(tmp_path):
    p = tmp_path / "daemon_worker.py"
    p.write_text(DAEMON_SRC, encoding="utf-8")
    return str(p)


def _norm_daemon(job):
    mode = job.get("mode", "calc")
    if not isinstance(mode, str) or not mode:
        raise ValueError("job.mode 必须是非空字符串")
    spec = {"mode": mode}
    if "n" in job:
        n = job["n"]
        if isinstance(n, bool) or not isinstance(n, int) or not (0 <= n <= 10 ** 9):
            raise ValueError("job.n 必须是 [0, 1e9] 的整数：%r" % (n,))
        spec["n"] = n
    if "sleep_ms" in job:
        v = job["sleep_ms"]
        if isinstance(v, bool) or not isinstance(v, int) or not (0 <= v <= 60000):
            raise ValueError("job.sleep_ms 必须是 [0, 60000] 的整数：%r" % (v,))
        spec["sleep_ms"] = v
    if "path" in job:
        if not isinstance(job["path"], str) or not job["path"]:
            raise ValueError("job.path 必须是非空字符串")
        spec["path"] = job["path"]
    return spec


def _register_daemon(kinds, worker, name, **kwargs):
    if isinstance(worker, str):
        worker = [sys.executable, worker]
    kwargs.setdefault("worker_args", ("--daemon",))
    kwargs.setdefault("startup_timeout_ms", 5000)
    return kinds(name, _norm_daemon, worker=worker, mode="daemon", **kwargs)


def _one(sched, job_id, job, timeout_ms=None):
    if timeout_ms is None:
        sched.submit_job(job_id, job)
    else:
        sched.submit_job(job_id, job, timeout_ms=timeout_ms)
    ev = sched.get_event(timeout=20.0)
    assert ev is not None and ev.get("op") == "result" and ev.get("id") == job_id, ev
    return ev


def _data(ev):
    assert ev["ok"] is True, ev
    return json.loads(ev["output"])


# --------------------------------------------------------------------------
# 1) 热池复用（同 PID）+ 并行（多 worker）+ env 注入（含 CUDA_VISIBLE_DEVICES）+ source
# --------------------------------------------------------------------------
def test_daemon_worker_reuse_parallel_and_env(kinds, worker, built, tmp_path):
    _register_daemon(kinds, worker, "py_daemon",
                     env={"TF_TEST_ENV": "gpu-0", "CUDA_VISIBLE_DEVICES": "0"})
    _register_daemon(kinds, worker, "py_daemon_v1", worker_args=("--daemon", "--v1"))
    _register_daemon(kinds, worker, "py_daemon_bad", worker_args=("--daemon", "--badproto"))
    engines = [("python", lambda: PyScheduler(workers=4))]
    engines.append(("go", lambda: GoScheduler(built["go"], workers=4)))
    for eng, make in engines:
        with make() as sched:
            e1 = _one(sched, "a", {"kind": "py_daemon", "mode": "calc", "n": 1})
            e2 = _one(sched, "b", {"kind": "py_daemon", "mode": "calc", "n": 2})
            d1, d2 = _data(e1), _data(e2)
            assert d1["pid"] == d2["pid"], "%s 引擎应复用同一 worker：%r vs %r" % (eng, d1, d2)
            assert d1["n"] == 1 and d2["n"] == 2
            assert d1["env"] == {"TF_TEST_ENV": "gpu-0", "CUDA_VISIBLE_DEVICES": "0"}, (eng, d1)
            # 并行：4 个 job 各自占一个 worker（第一个复用已热 worker，其余新起）
            steps = [Step("s%d" % i, None, needs=[],
                          job={"kind": "py_daemon", "mode": "calc", "sleep_ms": 350, "n": i})
                     for i in range(4)]
            t0 = time.perf_counter()
            st = Runner(steps, tmp_path / ("w_par_" + eng), scheduler=sched,
                        max_workers=4, fsync=False).run()
            dt = time.perf_counter() - t0
            assert st.status == STATUS_DONE, (eng, st.status, st.error)
            assert dt < 1.15, "%s 4 并发 daemon 应约 0.35s，实际 %.3fs" % (eng, dt)
            pids = {st.steps["s%d" % i]["data"]["pid"] for i in range(4)}
            assert len(pids) == 4, "%s 并发应使用 4 个 worker：%r" % (eng, pids)
            assert all(st.steps["s%d" % i]["source"] == "native:py_daemon" for i in range(4))
            # 流式 progress：daemon worker 在结果前打印 progress 行，调度器转发、Runner 写 step_progress 事件/trace
            sched.submit_job("prog1", {"kind": "py_daemon", "mode": "progress", "n": 1})
            pevs = []
            while True:
                ev = sched.get_event(timeout=20.0)
                assert ev is not None
                pevs.append(ev)
                if ev.get("op") == "result":
                    break
            assert pevs[-1].get("op") == "result" and pevs[-1].get("id") == "prog1" and pevs[-1].get("ok") is True
            prog_data = [e.get("data") for e in pevs if e.get("op") == "progress"]
            assert prog_data == [{"i": 0}, {"i": 1}], (eng, pevs)
            rp = Runner([Step("jp", None, needs=[], job={"kind": "py_daemon", "mode": "progress", "n": 3})],
                        tmp_path / ("w_prog_" + eng), scheduler=sched, max_workers=1, fsync=False)
            stp = rp.run()
            assert stp.status == STATUS_DONE, (eng, stp.error)
            prows = [row for row in rp.trace.rows if row.get("event") == "step_progress"]
            assert [row.get("data") for row in prows] == [{"i": 0}, {"i": 1}], (eng, rp.trace.rows)
            assert all(row.get("step") == "jp" for row in prows)
            # 协议 v2：ready 声明 protocol=2，run 收到 protocol=2；progress/heartbeat/partial 事件转发
            sched.submit_job("v2a", {"kind": "py_daemon", "mode": "v2", "n": 1})
            v2evs = []
            while True:
                ev = sched.get_event(timeout=20.0)
                assert ev is not None
                v2evs.append(ev)
                if ev.get("op") == "result":
                    break
            assert v2evs[-1].get("ok") is True and v2evs[-1].get("id") == "v2a"
            assert _data(v2evs[-1])["protocol_seen"] == 2
            v2_mid = [(e.get("op"), e.get("data")) for e in v2evs
                      if e.get("op") in ("progress", "heartbeat", "partial")]
            assert v2_mid == [("progress", {"p": 1}), ("heartbeat", {"hb": 1}),
                              ("partial", {"part": [1, 2]}), ("heartbeat", None)], (eng, v2evs)
            rv2 = Runner([Step("jv2", None, needs=[], job={"kind": "py_daemon", "mode": "v2", "n": 4})],
                         tmp_path / ("w_v2_" + eng), scheduler=sched, max_workers=1, fsync=False)
            stv2 = rv2.run()
            assert stv2.status == STATUS_DONE, (eng, stv2.error)
            rows2 = [(row.get("event"), row.get("data")) for row in rv2.trace.rows
                     if row.get("event") in ("step_progress", "step_heartbeat", "step_partial")]
            assert rows2 == [("step_progress", {"p": 1}), ("step_heartbeat", {"hb": 1}),
                             ("step_partial", {"part": [1, 2]}), ("step_heartbeat", None)], (eng, rv2.trace.rows)
            assert all(row.get("step") == "jv2" for row in rv2.trace.rows
                       if row.get("event") in ("step_progress", "step_heartbeat", "step_partial"))
            # 心跳续期：600ms job 在 300ms 超时窗口内持续心跳 → 成功（无心跳会超时）
            sched.submit_job("hb1", {"kind": "py_daemon", "mode": "heartbeat", "sleep_ms": 600, "n": 1},
                             timeout_ms=300)
            hbevs = []
            while True:
                ev = sched.get_event(timeout=20.0)
                assert ev is not None
                hbevs.append(ev)
                if ev.get("op") == "result":
                    break
            assert hbevs[-1].get("ok") is True and hbevs[-1].get("id") == "hb1", (eng, hbevs[-1])
            assert any(e.get("op") == "heartbeat" for e in hbevs), (eng, hbevs)
            # 旧 worker（ready 无 protocol）：兼容，run 不带 protocol 字段
            old = _one(sched, "old1", {"kind": "py_daemon_v1", "mode": "calc", "n": 2})
            od = _data(old)
            assert od["protocol_seen"] is None and od["n"] == 2, (eng, od)
            # 不支持的协议版本：job 失败并给出协议版本错误
            badp = _one(sched, "badp", {"kind": "py_daemon_bad", "mode": "calc", "n": 1})
            assert badp["ok"] is False and "协议版本" in badp["error"], (eng, badp)
            # 动态扩缩容 resize：增到 4 实际并行；缩到 1 实际串行；非法参数 ValueError
            def _collect(ids):
                got = {}
                while len(got) < len(ids):
                    ev = sched.get_event(timeout=15.0)
                    assert ev is not None, (eng, ids, got)
                    if ev.get("op") == "result" and ev.get("id") in ids:
                        got[ev["id"]] = ev
                return got

            for badn in (0, -1, True, 1.5, "2", 1025):
                with pytest.raises(ValueError):
                    sched.resize(badn)
            sched.resize(4)
            assert sched.ping()["workers"] == 4, eng
            t0 = time.perf_counter()
            ids_up = ["up_%d" % i for i in range(4)]
            for jid in ids_up:
                sched.submit_job(jid, {"kind": "sleep", "ms": 250})
            up_res = _collect(ids_up)
            dt_up = time.perf_counter() - t0
            assert all(up_res[jid].get("ok") for jid in ids_up), (eng, up_res)
            assert dt_up < 0.9, "%s resize(4) 应并行约 0.25s，实际 %.3fs" % (eng, dt_up)
            sched.resize(1)
            assert sched.ping()["workers"] == 1, eng
            time.sleep(0.3)   # 等空闲 worker 消费 retire 令牌
            t0 = time.perf_counter()
            ids_dn = ["dn_%d" % i for i in range(4)]
            for jid in ids_dn:
                sched.submit_job(jid, {"kind": "sleep", "ms": 200})
            dn_res = _collect(ids_dn)
            dt_dn = time.perf_counter() - t0
            assert all(dn_res[jid].get("ok") for jid in ids_dn), (eng, dn_res)
            assert dt_dn >= 0.65, "%s resize(1) 应串行约 0.8s，实际 %.3fs" % (eng, dt_dn)
    # 空闲回收：daemon_idle_ms 超时后空闲 worker 被关闭，下一次 job 新起 PID
    for eng, make in (("python", lambda: PyScheduler(workers=1, daemon_idle_ms=120)),
                      ("go", lambda: GoScheduler(built["go"], workers=1, daemon_idle_ms=120))):
        with make() as sched:
            e1 = _one(sched, "idle1", {"kind": "py_daemon", "mode": "calc", "n": 1})
            pid1 = _data(e1)["pid"]
            time.sleep(0.6)
            e2 = _one(sched, "idle2", {"kind": "py_daemon", "mode": "calc", "n": 2})
            pid2 = _data(e2)["pid"]
            assert pid2 != pid1, "%s 引擎空闲超时后应回收并重起 worker（pid=%r）" % (eng, pid1)
    for bad in (-1, True, 1.5, "100"):
        with pytest.raises(ValueError):
            PyScheduler(workers=1, daemon_idle_ms=bad)
        with pytest.raises(ValueError):
            GoScheduler(built["go"], workers=1, daemon_idle_ms=bad)
    # Runner（不传 scheduler）走 Python 保底同样可用
    r = Runner([Step("s", None, needs=[], job={"kind": "py_daemon", "mode": "calc", "n": 9})],
               tmp_path / "w_auto", fsync=False)
    st = r.run()
    assert st.status == STATUS_DONE and st.steps["s"]["source"] == "native:py_daemon"
    assert r.result_of("s")["n"] == 9


# --------------------------------------------------------------------------
# 2) 超时 → 杀 worker 树 → 下一次重新拉起（PID 变）；Runner 层超时失败文案
# --------------------------------------------------------------------------
def test_daemon_timeout_kills_and_respawns(kinds, worker, tmp_path):
    _register_daemon(kinds, worker, "py_daemon")
    with PyScheduler(workers=2) as sched:
        d1 = _data(_one(sched, "a", {"kind": "py_daemon", "mode": "calc", "n": 1}))
        ev = _one(sched, "t", {"kind": "py_daemon", "mode": "calc", "sleep_ms": 5000}, timeout_ms=150)
        assert ev["ok"] is False and ev["error"] == "native 超时（150ms）"
        d2 = _data(_one(sched, "b", {"kind": "py_daemon", "mode": "calc", "n": 2}))
        assert d2["pid"] != d1["pid"], "超时后必须丢弃被杀的 worker 并重新拉起"
    steps = [Step("s", None, needs=[], timeout=0.15, retries=0,
                  job={"kind": "py_daemon", "mode": "calc", "sleep_ms": 5000})]
    st = Runner(steps, tmp_path / "w_to", fsync=False).run()
    assert st.status == STATUS_FAILED and "native 超时（150ms）" in (st.error or "")


# --------------------------------------------------------------------------
# 3) Python 引擎失败模式：ok=false 后复用；坏 JSON / 崩溃 / 输出洪泛丢弃并重起
# --------------------------------------------------------------------------
def test_daemon_python_engine_errors(kinds, worker):
    _register_daemon(kinds, worker, "py_daemon")
    with PyScheduler(workers=1) as sched:
        d1 = _data(_one(sched, "a", {"kind": "py_daemon", "mode": "calc", "n": 1}))
        ev = _one(sched, "f", {"kind": "py_daemon", "mode": "fail"})
        assert ev["ok"] is False and ev["error"] == "daemon boom"
        d2 = _data(_one(sched, "b", {"kind": "py_daemon", "mode": "calc", "n": 2}))
        assert d2["pid"] == d1["pid"], "ok=false 响应后 worker 仍应健康复用"
        ev = _one(sched, "bad", {"kind": "py_daemon", "mode": "badjson"})
        assert ev["ok"] is False and ev["error"] == "native worker 响应不是合法 JSON"
        d3 = _data(_one(sched, "c", {"kind": "py_daemon", "mode": "calc", "n": 3}))
        assert d3["pid"] != d1["pid"], "坏响应后应丢弃并重起 worker"
        ev = _one(sched, "crash", {"kind": "py_daemon", "mode": "crash"})
        assert ev["ok"] is False and "native worker 退出" in ev["error"] and "daemon crashed" in ev["error"]
        d4 = _data(_one(sched, "d", {"kind": "py_daemon", "mode": "calc", "n": 4}))
        assert d4["pid"] != d3["pid"], "崩溃后应重起 worker"
        ev = _one(sched, "flood", {"kind": "py_daemon", "mode": "flood"})
        assert ev["ok"] is False and ev["error"] == "native 输出超过限制（stdout 1048576 / stderr 65536 字节）"
        d5 = _data(_one(sched, "e", {"kind": "py_daemon", "mode": "calc", "n": 5}))
        assert d5["pid"] != d4["pid"], "洪泛后应丢弃并重起 worker"


# --------------------------------------------------------------------------
# 4) Go 引擎失败模式（与 Python 引擎文案/语义一致）
# --------------------------------------------------------------------------
def test_daemon_go_engine_errors(kinds, worker, built):
    _register_daemon(kinds, worker, "py_daemon")
    with GoScheduler(built["go"], workers=1) as sched:
        d1 = _data(_one(sched, "a", {"kind": "py_daemon", "mode": "calc", "n": 1}))
        ev = _one(sched, "f", {"kind": "py_daemon", "mode": "fail"})
        assert ev["ok"] is False and ev["error"] == "daemon boom"
        d2 = _data(_one(sched, "b", {"kind": "py_daemon", "mode": "calc", "n": 2}))
        assert d2["pid"] == d1["pid"], "ok=false 后 worker 应复用"
        ev = _one(sched, "bad", {"kind": "py_daemon", "mode": "badjson"})
        assert ev["ok"] is False and ev["error"] == "native worker 响应不是合法 JSON"
        d3 = _data(_one(sched, "c", {"kind": "py_daemon", "mode": "calc", "n": 3}))
        assert d3["pid"] != d1["pid"], "坏响应后应重起 worker"
        ev = _one(sched, "crash", {"kind": "py_daemon", "mode": "crash"})
        assert ev["ok"] is False and "native worker 退出" in ev["error"] and "daemon crashed" in ev["error"]
        d4 = _data(_one(sched, "d", {"kind": "py_daemon", "mode": "calc", "n": 4}))
        assert d4["pid"] != d3["pid"], "崩溃后应重起 worker"
        ev = _one(sched, "flood", {"kind": "py_daemon", "mode": "flood"})
        assert ev["ok"] is False and ev["error"] == "native 输出超过限制（stdout 1048576 / stderr 65536 字节）"
        d5 = _data(_one(sched, "e", {"kind": "py_daemon", "mode": "calc", "n": 5}))
        assert d5["pid"] != d4["pid"], "洪泛后应丢弃并重起 worker"


# --------------------------------------------------------------------------
# 5) 注册校验 + 启动失败（ready 超时 / ready 非 JSON）
# --------------------------------------------------------------------------
def test_daemon_registration_and_startup_failures(kinds, worker, tmp_path):
    missing = str(tmp_path / "missing_daemon.exe")
    with pytest.raises(FileNotFoundError):
        register_job_kind("bad_d", _norm_daemon, worker=missing, mode="daemon")
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, lambda s: [sys.executable], worker=worker, mode="daemon")
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, worker=worker, mode="daemon", worker_args=("x", 1))
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, worker=worker, mode="daemon", startup_timeout_ms=10)
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, worker=worker, mode="daemon", env={"A": 1})
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, worker=worker, mode="daemon", version="")
    with pytest.raises(ValueError):
        register_job_kind("bad_d", _norm_daemon, worker=worker, mode="bogus")

    silent = tmp_path / "silent.py"
    silent.write_text(SILENT_SRC, encoding="utf-8")
    _register_daemon(kinds, str(silent), "silent_d", startup_timeout_ms=200)
    st = Runner([Step("s", None, needs=[], retries=0, job={"kind": "silent_d", "mode": "calc"})],
                tmp_path / "w_silent", fsync=False).run()
    assert st.status == STATUS_FAILED and "native worker 启动超时" in (st.error or "")

    badready = tmp_path / "badready.py"
    badready.write_text(BADREADY_SRC, encoding="utf-8")
    _register_daemon(kinds, str(badready), "badready_d", startup_timeout_ms=3000)
    st = Runner([Step("s", None, needs=[], retries=0, job={"kind": "badready_d", "mode": "calc"})],
                tmp_path / "w_badready", fsync=False).run()
    assert st.status == STATUS_FAILED and "ready 行不是合法 JSON" in (st.error or "")


# --------------------------------------------------------------------------
# 6) worker 身份进入 key：显式 version / 二进制指纹（oneshot 与 daemon）
# --------------------------------------------------------------------------
def test_worker_identity_in_key_and_idempotency(kinds, tmp_path, worker):
    # --- oneshot + 显式 version ---
    mark = tmp_path / "oneshot_worker.py"
    mark.write_text(MARK_ONESHOT_SRC, encoding="utf-8")
    marker = tmp_path / "m1.txt"

    def norm_mark(job):
        if not isinstance(job.get("path"), str) or not job["path"]:
            raise ValueError("job.path 必须是非空字符串")
        return {"path": job["path"]}

    def argv_mark(spec):
        return [sys.executable, str(mark), spec["path"]]

    kinds("marked", norm_mark, argv_mark, version="v1")
    wd = tmp_path / "w_v"
    steps = [Step("m", None, needs=[], job={"kind": "marked", "path": str(marker)})]
    r1 = Runner(steps, wd, fsync=False)
    assert r1.run().status == STATUS_DONE
    assert marker.read_text(encoding="utf-8").count("run") == 1
    assert r1.result_of("m")["ok"] is True
    k1 = r1.state.steps["m"]["key"]
    unregister_job_kind("marked")
    kinds("marked", norm_mark, argv_mark, version="v2")
    r2 = Runner(steps, wd, fsync=False)
    assert r2.run().status == STATUS_DONE
    assert r2.state.steps["m"]["key"] != k1, "version 变化应让 key 变化"
    assert marker.read_text(encoding="utf-8").count("run") == 2, "version 变化后应重新执行"
    unregister_job_kind("marked")

    # --- oneshot + 二进制指纹（同一 kind 名，worker 文件内容变化） ---
    copy = tmp_path / "worker_copy.py"
    shutil.copyfile(mark, copy)
    marker2 = tmp_path / "m2.txt"
    kinds("marked_bin", norm_mark, lambda spec: [sys.executable, str(copy), spec["path"]],
          worker=str(copy))
    wd2 = tmp_path / "w_bin"
    steps2 = [Step("m", None, needs=[], job={"kind": "marked_bin", "path": str(marker2)})]
    assert Runner(steps2, wd2, fsync=False).run().status == STATUS_DONE
    assert marker2.read_text(encoding="utf-8").count("run") == 1
    # 重新注册前先记录旧 key：直接用 Runner 跑一遍拿 key（幂等跳过）
    r_old = Runner(steps2, wd2, fsync=False)
    r_old.run()
    k_before = r_old.state.steps["m"]["key"]
    with open(copy, "a", encoding="utf-8") as fh:
        fh.write("\n# changed\n")
    unregister_job_kind("marked_bin")
    kinds("marked_bin", norm_mark, lambda spec: [sys.executable, str(copy), spec["path"]],
          worker=str(copy))
    r_new = Runner(steps2, wd2, fsync=False)
    assert r_new.run().status == STATUS_DONE
    assert r_new.state.steps["m"]["key"] != k_before, "worker 指纹变化应让 key 变化"
    assert marker2.read_text(encoding="utf-8").count("run") == 2, "worker 二进制变化后应重新执行"
    unregister_job_kind("marked_bin")

    # --- daemon：worker 二进制自动指纹（不传 version） ---
    dcopy = tmp_path / "daemon_copy.py"
    shutil.copyfile(worker, dcopy)
    marker3 = tmp_path / "m3.txt"

    def norm_m(kind_job):
        return _norm_daemon(kind_job)

    _register_daemon(kinds, str(dcopy), "daemon_mark")
    steps3 = [Step("m", None, needs=[], job={"kind": "daemon_mark", "mode": "mark",
                                             "path": str(marker3)})]
    wd3 = tmp_path / "w_dm"
    assert Runner(steps3, wd3, fsync=False).run().status == STATUS_DONE
    assert marker3.read_text(encoding="utf-8").count("run") == 1
    r_same = Runner(steps3, wd3, fsync=False)
    assert r_same.run().status == STATUS_DONE
    assert marker3.read_text(encoding="utf-8").count("run") == 1, "身份未变时应幂等跳过"
    k_daemon = r_same.state.steps["m"]["key"]
    with open(dcopy, "a", encoding="utf-8") as fh:
        fh.write("\n# changed\n")
    unregister_job_kind("daemon_mark")
    _register_daemon(kinds, str(dcopy), "daemon_mark")
    r_changed = Runner(steps3, wd3, fsync=False)
    assert r_changed.run().status == STATUS_DONE
    assert r_changed.state.steps["m"]["key"] != k_daemon, "daemon worker 指纹变化应让 key 变化"
    assert marker3.read_text(encoding="utf-8").count("run") == 2, "daemon worker 变化后应重新执行"


# --------------------------------------------------------------------------
# 7) 超时杀整棵进程树：worker 派生的子进程也必须停（Go 与 Python 引擎）
# --------------------------------------------------------------------------
def test_process_tree_kill_on_timeout(kinds, tmp_path, built):
    tree_py = tmp_path / "tree_worker.py"
    tree_py.write_text(TREE_SRC, encoding="utf-8")

    def norm_tree(job):
        if not isinstance(job.get("hb"), str) or not job["hb"]:
            raise ValueError("job.hb 必须是非空字符串")
        return {"hb": job["hb"]}

    kinds("tree_native", norm_tree,
          lambda spec: [sys.executable, str(tree_py), spec["hb"]])

    def run_and_check(sched, tag, want_timeout_ms):
        hb = tmp_path / ("hb_%s.txt" % tag)
        sched.submit_job("t", {"kind": "tree_native", "hb": str(hb)}, timeout_ms=want_timeout_ms)
        ev = sched.get_event(timeout=20.0)
        assert ev is not None and ev["ok"] is False, ev
        assert ev["error"] == "native 超时（%dms）" % want_timeout_ms, ev
        time.sleep(0.7)
        s1 = hb.stat().st_size
        assert s1 > 0, "测试无效：子进程没写出心跳"
        time.sleep(1.0)
        s2 = hb.stat().st_size
        assert s2 == s1, "worker 的孙进程仍在运行（进程树未被回收）：%d → %d" % (s1, s2)

    with PyScheduler(workers=1) as sched:
        run_and_check(sched, "py", 600)
    with GoScheduler(built["go"], workers=1) as sched:
        run_and_check(sched, "go", 600)


# --------------------------------------------------------------------------
# 8) 恢复的 C++ 参考 worker 支持 --daemon：Go/Python 双引擎 + 超时重起
# --------------------------------------------------------------------------
def test_cpp_worker_daemon_mode(cpp_worker, kinds, built, tmp_path):
    def norm_cpp(job):
        mode = job.get("mode")
        spec = {"mode": mode}
        if mode == "primes":
            n = job.get("n")
            if isinstance(n, bool) or not isinstance(n, int) or not (2 <= n <= 200000000):
                raise ValueError("job.n 必须是 [2, 200000000] 的整数")
            spec["n"] = n
        elif mode == "hash":
            size, rounds = job.get("size"), job.get("rounds")
            if isinstance(size, bool) or not isinstance(size, int) or not (1 <= size <= 50000000):
                raise ValueError("job.size 必须是 [1, 50000000] 的整数")
            if isinstance(rounds, bool) or not isinstance(rounds, int) or not (1 <= rounds <= 100000):
                raise ValueError("job.rounds 必须是 [1, 100000] 的整数")
            spec["size"] = size
            spec["rounds"] = rounds
        elif mode == "sleep":
            ms = job.get("ms")
            if isinstance(ms, bool) or not isinstance(ms, int) or not (0 <= ms <= 3600000):
                raise ValueError("job.ms 必须是 [0, 3600000] 的整数")
            spec["ms"] = ms
        else:
            raise ValueError("job.mode 非法：%r" % (mode,))
        return spec

    kinds("cpp_daemon", norm_cpp, worker=cpp_worker, worker_args=("--daemon",),
          mode="daemon", startup_timeout_ms=5000)

    def check(sched):
        d = _data(_one(sched, "p", {"kind": "cpp_daemon", "mode": "primes", "n": 1000}))
        assert d == {"mode": "primes", "n": 1000, "count": 168, "sum": 76127}
        d = _data(_one(sched, "h", {"kind": "cpp_daemon", "mode": "hash", "size": 1024, "rounds": 3}))
        assert d == {"mode": "hash", "size": 1024, "rounds": 3,
                     "hash": "fc3a7d5677125325", "bytes": 3072}
        d = _data(_one(sched, "s", {"kind": "cpp_daemon", "mode": "sleep", "ms": 1}))
        assert d == {"mode": "sleep", "ms": 1}
        # 低层绕过 Python 校验，验证 C++ worker 自己拒绝非法参数（ok=false 业务错误，worker 仍可复用）
        kind, spec = job_to_wire({"kind": "cpp_daemon", "mode": "primes", "n": 10})
        spec = json.loads(json.dumps(spec))
        spec["request"]["n"] = 1
        sched.submit("bad", kind, spec)
        ev = sched.get_event(timeout=20.0)
        assert ev["ok"] is False and "primes: N 必须在" in ev["error"]
        # 业务错误后 worker 仍健康复用
        d = _data(_one(sched, "p2", {"kind": "cpp_daemon", "mode": "primes", "n": 10}))
        assert d["count"] == 4 and d["sum"] == 17

    with PyScheduler(workers=2) as sched:
        check(sched)
    with GoScheduler(built["go"], workers=2) as sched:
        check(sched)
        ev = _one(sched, "to", {"kind": "cpp_daemon", "mode": "sleep", "ms": 5000}, timeout_ms=150)
        assert ev["ok"] is False and ev["error"] == "native 超时（150ms）"
        d = _data(_one(sched, "p3", {"kind": "cpp_daemon", "mode": "primes", "n": 10}))
        assert d["count"] == 4, "超时后应能重新拉起 C++ daemon worker"

    steps = [Step("p", None, needs=[], job={"kind": "cpp_daemon", "mode": "primes", "n": 1000})]
    r = Runner(steps, tmp_path / "w_cpp", fsync=False)
    st = r.run()
    assert st.status == STATUS_DONE and st.steps["p"]["source"] == "native:cpp_daemon"
    assert r.result_of("p")["count"] == 168
