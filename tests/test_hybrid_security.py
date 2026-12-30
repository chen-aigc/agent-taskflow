# -*- coding: utf-8 -*-
"""混血安全回归测试：注入、协议畸形、可变 job 再校验、worker 输出上限、异常结果 fail-closed。

信任边界（见 docs/security.md）：Step(job=...) 是白名单安全面；GoScheduler.submit()/Go stdin、
cpp_bin、workdir 状态文件都按“调用方可信”处理。这里测的是：不可信/畸形输入不能越出白名单、
不能注入 shell、不能打崩调度器或耗尽内存、异常结果必须失败而不是被当成成功。
"""
import json
import os
import queue
import shutil
import subprocess
import threading
import time

import pytest

from taskflow import Cache, GoScheduler, Runner, RunStore, Step, StepResult
from taskflow.hybrid import normalize_job
from taskflow.state import STATUS_DONE, STATUS_FAILED


# --------------------------------------------------------------------------
# 1) job 规格注入：白名单字段之外全部丢弃；非法类型/范围初始化即拒绝
# --------------------------------------------------------------------------
def test_security_job_spec_injection_rejected_or_stripped(tmp_path, built):
    canary = tmp_path / "pwned.txt"
    malicious = {
        "kind": "cpp", "mode": "primes", "n": 1000,
        "bin": r"C:\Windows\System32\cmd.exe",
        "args": ["/c", "echo", "pwned", ">", str(canary)],
        "cmd": "whoami", "shell": True, "env": {"X": "1"}, "cwd": str(tmp_path),
    }
    job = normalize_job(malicious)
    assert job == {"kind": "cpp", "mode": "primes", "n": 1000}, "白名单之外字段必须全部丢弃"
    assert "bin" not in job and "args" not in job and "cmd" not in job

    steps = [
        Step("primes", None, needs=[], job=malicious),
        Step("hash", None, needs=[],
             job={"kind": "cpp", "mode": "hash", "size": 1024, "rounds": 2,
                  "args": ["/c", "calc.exe"], "timeout_ms": 1}),
    ]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        r = Runner(steps, tmp_path / "w", scheduler=sched, max_workers=2, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE
    assert r.result_of("primes")["count"] == 168
    assert r.result_of("hash")["bytes"] == 2048
    assert not canary.exists(), "额外 bin/args 字段不得被执行"

    bad_specs = [
        {"kind": "shell", "cmd": "whoami"},
        {"kind": "cpp", "mode": "primes", "n": "1000; echo pwned > x"},
        {"kind": "cpp", "mode": "primes", "n": 1000.0},
        {"kind": "cpp", "mode": "primes", "n": True},
        {"kind": "cpp", "mode": "primes", "n": -1},
        {"kind": "cpp", "mode": "primes", "n": 200000001},
        {"kind": "cpp", "mode": "primes;whoami", "n": 1000},
        {"kind": "cpp", "mode": "../../Windows/System32/cmd.exe", "n": 1000},
        {"kind": "cpp", "mode": "hash", "size": 10 ** 12, "rounds": 1},
        {"kind": "go", "op": "hash", "size": 1, "rounds": "1; whoami"},
        {"kind": "sleep", "ms": "0; whoami"},
        {"kind": "sleep", "ms": 3_600_001},
        "not-a-dict",
    ]
    for bad in bad_specs:
        with pytest.raises(ValueError):
            Step("x", job=bad)

    # 二进制路径：目录/不存在都必须在启动前被拒绝（cpp_bin 是显式配置的受信路径）
    with pytest.raises(FileNotFoundError):
        GoScheduler(built["go"], cpp_bin=str(tmp_path))
    with pytest.raises(FileNotFoundError):
        GoScheduler(built["go"], cpp_bin=str(tmp_path / "missing.exe"))


# --------------------------------------------------------------------------
# 2) 步骤名不能注入 JSON Lines 协议（换行 / 引号 / NUL / 伪 shutdown）
# --------------------------------------------------------------------------
def test_security_step_name_cannot_inject_protocol(tmp_path, built):
    names = [
        'inj"\n{"op":"shutdown"}\n{"op":"submit","id":"ghost","kind":"sleep","spec":{"ms":0}}',
        'quote " and \\ backslash\r\n',
        'nul\x00name',
    ]
    steps = [Step(nm, None, needs=[], job={"kind": "sleep", "ms": 1}) for nm in names]
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=2) as sched:
        r = Runner(steps, tmp_path / "w", scheduler=sched, max_workers=2, fsync=False)
        st = r.run()
        submitted = sched.submitted
        assert sched.alive and sched.ping()["workers"] == 2, "畸形步骤名不能让 Go 停机/退出"
    assert st.status == STATUS_DONE and set(st.steps) == set(names)
    assert submitted == 3
    assert len(st.steps) == len(names), "伪 submit/shutdown 不能产生额外步骤"

    store = RunStore(tmp_path / "w")
    try:
        loaded = store.load()
    finally:
        store.close()
    assert loaded.status == STATUS_DONE and set(loaded.steps) == set(names)


# --------------------------------------------------------------------------
# 3) cpp_bin 路径含空格/shell 元字符也不经 shell（Go 直接 exec）
# --------------------------------------------------------------------------
def test_security_cpp_bin_path_with_shell_metachars(tmp_path, built):
    weird = tmp_path / ("hyb space & 中文 $x (1)" if os.name == "nt" else "hyb space & $x (1)")
    weird.mkdir()
    exe = ".exe" if os.name == "nt" else ""
    target = weird / ("cpu_worker" + exe)
    shutil.copy2(built["cpp"], target)
    with GoScheduler(built["go"], cpp_bin=str(target), workers=2) as sched:
        r = Runner([Step("p", None, needs=[], job={"kind": "cpp", "mode": "primes", "n": 1000})],
                   tmp_path / "w", scheduler=sched, max_workers=1, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE and r.result_of("p")["count"] == 168


# --------------------------------------------------------------------------
# 4) Step.job 是可变 dict：分发时重新校验，非法改写 fail-closed、多余字段丢弃
# --------------------------------------------------------------------------
def test_security_mutated_job_is_revalidated_at_dispatch(tmp_path, built):
    canary = tmp_path / "pwned_mutated.txt"

    extra = Step("p1", None, needs=[], job={"kind": "cpp", "mode": "primes", "n": 1000})
    extra.job.update({"bin": r"C:\Windows\System32\cmd.exe",
                      "args": ["/c", "echo", "pwned", ">", str(canary)], "shell": True})
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=1) as sched:
        r = Runner([extra], tmp_path / "w1", scheduler=sched, max_workers=1, fsync=False)
        st = r.run()
    assert st.status == STATUS_DONE and r.result_of("p1")["count"] == 168
    assert not canary.exists(), "运行前注入的 bin/args 字段必须被重新规范化丢弃"

    bad = Step("p2", None, retries=0, job={"kind": "sleep", "ms": 1})
    bad.job.clear()
    bad.job.update({"kind": "cpp", "mode": "primes", "n": "1000; echo pwned > " + str(canary),
                    "bin": r"C:\Windows\System32\cmd.exe", "args": ["/c", "whoami"]})
    with GoScheduler(built["go"], cpp_bin=built["cpp"], workers=1) as sched:
        r2 = Runner([bad], tmp_path / "w2", scheduler=sched, max_workers=1, fsync=False)
        st2 = r2.run()
        alive = sched.alive
    assert st2.status == STATUS_FAILED and "p2:" in (st2.error or "")
    assert "job.n 必须是整数" in (st2.error or "")
    assert alive and not canary.exists()
    assert not (tmp_path / "w2" / "steps.jsonl").exists() or not list(
        (tmp_path / "w2" / "steps.jsonl").read_text(encoding="utf-8").splitlines())


# --------------------------------------------------------------------------
# 5) worker 输出上限：64MiB stdout / 4MiB stderr 不得被整段收进内存
# --------------------------------------------------------------------------
def _wait_result(sched, job_id, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        ev = sched.get_event(timeout=1.0)
        if ev is not None and ev.get("op") == "result" and ev.get("id") == job_id:
            return ev
    raise AssertionError("等待 Go result 超时：%s" % job_id)


def test_security_worker_output_limits(tmp_path, built, flood_worker):
    with GoScheduler(built["go"], cpp_bin=flood_worker, workers=1, job_timeout_ms=30000) as sched:
        sched.submit("flood_out", "cpp", {"bin": flood_worker, "args": [], "timeout_ms": 30000})
        m_out = _wait_result(sched, "flood_out")
        sched.submit("flood_err", "cpp", {"bin": flood_worker, "args": ["stderr"], "timeout_ms": 30000})
        m_err = _wait_result(sched, "flood_err")
        assert sched.alive and sched.ping()["workers"] == 1
    assert m_out["ok"] is False and "stdout 输出超过限制" in m_out["error"]
    assert m_out.get("output", "") == ""
    assert m_err["ok"] is False and "stderr 输出超过限制" in m_err["error"]

    # Runner 层同样按失败处理（不会把截断输出当成成功结果写进 journal）
    with GoScheduler(built["go"], cpp_bin=flood_worker, workers=1) as sched:
        r = Runner([Step("f", None, needs=[], retries=0,
                         job={"kind": "cpp", "mode": "primes", "n": 100})],
                   tmp_path / "w", scheduler=sched, max_workers=1, fsync=False)
        st = r.run()
    assert st.status == STATUS_FAILED and "输出超过限制" in (st.error or "")
    assert (tmp_path / "w" / "steps.jsonl").exists() is False or not (
        tmp_path / "w" / "steps.jsonl").read_text(encoding="utf-8").strip()


# --------------------------------------------------------------------------
# 6) Go 原始协议：坏 JSON / 非法 UTF-8 / 缺字段 / 路径/参数/类型攻击 → 全部有界错误，stdout 仍是合法 JSON
# --------------------------------------------------------------------------
def test_security_malformed_go_protocol_fails_closed(built):
    cpp = built["cpp"]
    cpp_dir = os.path.dirname(cpp)
    lines = [
        b"not json at all\n",
        b'{"op":"ping"}\n',
        b'{"op":"missing"}\n',
        b'{"op":"submit"}\n',
        json.dumps({"op": "submit", "id": "bad_kind", "kind": "nope", "spec": {}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "rel", "kind": "cpp",
                    "spec": {"bin": "relative/cpu_worker", "args": [], "timeout_ms": 1000}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "dir", "kind": "cpp",
                    "spec": {"bin": cpp_dir, "args": [], "timeout_ms": 1000}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "nul", "kind": "cpp",
                    "spec": {"bin": cpp, "args": ["primes", "1000\x00"], "timeout_ms": 5000}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "go_bad", "kind": "go",
                    "spec": {"op": "hash", "size": -5, "rounds": 1}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "extra", "kind": "cpp",
                    "spec": {"bin": cpp, "args": ["primes", "1000", "extra"], "timeout_ms": 5000}}).encode() + b"\n",
        json.dumps({"op": "submit", "id": "good", "kind": "cpp",
                    "spec": {"bin": cpp, "args": ["primes", "1000"], "timeout_ms": 5000}}).encode() + b"\n",
        b'{"op":"ping","x":"\xff\xfe"}\n',
        b'{"op":"ping"}\n',
        b'{"op":"shutdown"}\n',
    ]
    proc = subprocess.Popen([built["go"], "-workers", "2"], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = proc.communicate(b"".join(lines), timeout=20)
    assert proc.returncode == 0
    msgs = [json.loads(ln) for ln in out.splitlines() if ln.strip()]   # 任何非 JSON 行都会抛
    assert all(isinstance(m, dict) for m in msgs)
    results = {m["id"]: m for m in msgs if m.get("op") == "result"}

    for jid in ("", "bad_kind", "rel", "dir", "nul", "go_bad", "extra"):
        assert jid in results and results[jid]["ok"] is False, (jid, results.get(jid))
    assert "绝对路径" in results["rel"]["error"]
    assert "不存在或不是文件" in results["dir"]["error"]
    assert results["nul"]["error"]
    assert results["good"]["ok"] is True
    assert json.loads(results["good"]["output"])["count"] == 168
    assert sum(1 for m in msgs if m.get("op") == "pong") == 3
    assert ("坏请求").encode("utf-8") in err
    assert proc.returncode == 0 and ("坏请求").encode("utf-8") in err


# --------------------------------------------------------------------------
# 7) Runner 对畸形/伪造 Go 结果的 fail-closed（假调度器）
# --------------------------------------------------------------------------
class _RawScheduler:
    """按模板直接往事件队列塞消息的假调度器（模拟被篡改/出错的 Go 输出）。"""

    def __init__(self, templates):
        self.templates = list(templates)
        self.workers = 2
        self.cpp_bin = None
        self.calls = []
        self._q = queue.Queue()

    def submit_job(self, job_id, job):
        self.calls.append(job_id)
        for template in self.templates:
            msg = dict(template)
            if msg.get("id") == "__echo__":
                msg["id"] = job_id
            self._q.put(msg)

    def get_event(self, timeout=None):
        try:
            return self._q.get(timeout=timeout)
        except queue.Empty:
            return None


def test_security_malformed_go_results_fail_closed(tmp_path):
    # 输出不是合法 JSON：必须失败，不能把任意字符串当 data 写成功
    bad = _RawScheduler([{"op": "result", "id": "__echo__", "ok": True,
                          "output": "<not-json>", "error": "", "exit_code": 0}])
    st = Runner([Step("s", None, needs=[], retries=0, job={"kind": "sleep", "ms": 1})],
                tmp_path / "w1", scheduler=bad, max_workers=2, fsync=False).run()
    assert st.status == STATUS_FAILED and "不是合法 JSON" in (st.error or "")
    assert len(bad.calls) == 1

    # 未知 id 的结果被忽略；真实结果正常入库
    fake = _RawScheduler([
        {"op": "result", "id": "ghost", "ok": True, "output": "{\"evil\": 1}", "error": "", "exit_code": 0},
        {"op": "result", "id": "__echo__", "ok": True, "output": "{\"v\": 1}", "error": "", "exit_code": 0},
    ])
    r = Runner([Step("s", None, needs=[], retries=0, job={"kind": "sleep", "ms": 1})],
               tmp_path / "w2", scheduler=fake, max_workers=2, fsync=False)
    st2 = r.run()
    assert st2.status == STATUS_DONE and r.result_of("s") == {"v": 1}
    assert "ghost" not in st2.steps and fake.calls == ["s"]

    # 协议错误 / Go 提前退出：任务失败且错误可读
    fake2 = _RawScheduler([{"op": "protocol_error", "line": "<html>oops</html>"}])
    st3 = Runner([Step("s", None, needs=[], retries=0, job={"kind": "sleep", "ms": 1})],
                 tmp_path / "w3", scheduler=fake2, max_workers=2, fsync=False).run()
    assert st3.status == STATUS_FAILED and "协议错误" in (st3.error or "")

    fake3 = _RawScheduler([{"op": "eof", "returncode": 7}])
    st4 = Runner([Step("s", None, needs=[], retries=0, job={"kind": "sleep", "ms": 1})],
                 tmp_path / "w4", scheduler=fake3, max_workers=2, fsync=False).run()
    assert st4.status == STATUS_FAILED and "意外退出" in (st4.error or "")


# --------------------------------------------------------------------------
# 8) 坏编码行的健壮性：非法 UTF-8 只跳过该行，不得让整份 journal/events/cache 失效
# --------------------------------------------------------------------------
def test_security_invalid_utf8_journal_line_is_skipped_without_state_loss(tmp_path):
    wd = tmp_path / "w"
    calls = []

    def mk(tag):
        def fn(payload):
            calls.append(tag)
            return StepResult(data={"tag": tag})
        return fn

    steps = [Step("a", mk("a"), needs=[]), Step("b", mk("b"), needs=["a"])]
    st = Runner(steps, wd, fsync=False).run()
    assert st.status == STATUS_DONE
    with open(wd / "steps.jsonl", "ab") as fh:
        fh.write(b"\xff\xfe not utf8\n")

    store = RunStore(wd)
    loaded = store.load()
    store.close()
    assert loaded is not None and loaded.status == STATUS_DONE, "一条坏 UTF-8 行不应让整份 journal 被当无状态"
    assert set(loaded.steps) == {"a", "b"}

    calls.clear()
    st2 = Runner(steps, wd, fsync=False).run()
    assert st2.status == STATUS_DONE and calls == [], "非法行应被跳过，而不是让已完成步骤全部重跑"
    store = RunStore(wd)
    loaded2 = store.load()
    store.close()
    assert loaded2 is not None and loaded2.status == STATUS_DONE and len(loaded2.steps) == 2


def test_security_invalid_utf8_events_and_cache_are_skipped(tmp_path):
    wd = tmp_path / "e"
    Runner([Step("a", lambda p: StepResult(data=1), needs=[])], wd, fsync=False).run()
    with open(wd / "events.jsonl", "ab") as fh:
        fh.write(b"\xff\xfe bad event\n")
    store = RunStore(wd)
    evs = store.events()
    assert any(e.get("event") == "done" for e in evs) and all(isinstance(e, dict) for e in evs)
    info = store.trim_events(keep_last=2)
    assert info["kept"] == 2 and info["removed"] >= 1
    store.close()
    store2 = RunStore(wd)
    evs2 = store2.events()
    store2.close()
    assert len(evs2) == 2 and all(isinstance(e, dict) for e in evs2)

    cache_path = tmp_path / "cache.jsonl"
    c = Cache(cache_path)
    c.put("k1", {"v": 1})
    c.close()
    with open(cache_path, "ab") as fh:
        fh.write(b"\xff\xfe bad cache\n")
    c2 = Cache(cache_path)
    assert c2.get("k1") == {"v": 1}, "坏 UTF-8 行应跳过，好行仍可读"
    c2.close()
    st = Runner([Step("a", lambda p: StepResult(data={"v": 2}), needs=[], cache=True)],
                tmp_path / "w2", cache_dir=cache_path, fsync=False).run()
    assert st.status == STATUS_DONE


# --------------------------------------------------------------------------
# 9) 孤立 Unicode 代理项：名称/任务 ID/context 在初始化即拒绝（不能让 run() 崩溃）
# --------------------------------------------------------------------------
def test_security_lone_surrogates_rejected_at_init(tmp_path):
    def fn(payload):
        return StepResult(data={"ok": True})

    with pytest.raises(ValueError):
        Runner([Step("bad\ud800name", fn, needs=[])], tmp_path / "w1")
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=[])], tmp_path / "w2", context={"x": "\ud800"})
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=[])], tmp_path / "w3", task_id="t\ud800")
    with pytest.raises(ValueError):
        Runner([Step("a", fn, needs=["n\ud800"])], tmp_path / "w4")

    st = Runner([Step("步骤🚀", fn, needs=[])], tmp_path / "w5",
                context={"k": "值"}, task_id="任务-1", fsync=False).run()
    assert st.status == STATUS_DONE and "步骤🚀" in st.steps

    # 步骤 data 含代理项仍按“结果不可 JSON 化”处理为 failed（不崩溃、不把状态留在 running）
    st2 = Runner([Step("a", lambda p: StepResult(data={"x": "\ud800"}), needs=[])],
                 tmp_path / "w6", fsync=False).run()
    assert st2.status == STATUS_FAILED


# --------------------------------------------------------------------------
# 10) POSIX 锁文件边界：删除 .lock 后第二个 Runner 可并发进入（Windows 上无法删除）
# --------------------------------------------------------------------------
@pytest.mark.skipif(os.name == "nt", reason="Windows 打开中的 .lock 无法删除；POSIX 专属验证")
def test_security_posix_lock_unlink_is_known_trust_boundary(tmp_path):
    """已知 workdir 信任边界（非修复目标）：flock 跟随 inode，删除 .lock 可绕过单写者锁。
    Linux CI 上验证该行为确实存在；有 workdir 写权限者本就能改状态，防护靠目录 ACL。
    """
    wd = tmp_path / "w"
    started = threading.Event()
    release = threading.Event()
    calls = []

    def slow(payload):
        calls.append("a")
        started.set()
        release.wait(3)
        return StepResult(data=1)

    ra = Runner([Step("a", slow, needs=[])], wd, fsync=False)
    t = threading.Thread(target=ra.run, daemon=True)
    t.start()
    try:
        assert started.wait(2)
        os.unlink(wd / ".lock")
        rb = Runner([Step("b", lambda p: StepResult(data=2), needs=[])], wd, fsync=False)
        stb = rb.run()
        assert stb.status == STATUS_DONE and stb.steps["b"]["data"] == 2
    finally:
        release.set()
        t.join(5)
    assert calls == ["a"]
    assert ra.state.status == STATUS_DONE
