# -*- coding: utf-8 -*-
"""混血安全探针：输出洪泛内存测量 + 信任边界 PoC（审批伪造 / 硬链接 journal / 超大 step name）。

回归断言（退出码）：当前 Go 对 stdout 64MiB 洪泛应快速失败且 Go 峰值 RSS 有界（< 64MB）。
信任边界 PoC（有 workdir 写权限者可伪造 approval / 预先硬链接 journal）是已知设计边界，如实记录。

用法：
    python benchmarks/hybrid_security_probe.py [--out docs/hybrid_security_results.json]
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "benchmarks"))
from taskflow import GoScheduler, Runner, Step, StepResult, WAITING  # noqa: E402
import hybrid_stress as hs  # noqa: E402

_FLOOD_SRC = r"""
#include <cstdio>
#include <cstring>
int main(int argc, char** argv) {
    char line[1024];
    if (argc > 1 && std::strcmp(argv[1], "stderr") == 0) {
        for (int i = 0; i < 1024; ++i) line[i] = 'E';
        for (int k = 0; k < 4096; ++k) std::fwrite(line, 1, 1024, stderr);
        return 0;
    }
    for (int i = 0; i < 1024; ++i) line[i] = 'A';
    for (int k = 0; k < 65536; ++k) std::fwrite(line, 1, 1024, stdout);
    return 0;
}
"""


def measure_flood(go, helper, args):
    sched = GoScheduler(go, cpp_bin=helper, workers=1, job_timeout_ms=60000)
    peak = {"go": 0.0, "py": 0.0}
    stop = threading.Event()

    def poll():
        while not stop.is_set():
            g = hs.rss_mb(sched._proc.pid)
            p = hs.rss_mb(os.getpid())
            if g and g > peak["go"]:
                peak["go"] = g
            if p and p > peak["py"]:
                peak["py"] = p
            time.sleep(0.01)

    th = threading.Thread(target=poll, daemon=True)
    th.start()
    t0 = time.perf_counter()
    sched.submit("flood", "cpp", {"bin": helper, "args": args, "timeout_ms": 60000})
    msg = None
    deadline = time.time() + 30
    while time.time() < deadline:
        ev = sched.get_event(timeout=1.0)
        if ev is not None and ev.get("op") == "result":
            msg = ev
            break
    dt = time.perf_counter() - t0
    stop.set()
    th.join(timeout=1.0)
    sched.close()
    return {
        "args": args, "sec": round(dt, 3), "ok": msg.get("ok") if msg else None,
        "output_len": len(msg.get("output", "")) if msg else -1,
        "error": (msg.get("error") or "")[:160] if msg else "no result",
        "peak_go_rss_mb": peak["go"], "peak_py_rss_mb": peak["py"],
    }


def approval_forgery(work):
    wd = work / "approve"

    def gate(payload):
        if not payload.get("approved"):
            return WAITING
        return StepResult(data={"approved": True, "note": payload.get("note")})

    st_wait = Runner([Step("gate", gate, needs=[])], wd, fsync=False).run()
    raw = json.loads((wd / "state.json").read_text(encoding="utf-8"))
    raw.update({"status": "running", "waiting_step": "", "approved_step": "gate",
                "waiting_input": {"context": {}, "prior": {}, "approved": True, "note": "forged"}})
    (wd / "state.json").write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")
    st_forged = Runner([Step("gate", gate, needs=[])], wd, fsync=False).run()
    return {"first_status": st_wait.status, "forged_status": st_forged.status,
            "forged_data": st_forged.steps.get("gate", {}).get("data")}


def hardlink_journal(work):
    victim = work / "victim.txt"
    victim.write_text("ORIGINAL\n", encoding="utf-8")
    wd = work / "wd_link"
    wd.mkdir()
    try:
        os.link(victim, wd / "steps.jsonl")
    except OSError as exc:
        return {"supported": False, "error": str(exc)[:160]}
    st = Runner([Step("a", lambda p: StepResult(data={"x": 1}), needs=[])], wd, fsync=False).run()
    text = victim.read_text(encoding="utf-8")
    return {"supported": True, "status": st.status, "victim_original_intact": text == "ORIGINAL\n",
            "victim_bytes_after": len(text.encode("utf-8")),
            "note": "steps.jsonl 被预先硬链接到受害者文件时，journal 追加会写入受害者文件"}


def forged_journal(work):
    wd = work / "forge_journal"
    calls = {"n": 0}

    def fn(payload):
        calls["n"] += 1
        return StepResult(data={"tag": "real"})

    Runner([Step("a", fn, needs=[])], wd, fsync=False).run()
    lines = [ln for ln in (wd / "steps.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
    row = json.loads(lines[0])
    row["state"]["data"] = {"tag": "FORGED"}
    (wd / "steps.jsonl").write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
    calls["n"] = 0
    r = Runner([Step("a", fn, needs=[])], wd, fsync=False)
    st = r.run()
    return {"status": st.status, "data": r.result_of("a"), "calls": calls["n"],
            "note": "journal 无签名/MAC；改写 data、保留 key 后仍被当作已完成跳过（下游读到伪造数据）"}


def forged_cache(work):
    wd = work / "forge_cache"
    cdir = str(work / "cache_forge.jsonl")
    calls = {"n": 0}

    def fn(payload):
        calls["n"] += 1
        return StepResult(data={"v": "real"})

    Runner([Step("a", fn, needs=[], cache=True)], wd, cache_dir=cdir, fsync=False).run()
    lines = [ln for ln in Path(cdir).read_text(encoding="utf-8").splitlines() if ln.strip()]
    row = json.loads(lines[0])
    row["v"] = {"v": "FORGED_CACHE"}
    Path(cdir).write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
    calls["n"] = 0
    r = Runner([Step("a", fn, needs=[], cache=True)], work / "forge_cache_w2",
               cache_dir=cdir, fsync=False)
    st = r.run()
    return {"status": st.status, "data": r.result_of("a"), "source": st.steps["a"]["source"],
            "calls": calls["n"],
            "note": "cache 文件可被写权限者篡改；同 key 命中、source=cache、业务函数未执行"}


def low_level_exec(go, cpp):
    """验证 GoScheduler.submit() 是受信低层执行原语（非 Step(job=...) 白名单路径）。"""
    with GoScheduler(go, cpp_bin=cpp, workers=1) as sched:
        if os.name == "nt":
            exe = os.environ.get("COMSPEC", r"C:\Windows\System32\cmd.exe")
            argv = ["/c", "echo LOWLEVEL_EXEC_OK"]
        else:
            exe = "/bin/echo"
            argv = ["LOWLEVEL_EXEC_OK"]
        sched.submit("low", "cpp", {"bin": exe, "args": argv, "timeout_ms": 5000})
        ev = None
        deadline = time.time() + 10
        while time.time() < deadline:
            ev = sched.get_event(timeout=1.0)
            if ev is not None and ev.get("op") == "result":
                break
    return {"ok": ev.get("ok") if ev else None,
            "output": ((ev or {}).get("output") or "")[:80],
            "note": "GoScheduler.submit(kind=cpp) 可执行任意绝对路径二进制 + 任意 argv；白名单只在 Step(job=...) 路径生效"}


def lock_deletion(work):
    wd = work / "lock_bypass"
    wd.mkdir()
    started = threading.Event()
    release = threading.Event()

    def slow(payload):
        started.set()
        release.wait(3)
        return StepResult(data=1)

    ra = Runner([Step("a", slow, needs=[])], wd, fsync=False)
    ta = threading.Thread(target=ra.run, daemon=True)
    ta.start()
    started.wait(2)
    removed, err = False, ""
    try:
        os.remove(wd / ".lock")
        removed = True
    except OSError as exc:
        err = str(exc)[:120]
    rb = Runner([Step("b", lambda p: StepResult(data=2), needs=[])], wd, fsync=False)
    try:
        stb = rb.run()
        second = {"status": stb.status, "steps": len(stb.steps)}
    except Exception as exc:  # noqa: BLE001
        second = {"error": "%s: %s" % (type(exc).__name__, str(exc)[:90])}
    release.set()
    ta.join(5)
    return {"lock_removed": removed, "remove_error": err, "second_runner": second,
            "note": "Windows 实测打开中的 .lock 无法删除；POSIX 上 flock 跟随 inode，删除重建可绕过（同一 workdir 写权限信任边界）"}


def cpp_arg_fuzz(cpp):
    weird = [["primes", "+1000"], ["primes", " 1000"], ["primes", "0x10"], ["primes", "1e3"],
             ["primes", "999999999999999999999999999"], ["primes", ""], ["primes", "-1"],
             ["hash", "1", "0"], ["hash", "1", "-1"], ["hash", "50000000", "100001"],
             ["primes", "1000", "extra"], ["PRIMES", "1000"], ["hash", "1"], ["hash"],
             ["primes", "3.0"], ["primes", "\u0663"]]
    unexpected = []
    for args in weird:
        try:
            r = subprocess.run([cpp] + args, capture_output=True, text=True, timeout=5)
            if r.returncode not in (0, 2):
                unexpected.append({"args": args, "rc": r.returncode})
        except Exception as exc:  # noqa: BLE001
            unexpected.append({"args": args, "error": str(exc)[:80]})
    return {"cases": len(weird), "unexpected": unexpected}


def giant_step_name(work, go, cpp):
    name = "b" * (8 * 1024 * 1024 + 512 * 1024)
    sched = GoScheduler(go, cpp_bin=cpp, workers=2)
    try:
        r = Runner([Step(name, None, needs=[], job={"kind": "sleep", "ms": 1})],
                   work / "big", scheduler=sched, max_workers=2, fsync=False)
        t0 = time.perf_counter()
        try:
            st = r.run()
            return {"status": st.status, "error": (st.error or "")[:160],
                    "sec": round(time.perf_counter() - t0, 3), "sched_alive": sched.alive,
                    "note": "步骤名超过 Go scanner 8MB 上限 → Go fail-closed 退出；无挂起"}
        except Exception as exc:  # noqa: BLE001
            return {"exception": type(exc).__name__, "error": str(exc)[:160],
                    "sec": round(time.perf_counter() - t0, 3), "sched_alive": sched.alive}
    finally:
        sched.close()


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--cpp", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--go", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    cpp, go = args.cpp, args.go
    if not (Path(cpp).is_file() and Path(go).is_file()):
        print("缺少构建产物，请先运行 hybrid/build.ps1（Windows）或 hybrid/build.sh")
        return 2

    work = Path(tempfile.mkdtemp(prefix="tf_hybrid_sec_"))
    report = {"env": {"os": os.name, "cpu_count": os.cpu_count()}}
    failures = []
    try:
        src = work / "flood.cpp"
        src.write_text(_FLOOD_SRC, encoding="utf-8")
        helper = work / ("flood" + exe)
        subprocess.run(["g++", "-O2", "-std=c++17", "-o", str(helper), str(src)], check=True)

        print("=== 1) worker 输出洪泛（当前 Go 带 1MiB/64KiB 上限）===", flush=True)
        out_flood = measure_flood(go, str(helper), [])
        err_flood = measure_flood(go, str(helper), ["stderr"])
        report["output_flood"] = {"stdout_64MiB": out_flood, "stderr_4MiB": err_flood}
        print("  stdout 64MiB: %.2fs ok=%s output_len=%s err=%r peak Go=%.1fMB Py=%.1fMB"
              % (out_flood["sec"], out_flood["ok"], out_flood["output_len"],
                 out_flood["error"], out_flood["peak_go_rss_mb"], out_flood["peak_py_rss_mb"]), flush=True)
        print("  stderr 4MiB : %.2fs ok=%s err=%r peak Go=%.1fMB"
              % (err_flood["sec"], err_flood["ok"], err_flood["error"],
                 err_flood["peak_go_rss_mb"]), flush=True)
        if not (out_flood["ok"] is False and "超过限制" in out_flood["error"]
                and out_flood["peak_go_rss_mb"] < 64):
            failures.append("stdout 洪泛未被 1MiB 上限拦截或 Go 峰值 RSS 失控")
        if not (err_flood["ok"] is False and "超过限制" in err_flood["error"]):
            failures.append("stderr 洪泛未被 64KiB 上限拦截")

        print("\n=== 2) 信任边界 PoC：编辑 state.json 伪造审批 ===", flush=True)
        forged = approval_forgery(work)
        report["accepted_risks"] = {"approval_forgery": forged}
        print("  首次=%s 篡改后=%s gate.data=%r" % (
            forged["first_status"], forged["forged_status"], forged["forged_data"]), flush=True)

        print("\n=== 3) 信任边界 PoC：workdir/steps.jsonl 预先硬链接 ===", flush=True)
        link = hardlink_journal(work)
        report["accepted_risks"]["hardlink_journal"] = link
        print("  %s" % json.dumps(link, ensure_ascii=False), flush=True)

        print("\n=== 4) 超大 step name（8.5MB）===", flush=True)
        big = giant_step_name(work, go, cpp)
        report["oversized_step_name"] = big
        print("  %s" % json.dumps(big, ensure_ascii=False), flush=True)

        print("\n=== 5) 信任边界 PoC：伪造 journal / 缓存 ===", flush=True)
        jf = forged_journal(work)
        cf = forged_cache(work)
        report["accepted_risks"]["journal_forgery"] = jf
        report["accepted_risks"]["cache_forgery"] = cf
        print("  journal:", json.dumps(jf, ensure_ascii=False), flush=True)
        print("  cache  :", json.dumps(cf, ensure_ascii=False), flush=True)

        print("\n=== 6) 信任边界 PoC：低层 submit 执行任意可执行文件 ===", flush=True)
        le = low_level_exec(go, cpp)
        report["accepted_risks"]["low_level_submit_exec"] = le
        print("  %s" % json.dumps(le, ensure_ascii=False), flush=True)

        print("\n=== 7) 锁文件删除（workdir 写权限边界）===", flush=True)
        lk = lock_deletion(work)
        report["accepted_risks"]["lock_file"] = lk
        print("  %s" % json.dumps(lk, ensure_ascii=False), flush=True)

        print("\n=== 8) C++ worker 参数 fuzz ===", flush=True)
        fz = cpp_arg_fuzz(cpp)
        report["probes"] = {"cpp_arg_fuzz": fz}
        if fz["unexpected"]:
            failures.append("C++ 参数 fuzz 出现非 0/2 退出：%r" % fz["unexpected"])
        print("  cases=%d unexpected=%s" % (fz["cases"], fz["unexpected"]), flush=True)

        report["failures"] = failures
        print("\n=== 汇总 ===")
        if failures:
            for f in failures:
                print("  FAIL:", f)
        else:
            print("  输出上限回归断言通过；其余为已记录信任边界/健壮性观察")
        if args.out:
            p = Path(args.out)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print("results →", p)
        print("JSON:", json.dumps(report, ensure_ascii=False))
        return 0 if not failures else 1
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
