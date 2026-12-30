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
