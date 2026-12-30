# -*- coding: utf-8 -*-
"""Go-only 安全探针：信任边界 PoC（审批伪造 / 硬链接 journal / 伪造 journal·cache / 锁文件 / 超大步骤名）。

这些是已记录的信任边界（有 workdir 写权限的人可改状态/缓存）与健壮性观察，如实记录；
回归断言由 tests/test_hybrid_security.py 负责。

用法：
    python benchmarks/hybrid_security_probe.py [--out docs/hybrid_security_results.json]
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, Step, StepResult, WAITING  # noqa: E402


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
            "note": "journal 无签名/MAC；改写 data、保留 key 后仍被当作已完成跳过"}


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


def giant_step_name(work, go):
    name = "b" * (8 * 1024 * 1024 + 512 * 1024)
    sched = GoScheduler(go, workers=2)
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
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    go = args.go_bin
    if not Path(go).is_file():
        print("缺少构建产物，请先运行 hybrid/build.ps1（Windows）或 hybrid/build.sh")
        return 2
    go = str(Path(go).resolve())
    work = Path(tempfile.mkdtemp(prefix="tf_go_sec_"))
    report = {"env": {"os": os.name, "cpu_count": os.cpu_count()}, "accepted_risks": {}}
    try:
        print("=== 1) 信任边界 PoC：编辑 state.json 伪造审批 ===", flush=True)
        forged = approval_forgery(work)
        report["accepted_risks"]["approval_forgery"] = forged
        print("  首次=%s 篡改后=%s gate.data=%r" % (
            forged["first_status"], forged["forged_status"], forged["forged_data"]), flush=True)

        print("\n=== 2) 信任边界 PoC：workdir/steps.jsonl 预先硬链接 ===", flush=True)
        link = hardlink_journal(work)
        report["accepted_risks"]["hardlink_journal"] = link
        print("  %s" % json.dumps(link, ensure_ascii=False), flush=True)

        print("\n=== 3) 信任边界 PoC：伪造 journal / 缓存 ===", flush=True)
        jf = forged_journal(work)
        cf = forged_cache(work)
        report["accepted_risks"]["journal_forgery"] = jf
        report["accepted_risks"]["cache_forgery"] = cf
        print("  journal:", json.dumps(jf, ensure_ascii=False), flush=True)
        print("  cache  :", json.dumps(cf, ensure_ascii=False), flush=True)

        print("\n=== 4) 锁文件删除（workdir 写权限边界）===", flush=True)
        lk = lock_deletion(work)
        report["accepted_risks"]["lock_file"] = lk
        print("  %s" % json.dumps(lk, ensure_ascii=False), flush=True)

        print("\n=== 5) 超大 step name（8.5MB）===", flush=True)
        big = giant_step_name(work, go)
        report["oversized_step_name"] = big
        print("  %s" % json.dumps(big, ensure_ascii=False), flush=True)

        report["failures"] = []
        print("\n=== 汇总 ===")
        print("  全部为已记录的信任边界/健壮性观察；回归断言由 tests/test_hybrid_security.py 负责")
        if args.out:
            p = Path(args.out)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print("results →", p)
        print("JSON:", json.dumps(report, ensure_ascii=False))
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
