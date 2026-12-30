# -*- coding: utf-8 -*-
"""混血压力测试：吞吐扫描 / CPU 饱和 / 大 DAG / 超时风暴 / 长作业 / 复用泄漏 / kill Go / 超额提交背压。

默认使用 hybrid/bin/ 下已构建的二进制；先运行 hybrid/build.ps1（或 build.sh）。
输出每项结果与最终 JSON；断言失败或发现泄漏时退出码非 0。

用法：
    python benchmarks/hybrid_stress.py [--out docs/hybrid_stress_results.json]
"""
import argparse
import ctypes
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, RunStore, Step  # noqa: E402


# ------------------------------ 测量工具 ------------------------------
def rss_mb(pid):
    """进程 RSS（MB）；Windows 用 psapi，Linux 读 /proc。拿不到返回 None。"""
    try:
        if os.name == "nt":
            import ctypes.wintypes as wt

            class PMC(ctypes.Structure):
                _fields_ = [
                    ("cb", wt.DWORD), ("PageFaultCount", wt.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            k32 = ctypes.windll.kernel32
            psapi = ctypes.windll.psapi
            k32.OpenProcess.argtypes = [wt.DWORD, wt.BOOL, wt.DWORD]
            k32.OpenProcess.restype = wt.HANDLE
            k32.CloseHandle.argtypes = [wt.HANDLE]
            psapi.GetProcessMemoryInfo.argtypes = [wt.HANDLE, ctypes.c_void_p, wt.DWORD]
            psapi.GetProcessMemoryInfo.restype = wt.BOOL
            handle = k32.OpenProcess(0x1000 | 0x0010, False, int(pid))
            if not handle:
                return None
            try:
                counters = PMC()
                counters.cb = ctypes.sizeof(counters)
                if not psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
                    return None
                return round(counters.WorkingSetSize / 1048576.0, 1)
            finally:
                k32.CloseHandle(handle)
        with open("/proc/%d/status" % int(pid), "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except Exception:  # noqa: BLE001
        return None
    return None


def count_image(name):
    """按镜像名统计进程数（Windows tasklist / POSIX pgrep）；不支持时返回 None。"""
    try:
        if os.name == "nt":
            r = subprocess.run(["tasklist", "/FI", "IMAGENAME eq %s" % name, "/NH"],
                               capture_output=True, text=True, timeout=15)
            low = name.lower()
            return sum(1 for line in r.stdout.splitlines() if line.strip().lower().startswith(low))
        r = subprocess.run(["pgrep", "-f", name], capture_output=True, text=True, timeout=15)
        return len([x for x in r.stdout.splitlines() if x.strip()])
    except Exception:  # noqa: BLE001
        return None


def wait_image_gone(name, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        n = count_image(name)
        if n == 0:
            return 0
        time.sleep(0.05)
    return count_image(name)


def pump_thread_count():
    return sum(1 for t in threading.enumerate() if t.name == "taskflow-go-pump")


def go_thread_count():
    return sum(1 for t in threading.enumerate() if t.name.startswith("taskflow-go-"))


def journal_lines(workdir):
    p = Path(workdir) / "steps.jsonl"
    if not p.exists():
        return 0
    return sum(1 for line in p.read_text(encoding="utf-8").splitlines() if line.strip())


def cpp_direct(cpp, *args):
    r = subprocess.run([cpp] + [str(a) for a in args], capture_output=True, text=True, check=True)
    return json.loads(r.stdout)


def run_jobs(go, cpp, jobs, workers, workdir, timeout_ms=600000):
    """起一个 GoScheduler + Runner 跑一批独立 job；返回测量字典。"""
    steps = [Step("j%04d" % i, None, needs=[], job=job) for i, job in enumerate(jobs)]
    with GoScheduler(go, cpp_bin=cpp, workers=workers, job_timeout_ms=timeout_ms) as sched:
        rss0 = rss_mb(sched._proc.pid)
        r = Runner(steps, workdir, scheduler=sched, max_workers=workers, fsync=False)
        t0 = time.perf_counter()
        st = r.run()
        dt = time.perf_counter() - t0
        rss1 = rss_mb(sched._proc.pid)
        data = [r.result_of("j%04d" % i) for i in range(len(jobs))]
        return {
            "status": st.status, "error": st.error, "sec": round(dt, 4),
            "submitted": sched.submitted, "steps": len(st.steps), "data": data,
            "journal": journal_lines(workdir), "go_rss_mb": [rss0, rss1],
            "qsize": sched._events.qsize(), "pumps": pump_thread_count(),
        }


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

    work = Path(tempfile.mkdtemp(prefix="tf_hybrid_stress_"))
    report = {"env": {"os": os.name, "cpu_count": os.cpu_count(), "python": sys.version.split()[0]},
              "scenarios": {}}
    failures = []

    def check(ok, msg):
        if not ok:
            failures.append(msg)
            print("  !! FAIL:", msg)

    def unique_cpp(tag):
        name = "tfc%s%s" % (tag, exe)       # 镜像名很短，便于按名统计子进程
        dst = work / name
        shutil.copy2(cpp, dst)
        return str(dst), name

    try:
        # ---------------- 1) 吞吐扫描 ----------------
        print("=== 1) 吞吐扫描：2000 个 Go sleep(0) 作业，workers = 4/8/16/32/64 ===", flush=True)
        sweep = []
        for w in (4, 8, 16, 32, 64):
            steps = [Step("j%04d" % i, None, needs=[], job={"kind": "sleep", "ms": 0})
                     for i in range(2000)]
            wd = work / ("tput_%d" % w)
            sched = GoScheduler(go, cpp_bin=cpp, workers=w)
            rss0 = rss_mb(sched._proc.pid)
            r = Runner(steps, wd, scheduler=sched, max_workers=w, fsync=False)
            t0 = time.perf_counter()
            st = r.run()
            dt = time.perf_counter() - t0
            rss1 = rss_mb(sched._proc.pid)
            q, pumps, submitted = sched._events.qsize(), pump_thread_count(), sched.submitted
            sched.close()
            lines = journal_lines(wd)
            ok = (st.status == "done" and len(st.steps) == 2000 and submitted == 2000
                  and lines == 2000 and q == 0 and pumps == 0)
            check(ok, "throughput workers=%d: status=%s steps=%d submitted=%d lines=%d q=%d pumps=%d"
                  % (w, st.status, len(st.steps), submitted, lines, q, pumps))
            row = {"workers": w, "sec": round(dt, 3), "jobs_per_sec": round(2000 / dt, 0),
                   "journal": lines, "qsize": q, "pumps": pumps,
                   "go_rss_mb": [rss0, rss1], "submitted": submitted}
            sweep.append(row)
            print("  workers=%-2d  %.3fs  %6.0f jobs/s  GoRSS %s→%sMB  journal=%d  q=%d pump=%d"
                  % (w, dt, 2000 / dt, rss0, rss1, lines, q, pumps), flush=True)
        report["scenarios"]["throughput_2000"] = sweep

        # 10000 作业
        print("\n=== 1b) 吞吐：10000 个 Go sleep(0) 作业，workers=64 ===", flush=True)
        steps = [Step("j%05d" % i, None, needs=[], job={"kind": "sleep", "ms": 0})
                 for i in range(10000)]
        wd = work / "tput_10000"
        sched = GoScheduler(go, cpp_bin=cpp, workers=64)
        rss0 = rss_mb(sched._proc.pid)
        r = Runner(steps, wd, scheduler=sched, max_workers=64, fsync=False)
        t0 = time.perf_counter()
        st = r.run()
        dt = time.perf_counter() - t0
        rss1 = rss_mb(sched._proc.pid)
        q, pumps, submitted = sched._events.qsize(), pump_thread_count(), sched.submitted
        sched.close()
        lines = journal_lines(wd)
        check(st.status == "done" and len(st.steps) == 10000 and submitted == 10000
              and lines == 10000 and q == 0 and pumps == 0,
              "throughput 10000: status=%s steps=%d submitted=%d lines=%d q=%d pumps=%d"
              % (st.status, len(st.steps), submitted, lines, q, pumps))
        report["scenarios"]["throughput_10000"] = {
            "workers": 64, "sec": round(dt, 3), "jobs_per_sec": round(10000 / dt, 0),
            "journal": lines, "qsize": q, "pumps": pumps, "go_rss_mb": [rss0, rss1],
            "submitted": submitted}
        print("  %.3fs  %.0f jobs/s  GoRSS %s→%sMB  journal=%d  q=%d pump=%d"
              % (dt, 10000 / dt, rss0, rss1, lines, q, pumps), flush=True)

        # ---------------- 2) CPU 饱和 ----------------
        print("\n=== 2) CPU 饱和：200 个 C++ hash(5M×5) 作业，workers = 8/16/32 ===", flush=True)
        expected = cpp_direct(cpp, "hash", 5000000, 5)["hash"]
        cpu_rows = []
        for w in (8, 16, 32):
            jobs = [{"kind": "cpp", "mode": "hash", "size": 5000000, "rounds": 5}] * 200
            m = run_jobs(go, cpp, jobs, w, work / ("cpu_%d" % w))
            hashes_ok = all(d.get("hash") == expected for d in m["data"] if isinstance(d, dict))
            ok = (m["status"] == "done" and m["steps"] == 200 and m["submitted"] == 200
                  and m["journal"] == 200 and hashes_ok and m["qsize"] == 0 and m["pumps"] == 0)
            check(ok, "cpu workers=%d: status=%s steps=%d submitted=%d lines=%d hashes_ok=%s q=%d pumps=%d"
                  % (w, m["status"], m["steps"], m["submitted"], m["journal"], hashes_ok, m["qsize"], m["pumps"]))
            mb_per_sec = round(200 * 25 / m["sec"], 1)
            row = {"workers": w, "sec": m["sec"], "jobs_per_sec": round(200 / m["sec"], 1),
                   "bytes_mb_per_sec": mb_per_sec, "submitted": m["submitted"],
                   "journal": m["journal"], "go_rss_mb": m["go_rss_mb"]}
            cpu_rows.append(row)
            print("  workers=%-2d  %.3fs  %.1f jobs/s  %.0f MB FNV/s  GoRSS %s→%sMB  hash ✓%s"
                  % (w, m["sec"], 200 / m["sec"], mb_per_sec, m["go_rss_mb"][0], m["go_rss_mb"][1], expected), flush=True)
        report["scenarios"]["cpu_saturation"] = cpu_rows

        # ---------------- 3) 大 fan-out / fan-in + 选择性重算 ----------------
        print("\n=== 3) 大 DAG：plan → 500 个 Go 作业 → join，workers=32；改 1 个作业后重跑 ===", flush=True)
        n = 500
        join_calls = []

        def join_fn(payload):
            join_calls.append(1)
            return {"n": len(payload.get("prior") or {})}

        def build_fanout(changed):
            steps = [Step("plan", lambda p: {"n": n}, needs=[])]
            steps += [Step("g%03d" % i, None, needs=["plan"],
                           job={"kind": "sleep", "ms": (3 if (changed and i == 250) else 2)})
                      for i in range(n)]
            steps.append(Step("join", join_fn, needs=["g%03d" % i for i in range(n)]))
            return steps

        wd = work / "fanout"
        with GoScheduler(go, cpp_bin=cpp, workers=32) as sched:
            r1 = Runner(build_fanout(False), wd, scheduler=sched, max_workers=32, fsync=False)
            t0 = time.perf_counter()
            st1 = r1.run()
            dt1 = time.perf_counter() - t0
            sub1 = sched.submitted
            r2 = Runner(build_fanout(True), wd, scheduler=sched, max_workers=32, fsync=False)
            t0 = time.perf_counter()
            st2 = r2.run()
            dt2 = time.perf_counter() - t0
            sub2 = sched.submitted - sub1
            q, pumps = sched._events.qsize(), pump_thread_count()
        lines = journal_lines(wd)
        ok = (st1.status == "done" and st2.status == "done" and len(st1.steps) == 502
              and r1.result_of("join") == {"n": n} and r2.result_of("join") == {"n": n}
              and sub1 == n and sub2 == 1 and len(join_calls) == 2 and lines == 502
              and q == 0 and pumps == 0)
        check(ok, "fanout: st1=%s st2=%s steps=%d join1=%s join2=%s sub1=%s sub2=%s join_calls=%d lines=%d q=%d pumps=%d"
              % (st1.status, st2.status, len(st1.steps), r1.result_of("join"), r2.result_of("join"),
                 sub1, sub2, len(join_calls), lines, q, pumps))
        report["scenarios"]["fanout_join"] = {
            "fanout": n, "steps": 502, "first_sec": round(dt1, 3), "second_sec": round(dt2, 4),
            "submitted_first": sub1, "submitted_after_change": sub2,
            "join_calls": len(join_calls), "journal": lines, "qsize": q, "pumps": pumps}
        print("  首次 %.3fs，提交 %d；改 1 个作业后 %.3fs，仅重新提交 %d 个；join 重算 %d 次；journal=%d"
              % (dt1, sub1, dt2, sub2, len(join_calls), lines), flush=True)

        # ---------------- 4) 超时风暴 + 恢复 ----------------
        print("\n=== 4) 超时风暴 + 恢复：24 个 C++ primes(80M)，超时 40ms，workers=8 ===", flush=True)
        tcpp, tname = unique_cpp("to")
        try:
            steps = [Step("p%02d" % i, None, needs=[], retries=0,
                          job={"kind": "cpp", "mode": "primes", "n": 80000000}) for i in range(24)]
            wd = work / "timeout"
            sched = GoScheduler(go, cpp_bin=tcpp, workers=8, job_timeout_ms=40)
            r = Runner(steps, wd, scheduler=sched, max_workers=8, fsync=False)
            t0 = time.perf_counter()
            st = r.run()
            dt1 = time.perf_counter() - t0
            sub1 = sched.submitted
            err1 = st.error
            sched.close()
            time.sleep(0.4)
            lingering = count_image(tname)
            check(st.status == "failed" and "超时" in err1 and sub1 == 8,
                  "timeout storm: status=%s sub=%s error=%s" % (st.status, sub1, err1))
            check(lingering == 0, "timeout storm 后仍有 %s 个 cpu worker 残留" % lingering)

            sched2 = GoScheduler(go, cpp_bin=tcpp, workers=8, job_timeout_ms=60000)
            r2 = Runner(steps, wd, scheduler=sched2, max_workers=8, fsync=False)
            t0 = time.perf_counter()
            st2 = r2.run()
            dt2 = time.perf_counter() - t0
            sub2 = sched2.submitted
            sched2.close()
            lines = journal_lines(wd)
            rounds = [r2.result_of("p%02d" % i) for i in range(24)]
            ok = (st2.status == "done" and len(st2.steps) == 24 and sub2 == 24
                  and all(d.get("mode") == "primes" and d.get("count", 0) > 0 for d in rounds)
                  and lines == 24)
            check(ok, "timeout recovery: status=%s steps=%d sub=%d lines=%d" % (st2.status, len(st2.steps), sub2, lines))
            report["scenarios"]["timeout_storm"] = {
                "first_sec": round(dt1, 3), "first_submitted": sub1, "first_error": err1,
                "lingering_after_0_4s": lingering, "recover_sec": round(dt2, 3),
                "recover_submitted": sub2, "final_steps": len(st2.steps), "journal": lines}
            print("  首次：%.3fs status=%s 提交=%d 错误=%r；0.4s 后残留=%s"
                  % (dt1, st.status, sub1, err1, lingering), flush=True)
            print("  恢复：%.3fs status=%s 提交=%d steps=%d journal=%d"
                  % (dt2, st2.status, sub2, len(st2.steps), lines), flush=True)
        finally:
            wait_image_gone(tname, 5.0)

        # ---------------- 5) 长作业 ----------------
        print("\n=== 5) 长作业：16 个 C++ hash(50M×10)，workers=8 ===", flush=True)
        expected_long = cpp_direct(cpp, "hash", 50000000, 10)["hash"]
        jobs = [{"kind": "cpp", "mode": "hash", "size": 50000000, "rounds": 10}] * 16
        m = run_jobs(go, cpp, jobs, 8, work / "long")
        hashes_ok = all(d.get("hash") == expected_long for d in m["data"] if isinstance(d, dict))
        ok = (m["status"] == "done" and m["steps"] == 16 and m["submitted"] == 16
              and hashes_ok and m["journal"] == 16 and m["qsize"] == 0 and m["pumps"] == 0)
        check(ok, "long jobs: status=%s steps=%d submitted=%d hashes_ok=%s lines=%d q=%d pumps=%d"
              % (m["status"], m["steps"], m["submitted"], hashes_ok, m["journal"], m["qsize"], m["pumps"]))
        report["scenarios"]["long_jobs"] = {
            "jobs": 16, "workers": 8, "sec": m["sec"], "submitted": m["submitted"],
            "go_rss_mb": m["go_rss_mb"], "hash": expected_long}
        print("  %.3fs  submitted=%d  GoRSS %s→%sMB  hash ✓%s"
              % (m["sec"], m["submitted"], m["go_rss_mb"][0], m["go_rss_mb"][1], expected_long), flush=True)

        # ---------------- 6) 混合 DAG 饱和 ----------------
        print("\n=== 6) 混合 DAG：6 Python(50ms) + 300 Go sleep(2ms) + 100 C++ hash(0.5M×5) → join，workers=32 ===", flush=True)
        expected_mix = cpp_direct(cpp, "hash", 500000, 5)["hash"]

        def py_step(i):
            def fn(payload):
                time.sleep(0.05)
                return {"py": i}
            return fn

        jobs_names = []
        steps = []
        for i in range(6):
            nm = "py%d" % i
            jobs_names.append(nm)
            steps.append(Step(nm, py_step(i), needs=[]))
        for i in range(300):
            nm = "s%03d" % i
            jobs_names.append(nm)
            steps.append(Step(nm, None, needs=[], job={"kind": "sleep", "ms": 2}))
        for i in range(100):
            nm = "c%03d" % i
            jobs_names.append(nm)
            steps.append(Step(nm, None, needs=[], job={"kind": "cpp", "mode": "hash", "size": 500000, "rounds": 5}))

        def mix_join(payload):
            prior = payload["prior"]
            hashes = [v.get("hash") for v in prior.values() if isinstance(v, dict) and "hash" in v]
            return {"prior": len(prior), "hashes": len(hashes),
                    "all_hash_ok": all(h == expected_mix for h in hashes)}

        steps.append(Step("join", mix_join, needs=jobs_names))
        wd = work / "mixed"
        with GoScheduler(go, cpp_bin=cpp, workers=32) as sched:
            r = Runner(steps, wd, scheduler=sched, max_workers=32, fsync=False)
            t0 = time.perf_counter()
            st = r.run()
            dt = time.perf_counter() - t0
            submitted = sched.submitted
            q, pumps = sched._events.qsize(), pump_thread_count()
        join_data = r.result_of("join")
        lines = journal_lines(wd)
        ok = (st.status == "done" and len(steps) == 407 and submitted == 400
              and join_data == {"prior": 406, "hashes": 100, "all_hash_ok": True}
              and lines == 407 and q == 0 and pumps == 0)
        check(ok, "mixed DAG: status=%s steps=%d submitted=%d join=%s lines=%d q=%d pumps=%d"
              % (st.status, len(steps), submitted, join_data, lines, q, pumps))
        report["scenarios"]["mixed_dag"] = {
            "steps": 407, "python_steps": 6, "go_sleep": 300, "cpp_hash": 100,
            "workers": 32, "sec": round(dt, 3), "submitted": submitted,
            "join": join_data, "journal": lines}
        print("  %.3fs  steps=%d submitted=%d  join=%s  journal=%d"
              % (dt, len(steps), submitted, join_data, lines), flush=True)

        # ---------------- 7) 调度器复用 / 泄漏 ----------------
        print("\n=== 7) 复用与泄漏：同一 GoScheduler 连续 100 轮 × 100 个 sleep(0) 作业，workers=16 ===", flush=True)
        base_threads = len(threading.enumerate())
        sched = GoScheduler(go, cpp_bin=cpp, workers=16)
        rss_start = rss_mb(sched._proc.pid)
        reuse_times, rss_points, bad = [], [], []
        for i in range(100):
            steps = [Step("j%03d" % j, None, needs=[], job={"kind": "sleep", "ms": 0}) for j in range(100)]
            r = Runner(steps, work / ("reuse_%02d" % i), scheduler=sched, max_workers=16, fsync=False)
            t0 = time.perf_counter()
            st = r.run()
            reuse_times.append(time.perf_counter() - t0)
            if st.status != "done":
                bad.append("round %d status=%s" % (i, st.status))
            if sched._events.qsize() != 0 or pump_thread_count() != 0:
                bad.append("round %d q=%d pumps=%d" % (i, sched._events.qsize(), pump_thread_count()))
            if i % 10 == 0 or i == 99:
                rss_points.append([i, rss_mb(sched._proc.pid)])
        submitted = sched.submitted
        alive_threads = len(threading.enumerate())
        go_threads_alive = go_thread_count()
        sched.close()
        time.sleep(0.1)
        after_threads = len(threading.enumerate())
        go_threads_after = go_thread_count()
        check(not bad, "reuse leaks: " + "; ".join(bad[:5]))
        check(submitted == 10000, "reuse submitted=%d != 10000" % submitted)
        check(go_threads_after == 0 and after_threads == base_threads,
              "reuse threads: base=%d alive=%d go_alive=%d after_close=%d go_after=%d"
              % (base_threads, alive_threads, go_threads_alive, after_threads, go_threads_after))
        report["scenarios"]["reuse_leak"] = {
            "rounds": 100, "jobs_per_round": 100, "submitted": submitted,
            "median_ms": round(statistics.median(reuse_times) * 1000, 2),
            "first_ms": round(reuse_times[0] * 1000, 2),
            "last_ms": round(reuse_times[-1] * 1000, 2),
            "go_rss_points_mb": rss_points, "threads_base": base_threads,
            "threads_alive": alive_threads, "go_threads_alive": go_threads_alive,
            "threads_after_close": after_threads, "go_threads_after_close": go_threads_after}
        print("  100 轮完成，提交=%d；每轮中位 %.2fms（首 %.2f / 末 %.2f）"
              % (submitted, statistics.median(reuse_times) * 1000, reuse_times[0] * 1000, reuse_times[-1] * 1000), flush=True)
        print("  Go RSS 轨迹 %s；线程：base=%d 运行中=%d（Go 线程 %d）关闭后=%d（Go 线程 %d）"
              % (rss_points, base_threads, alive_threads, go_threads_alive, after_threads, go_threads_after), flush=True)

        # ---------------- 8) kill Go 中途 ----------------
        print("\n=== 8) kill Go 中途：16 workers，64 个 C++ hash(50M×10) 长作业 ===", flush=True)
        kcpp, kname = unique_cpp("kg")
        try:
            steps = [Step("k%03d" % i, None, needs=[], retries=0,
                          job={"kind": "cpp", "mode": "hash", "size": 50000000, "rounds": 10})
                     for i in range(64)]
            sched = GoScheduler(go, cpp_bin=kcpp, workers=16)
            r = Runner(steps, work / "killgo", scheduler=sched, max_workers=16, fsync=False)
            box = {}

            def run_kill():
                t0 = time.perf_counter()
                st = r.run()
                box["st"] = st
                box["dt"] = time.perf_counter() - t0

            th = threading.Thread(target=run_kill, name="killgo-runner")
            th.start()
            time.sleep(0.25)
            sched._proc.kill()
            th.join(10)
            alive = th.is_alive()
            orphan_early = count_image(kname) or 0
            time.sleep(1.5)
            orphan_late = count_image(kname) or 0
            sched.close()
            st = box.get("st")
            ok = (not alive and st is not None and st.status == "failed"
                  and "Go 调度器意外退出" in (st.error or "") and orphan_late == 0)
            check(ok, "kill Go: thread_alive=%s status=%s error=%s orphans early=%s late=%s"
                  % (alive, st.status if st else None, st.error if st else None, orphan_early, orphan_late))
            report["scenarios"]["kill_go"] = {
                "sec": round(box.get("dt", -1), 3), "status": st.status if st else None,
                "error": st.error if st else None, "orphan_early": orphan_early,
                "orphan_after_1_5s": orphan_late,
                "note": "强杀 Go 时在跑 C++ 子进程会跑完自然结束（孤儿），不会自动回收"}
            print("  返回 %s（%.2fs）error=%r；强杀时在跑 C++ 残留=%d，1.5s 后残留=%d"
                  % (st.status if st else None, box.get("dt", -1),
                     st.error if st else None, orphan_early, orphan_late), flush=True)
        finally:
            wait_image_gone(kname, 5.0)

        # ---------------- 9) 超额提交 / 背压 ----------------
        print("\n=== 9) 超额提交：Go 池 workers=4，Runner max_workers=1500，1300 个 sleep(2ms) 作业 ===", flush=True)
        steps = [Step("b%04d" % i, None, needs=[], job={"kind": "sleep", "ms": 2}) for i in range(1300)]
        wd = work / "backpressure"
        with GoScheduler(go, cpp_bin=cpp, workers=4) as sched:
            r = Runner(steps, wd, scheduler=sched, max_workers=1500, fsync=False)
            t0 = time.perf_counter()
            st = r.run()
            dt = time.perf_counter() - t0
            submitted, q, pumps = sched.submitted, sched._events.qsize(), pump_thread_count()
        lines = journal_lines(wd)
        ok = (st.status == "done" and len(st.steps) == 1300 and submitted == 1300
              and lines == 1300 and q == 0 and pumps == 0)
        check(ok, "backpressure: status=%s steps=%d submitted=%d lines=%d q=%d pumps=%d"
              % (st.status, len(st.steps), submitted, lines, q, pumps))
        report["scenarios"]["backpressure"] = {
            "go_workers": 4, "runner_max_workers": 1500, "jobs": 1300, "sec": round(dt, 3),
            "submitted": submitted, "journal": lines, "qsize": q, "pumps": pumps}
        print("  %.3fs  steps=%d submitted=%d journal=%d q=%d pump=%d"
              % (dt, len(st.steps), submitted, lines, q, pumps), flush=True)

        # ---------------- 汇总 ----------------
        report["failures"] = failures
        print("\n=== 汇总 ===")
        if failures:
            print("FAILED %d 项：" % len(failures))
            for item in failures:
                print("  -", item)
        else:
            print("全部压力场景通过（状态/计数/哈希/无残留/无泄漏断言）")
        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print("results →", out_path)
        print("JSON:", json.dumps(report, ensure_ascii=False))
        return 0 if not failures else 1
    finally:
        for name in list(locals().get("_cleanup_names", [])):
            wait_image_gone(name, 3.0)
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
