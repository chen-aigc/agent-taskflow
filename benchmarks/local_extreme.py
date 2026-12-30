# -*- coding: utf-8 -*-
"""本地极限基准：超大步骤数、深链、宽/深 DAG、混血高吞吐、大结果。

用法：
    python benchmarks/local_extreme.py [--out docs/local_extreme_results.json]
所有场景使用 tempfile 临时工作目录并在结束后清理；Python 步骤返回小 dict，fsync=False。
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "benchmarks"))
from taskflow import GoScheduler, Runner, Step  # noqa: E402
import hybrid_stress as hs  # noqa: E402


def quick(i):
    def fn(payload):
        return {"i": i}
    return fn


def run_py(label, title, steps, workdir, max_workers=1, verify=None):
    rss0 = hs.rss_mb(os.getpid())
    r = Runner(steps, workdir, max_workers=max_workers, fsync=False)
    t0 = time.perf_counter()
    st = r.run()
    dt = time.perf_counter() - t0
    rss1 = hs.rss_mb(os.getpid())
    lines = hs.journal_lines(workdir)
    ok = st.status == "done" and len(st.steps) == len(steps) and lines == len(steps)
    detail = None
    if ok and verify is not None:
        detail = verify(r, st)
        if not detail.get("ok", False):
            ok = False
    row = {"label": label, "title": title, "steps": len(steps), "workers": max_workers,
           "sec": round(dt, 3), "steps_per_sec": round(len(steps) / dt, 0) if dt else 0,
           "journal_lines": lines, "py_rss_mb": [rss0, rss1], "ok": ok, "detail": detail}
    print("[%s] %s: %d steps in %.3fs (%.0f steps/s) lines=%d RSS %.1f→%.1fMB %s"
          % (label, title, len(steps), dt, len(steps) / dt if dt else 0, lines, rss0 or 0, rss1 or 0,
             "✓" if ok else "FAIL"), flush=True)
    return row, st


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="")
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--cpp-bin", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    args = ap.parse_args()
    work = Path(tempfile.mkdtemp(prefix="tf_local_extreme_"))
    rows = []
    failures = []
    try:
        # 1) 100k 独立步骤（顺序路径）
        steps = [Step("s%06d" % i, quick(i), needs=[]) for i in range(100000)]
        row, _ = run_py("10万步", "100,000 独立步骤（max_workers=1）", steps, work / "100k", 1)
        rows.append(row)
        if not row["ok"]:
            failures.append("10万步")

        # 2) 20k 独立步骤（并行调度）
        steps = [Step("s%05d" % i, quick(i), needs=[]) for i in range(20000)]
        row, _ = run_py("2万步并行", "20,000 独立步骤（max_workers=32）", steps, work / "20k", 32)
        rows.append(row)
        if not row["ok"]:
            failures.append("2万步并行")

        # 3) 5k 串行链 needs=[上一个]
        steps = []
        for i in range(5000):
            steps.append(Step("c%04d" % i, quick(i), needs=([] if i == 0 else ["c%04d" % (i - 1)])))
        row, _ = run_py("5千链", "5,000 步串行依赖链（needs=[prev]）", steps, work / "chain", 1)
        rows.append(row)
        if not row["ok"]:
            failures.append("5千链")

        # 4) 20 层 × 50 全连接宽/深 DAG + join（1001 步）
        steps = []
        prev = []
        for layer in range(20):
            names = ["l%02d_%02d" % (layer, j) for j in range(50)]
            for j, nm in enumerate(names):
                steps.append(Step(nm, quick(j), needs=([] if layer == 0 else list(prev))))
            prev = names
        steps.append(Step("join", lambda p: {"n": len(p.get("prior") or {})}, needs=list(prev)))

        def v_dag(r, st):
            return {"ok": r.result_of("join") == {"n": 50}, "join": r.result_of("join")}
        row, _ = run_py("20x50 DAG", "20 层×50 全连接 DAG + join（1001 步，max_workers=32）",
                        steps, work / "dag", 32, verify=v_dag)
        rows.append(row)
        if not row["ok"]:
            failures.append("20x50 DAG")

        # 5) 大结果：100 × 1MB（约 100MB journal）
        pad = "x" * (1024 * 1024)
        steps = [Step("big%03d" % i, (lambda i=i: (lambda p: {"i": i, "pad": pad}))(), needs=[]) for i in range(100)]
        row, _ = run_py("100x1MB", "100 步 × 1MB 结果（约 100MB journal，max_workers=1）",
                        steps, work / "big", 1)
        rows.append(row)
        if not row["ok"]:
            failures.append("100x1MB")

        # 6) 混血：20,000 个 Go sleep(0) 作业，workers=64
        if Path(args.go_bin).is_file() and Path(args.cpp_bin).is_file():
            steps = [Step("g%05d" % i, None, needs=[], job={"kind": "sleep", "ms": 0}) for i in range(20000)]
            wd = work / "go20k"
            with GoScheduler(args.go_bin, cpp_bin=args.cpp_bin, workers=64) as sched:
                rss0 = hs.rss_mb(sched._proc.pid)
                r = Runner(steps, wd, scheduler=sched, max_workers=64, fsync=False)
                t0 = time.perf_counter()
                st = r.run()
                dt = time.perf_counter() - t0
                rss1 = hs.rss_mb(sched._proc.pid)
                submitted, q, pumps = sched.submitted, sched._events.qsize(), hs.pump_thread_count()
            lines = hs.journal_lines(wd)
            ok = (st.status == "done" and len(st.steps) == 20000 and lines == 20000
                  and submitted == 20000 and q == 0 and pumps == 0)
            row = {"label": "Go 2万作业", "title": "20,000 个 Go sleep(0) 作业（workers=64）",
                   "sec": round(dt, 3), "jobs_per_sec": round(20000 / dt, 0), "journal_lines": lines,
                   "go_rss_mb": [rss0, rss1], "submitted": submitted, "ok": ok}
            rows.append(row)
            print("[Go 2万作业] %s: %.3fs (%.0f jobs/s) submitted=%d lines=%d GoRSS %.1f→%.1fMB %s"
                  % (row["title"], dt, 20000 / dt, submitted, lines, rss0 or 0, rss1 or 0, "✓" if ok else "FAIL"),
                  flush=True)
            if not ok:
                failures.append("Go 2万作业")

            # 7) 混血：1000 个 C++ hash(200k×2)，workers=32
            expected = json.loads(__import__("subprocess").run(
                [args.cpp_bin, "hash", "200000", "2"], capture_output=True, text=True, check=True).stdout)["hash"]
            steps = [Step("c%04d" % i, None, needs=[],
                          job={"kind": "cpp", "mode": "hash", "size": 200000, "rounds": 2}) for i in range(1000)]
            wd = work / "cpp1k"
            with GoScheduler(args.go_bin, cpp_bin=args.cpp_bin, workers=32) as sched:
                rss0 = hs.rss_mb(sched._proc.pid)
                r = Runner(steps, wd, scheduler=sched, max_workers=32, fsync=False)
                t0 = time.perf_counter()
                st = r.run()
                dt = time.perf_counter() - t0
                rss1 = hs.rss_mb(sched._proc.pid)
                submitted, q, pumps = sched.submitted, sched._events.qsize(), hs.pump_thread_count()
            hashes_ok = all(r.result_of("c%04d" % i).get("hash") == expected for i in range(1000))
            lines = hs.journal_lines(wd)
            ok = (st.status == "done" and len(st.steps) == 1000 and lines == 1000
                  and submitted == 1000 and q == 0 and pumps == 0 and hashes_ok)
            row = {"label": "C++ 1000作业", "title": "1,000 个 C++ hash(200k×2) 作业（workers=32）",
                   "sec": round(dt, 3), "jobs_per_sec": round(1000 / dt, 1), "journal_lines": lines,
                   "go_rss_mb": [rss0, rss1], "submitted": submitted, "hash_ok": hashes_ok, "ok": ok}
            rows.append(row)
            print("[C++ 1000作业] %s: %.3fs (%.1f jobs/s) submitted=%d lines=%d GoRSS %.1f→%.1fMB hash=%s %s"
                  % (row["title"], dt, 1000 / dt, submitted, lines, rss0 or 0, rss1 or 0, expected,
                     "✓" if ok else "FAIL"), flush=True)
            if not ok:
                failures.append("C++ 1000作业")
        else:
            print("跳过混血基准（缺少 hybrid/bin 构建产物）", flush=True)

        result = {"env": {"os": os.name, "cpu_count": os.cpu_count(), "python": sys.version.split()[0]},
                  "rows": rows, "failures": failures}
        print("\n=== summary ===")
        print("cases=%d failures=%d" % (len(rows), len(failures)))
        if failures:
            print("FAILURES:", failures)
        if args.out:
            p = Path(args.out)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
            print("results →", p)
        return 0 if not failures else 1
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
