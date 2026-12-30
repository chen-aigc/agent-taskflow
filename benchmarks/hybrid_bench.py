# -*- coding: utf-8 -*-
"""Go 原生并发基准：Python 编排 + Go worker 池固定内置运算（primes / hash / sleep）。

用法：
    python benchmarks/hybrid_bench.py [--repeat 3] [--go-bin PATH]
默认使用 hybrid/bin/ 下已构建的 go_scheduler；缺失时先运行 hybrid/build.ps1 或 hybrid/build.sh。
"""
import argparse
import json
import os
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, Step  # noqa: E402


def run_jobs(go, jobs, workers, workdir):
    steps = [Step("j%03d" % i, None, needs=[], job=job) for i, job in enumerate(jobs)]
    with GoScheduler(go, workers=workers) as sched:
        r = Runner(steps, workdir, scheduler=sched, max_workers=workers, fsync=False)
        t0 = time.perf_counter()
        st = r.run()
        dt = time.perf_counter() - t0
        assert st.status == "done", (st.status, st.error)
        outs = [r.result_of("j%03d" % i) for i in range(len(jobs))]
        submitted = sched.submitted
    return dt, outs, submitted


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    go, repeat = args.go_bin, max(1, args.repeat)
    if not Path(go).is_file():
        print("缺少构建产物，请先运行 hybrid/build.ps1（Windows）或 sh hybrid/build.sh")
        print("  go:", go)
        return 2
    root = Path(tempfile.mkdtemp(prefix="tf_go_bench_"))
    try:
        report = {}

        # ---------- Go 原生 hash：worker 数扩展 ----------
        hash_jobs = [{"kind": "hash", "size": 10000000, "rounds": 10}] * 8
        hash_expected = "e481fdedff14a325"   # 10M×10 FNV-1a 64（已在单测/旧对拍中确认）
        scale = {}
        for w in (1, 2, 4, 8):
            times = []
            for rep in range(repeat):
                dt, outs, submitted = run_jobs(go, hash_jobs, w, root / ("hash_%d_%d" % (w, rep)))
                assert submitted == 8 and all(o["hash"] == hash_expected for o in outs)
                times.append(dt)
            scale[w] = statistics.median(times)
            print("[Go hash 10M×10 ×8] workers=%-2d %.3fs  (%.1f jobs/s, hash ✓ %s)"
                  % (w, scale[w], 8 / scale[w], hash_expected), flush=True)
        report["hash_scale"] = {str(k): v for k, v in scale.items()}

        # ---------- Go 原生 primes：worker 数扩展 ----------
        prime_jobs = [{"kind": "primes", "n": 40000000}] * 4
        prime_expected = 2433654
        pscale = {}
        for w in (1, 2, 4):
            times = []
            for rep in range(repeat):
                dt, outs, submitted = run_jobs(go, prime_jobs, w, root / ("prime_%d_%d" % (w, rep)))
                assert submitted == 4 and all(o["count"] == prime_expected for o in outs)
                times.append(dt)
            pscale[w] = statistics.median(times)
            print("[Go primes 40M ×4] workers=%-2d %.3fs  (%.2f× vs 1 worker, count ✓ %d)"
                  % (w, pscale[w], pscale[1] / pscale[w], prime_expected), flush=True)
        report["primes_scale"] = {str(k): v for k, v in pscale.items()}

        # ---------- 混合 DAG：plan → 4 primes(20M) + 4 hash(10M×5) → join ----------
        def plan(payload):
            return {"n": 8}

        def join(payload):
            prior = payload["prior"]
            hashes = sorted({v.get("hash") for v in prior.values() if "hash" in v})
            return {"jobs": len(prior),
                    "primes": sum(1 for v in prior.values() if v.get("mode") == "primes"),
                    "hash_unique": hashes,
                    "hash_bytes": sum(v.get("bytes", 0) for v in prior.values() if "hash" in v)}

        steps = [Step("plan", plan, needs=[])]
        steps += [Step("p%d" % i, None, needs=["plan"], job={"kind": "primes", "n": 20000000})
                  for i in range(4)]
        steps += [Step("h%d" % i, None, needs=["plan"],
                       job={"kind": "hash", "size": 10000000, "rounds": 5}) for i in range(4)]
        steps.append(Step("join", join, needs=["p0", "p1", "p2", "p3", "h0", "h1", "h2", "h3"]))
        mix_times, mix_out = [], None
        for rep in range(repeat):
            with GoScheduler(go, workers=8) as sched:
                r = Runner(steps, root / ("mixed_%d" % rep), scheduler=sched, max_workers=8,
                           fsync=False)
                t0 = time.perf_counter()
                st = r.run()
                mix_times.append(time.perf_counter() - t0)
                assert st.status == "done", st.error
                assert sched.submitted == 8
                mix_out = r.result_of("join")
                assert mix_out["jobs"] == 8 and mix_out["primes"] == 4 and mix_out["hash_bytes"] == 4 * 50000000
                for i in range(4):
                    assert r.result_of("p%d" % i)["count"] == 1270607
        mt = statistics.median(mix_times)
        report["mixed_dag"] = {"sec": mt, "result": mix_out}
        print("[混合 DAG plan→4 primes(20M)+4 hash(10M×5)→join] %.3fs  join=%s"
              % (mt, mix_out), flush=True)

        # ---------- 幂等复跑 ----------
        rerun_times, submitted_last = [], None
        for rep in range(repeat):
            with GoScheduler(go, workers=8) as sched:
                r = Runner(
                    [Step("j%03d" % i, None, needs=[], job=job) for i, job in enumerate(hash_jobs)],
                    root / ("rerun_%d" % rep), scheduler=sched, max_workers=8, fsync=False)
                r.run()                       # 先建好任务
                before = sched.submitted
                t0 = time.perf_counter()
                st = r.run()                  # 复跑
                rerun_times.append(time.perf_counter() - t0)
                submitted_last = sched.submitted - before
                assert st.status == "done"
                assert submitted_last == 0
        rt = statistics.median(rerun_times)
        report["rerun"] = {"sec": rt, "submitted": submitted_last}
        print("[幂等复跑 8 个 hash 作业] %.4fs  Go 提交次数（本次复跑）=%d"
              % (rt, submitted_last), flush=True)

        # ---------- 编排开销 ----------
        def noop(payload):
            return {"ok": True}

        go_noop = [Step("z%03d" % i, None, needs=[], job={"kind": "sleep", "ms": 0})
                   for i in range(200)]
        py_noop = [Step("z%03d" % i, noop, needs=[]) for i in range(200)]
        go_times, py_times = [], []
        for rep in range(repeat):
            with GoScheduler(go, workers=8) as sched:
                t0 = time.perf_counter()
                st = Runner(go_noop, root / ("noop_go_%d" % rep), scheduler=sched,
                            max_workers=8, fsync=False).run()
                go_times.append(time.perf_counter() - t0)
                assert st.status == "done"
            t0 = time.perf_counter()
            st = Runner(py_noop, root / ("noop_py_%d" % rep), max_workers=8, fsync=False).run()
            py_times.append(time.perf_counter() - t0)
            assert st.status == "done"
        gt, pt = statistics.median(go_times), statistics.median(py_times)
        report["overhead"] = {"go_200_sleep0": gt, "py_200_noop": pt}
        print("[编排开销] 200 个 Go sleep(0) 作业=%.3fs (%.2fms/个)  vs  200 个 Python 空步骤=%.3fs (%.2fms/个)"
              % (gt, gt / 200 * 1000, pt, pt / 200 * 1000), flush=True)

        print("\nJSON:", json.dumps(report, ensure_ascii=False))
        return 0
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
