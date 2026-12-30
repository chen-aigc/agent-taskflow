# -*- coding: utf-8 -*-
"""混血架构基准：Python 编排 + Go 并发执行池 + C++ CPU worker。

对比三种跑法（同一台机器、同一批 C++ 重活）：
    A. Python 顺序逐个 subprocess 调 C++（上限=串行）
    B. Python ThreadPoolExecutor 并发调 C++（Python 自己当调度器）
    C. taskflow 混血：Python 编排 → Go 常驻 worker 池 → C++ 子进程（本分支新增）

用法：
    python benchmarks/hybrid_bench.py [--repeat 3]
默认使用 hybrid/bin/ 下已构建的二进制；缺失时先运行 hybrid/build.ps1（Windows）或 hybrid/build.sh。
"""
import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, Step  # noqa: E402


def _median(values):
    return statistics.median(values)


def run_direct_seq(cpp, args_list):
    t0 = time.perf_counter()
    outs = []
    for args in args_list:
        r = subprocess.run([cpp] + args, capture_output=True, text=True, check=True)
        outs.append(json.loads(r.stdout))
    return time.perf_counter() - t0, outs


def run_direct_threads(cpp, args_list, workers):
    def one(args):
        r = subprocess.run([cpp] + args, capture_output=True, text=True, check=True)
        return json.loads(r.stdout)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        outs = list(pool.map(one, args_list))
    return time.perf_counter() - t0, outs


def run_hybrid_jobs(go, cpp, jobs, workers, workdir):
    steps = [Step("j%02d" % i, None, needs=[], job=job) for i, job in enumerate(jobs)]
    with GoScheduler(go, cpp_bin=cpp, workers=workers) as sched:
        r = Runner(steps, workdir, scheduler=sched, max_workers=workers, fsync=False)
        t0 = time.perf_counter()
        st = r.run()
        dt = time.perf_counter() - t0
        assert st.status == "done", (st.status, st.error)
        outs = [r.result_of("j%02d" % i) for i in range(len(jobs))]
    return dt, outs, sched.submitted


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--cpp", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--go", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    cpp, go, repeat = args.cpp, args.go, max(1, args.repeat)
    if not (Path(cpp).is_file() and Path(go).is_file()):
        print("缺少构建产物，请先运行 hybrid/build.ps1（Windows）或 hybrid/build.sh")
        print("  cpp:", cpp)
        print("  go :", go)
        return 2

    root = Path(tempfile.mkdtemp(prefix="tf_hybrid_bench_"))
    try:
        report = {}

        # ---------- A/B/C：C++ 重活 ----------
        scenarios = [
            ("C++ primes 40M ×4", [["primes", "40000000"]] * 4,
             [{"kind": "cpp", "mode": "primes", "n": 40000000}] * 4, "count"),
            ("C++ hash 10M×10 ×8", [["hash", "10000000", "10"]] * 8,
             [{"kind": "cpp", "mode": "hash", "size": 10000000, "rounds": 10}] * 8, "hash"),
        ]
        for si, (label, args_list, jobs, check_key) in enumerate(scenarios):
            n = len(args_list)
            seq_t, thr_t, hyb_t = [], [], []
            ref = None
            for rep in range(repeat):
                dt, outs = run_direct_seq(cpp, args_list)
                seq_t.append(dt)
                if ref is None:
                    ref = [o[check_key] for o in outs]
                assert [o[check_key] for o in outs] == ref
                dt, outs = run_direct_threads(cpp, args_list, n)
                thr_t.append(dt)
                assert [o[check_key] for o in outs] == ref
                dt, outs, submitted = run_hybrid_jobs(
                    go, cpp, jobs, n, root / ("abc_%d_%d" % (si, rep)))
                hyb_t.append(dt)
                assert submitted == n
                assert [o[check_key] for o in outs] == ref
            s, th, hy = _median(seq_t), _median(thr_t), _median(hyb_t)
            report[label] = {"seq": s, "py_threads": th, "hybrid": hy, "check": ref[0]}
            print("[%s] direct_seq=%.3fs  py_threads=%.3fs  hybrid(Go workers=%d)=%.3fs  "
                  "加速: vs_seq %.2fx, vs_py_threads %.2fx  ✓%s=%s"
                  % (label, s, th, n, hy, s / hy, th / hy, check_key, ref[0]))
            if si == 1:
                hash_workdir = root / ("abc_%d_%d" % (si, repeat - 1))
                hybrid_hash_jobs = jobs

        # ---------- Go 原生 CPU：worker 数扩展 ----------
        go_jobs = [{"kind": "go", "op": "hash", "size": 10000000, "rounds": 10}] * 8
        go_ref = run_direct_seq(cpp, [["hash", "10000000", "10"]])[1][0]["hash"]
        scale = {}
        for w in (1, 2, 4, 8):
            times = []
            for rep in range(repeat):
                dt, outs, submitted = run_hybrid_jobs(
                    go, cpp, go_jobs, w, root / ("go_%d_%d" % (w, rep)))
                assert submitted == 8 and all(o["hash"] == go_ref for o in outs)
                times.append(dt)
            scale[w] = _median(times)
            print("[Go 原生 hash 10M×10 ×8] workers=%-2d %.3fs  (与 C++ 结果一致 ✓ %s)"
                  % (w, scale[w], go_ref))
        report["go_native_scale"] = {str(k): v for k, v in scale.items()}

        # ---------- 混合 DAG：Python plan → 4 C++ + 4 Go 并发 → Python join ----------
        def plan(payload):
            return {"n": 8}

        def join(payload):
            prior = payload["prior"]
            return {"jobs": len(prior),
                    "cpp_primes": sum(1 for v in prior.values() if v.get("mode") == "primes"),
                    "hashes": sorted({v.get("hash") for v in prior.values() if "hash" in v})}

        steps = [Step("plan", plan, needs=[])]
        steps += [Step("cpp%d" % i, None, needs=["plan"],
                       job={"kind": "cpp", "mode": "primes", "n": 20000000}) for i in range(4)]
        steps += [Step("go%d" % i, None, needs=["plan"],
                       job={"kind": "go", "op": "hash", "size": 10000000, "rounds": 5})
                  for i in range(4)]
        steps.append(Step("join", join, needs=["cpp0", "cpp1", "cpp2", "cpp3",
                                              "go0", "go1", "go2", "go3"]))
        mix_times = []
        mix_out = None
        for rep in range(repeat):
            with GoScheduler(go, cpp_bin=cpp, workers=8) as sched:
                r = Runner(steps, root / ("mixed_%d" % rep), scheduler=sched, max_workers=8,
                           fsync=False)
                t0 = time.perf_counter()
                st = r.run()
                mix_times.append(time.perf_counter() - t0)
                assert st.status == "done", st.error
                mix_out = r.result_of("join")
                assert sched.submitted == 8
        mt = _median(mix_times)
        report["mixed_dag"] = {"sec": mt, "result": mix_out}
        print("[混合 DAG plan→4 C++ primes(20M)+4 Go hash→join] %.3fs  join=%s"
              % (mt, mix_out))

        # ---------- 幂等复跑（已完成任务重跑：一次都不再调 Go/C++） ----------
        rerun_times = []
        submitted_last = None
        for rep in range(repeat):
            with GoScheduler(go, cpp_bin=cpp, workers=8) as sched:
                r = Runner(
                    [Step("j%02d" % i, None, needs=[], job=job)
                     for i, job in enumerate(hybrid_hash_jobs)],
                    hash_workdir, scheduler=sched, max_workers=8, fsync=False)
                t0 = time.perf_counter()
                st = r.run()
                rerun_times.append(time.perf_counter() - t0)
                submitted_last = sched.submitted
                assert st.status == "done"
        rt = _median(rerun_times)
        report["rerun"] = {"sec": rt, "submitted": submitted_last}
        print("[幂等复跑 8 步已完成任务] %.4fs  Go 提交次数=%d  ✓不再执行" % (rt, submitted_last))

        # ---------- 编排开销：200 个空作业 vs 200 个 Python 空步骤 ----------
        def noop(payload):
            return {"ok": True}

        go_noop = [Step("z%03d" % i, None, needs=[], job={"kind": "sleep", "ms": 0})
                   for i in range(200)]
        py_noop = [Step("z%03d" % i, noop, needs=[]) for i in range(200)]
        go_times, py_times = [], []
        for rep in range(repeat):
            with GoScheduler(go, cpp_bin=cpp, workers=8) as sched:
                t0 = time.perf_counter()
                st = Runner(go_noop, root / ("noop_go_%d" % rep), scheduler=sched,
                            max_workers=8, fsync=False).run()
                go_times.append(time.perf_counter() - t0)
                assert st.status == "done"
            t0 = time.perf_counter()
            st = Runner(py_noop, root / ("noop_py_%d" % rep), max_workers=8,
                        fsync=False).run()
            py_times.append(time.perf_counter() - t0)
            assert st.status == "done"
        gt, pt = _median(go_times), _median(py_times)
        report["overhead"] = {"go_200_sleep0": gt, "py_200_noop": pt}
        print("[编排开销] 200 个 Go sleep(0) 作业=%.3fs (%.2fms/个)  vs  "
              "200 个 Python 空步骤=%.3fs (%.2fms/个)"
              % (gt, gt / 200 * 1000, pt, pt / 200 * 1000))

        print("\nJSON:", json.dumps(report, ensure_ascii=False))
        return 0
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
