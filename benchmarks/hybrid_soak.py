# -*- coding: utf-8 -*-
"""混血持续浸泡（soak）：带业务形态的混合 DAG 循环，采样 RSS/线程/队列，定期注入故障。

每个普通周期（fresh workdir，共享 cache）：
    Python 步骤 py_a / py_flaky(重试) / cached(cache=True)
    + 10×Go sleep + 3×Go hash + 2×C++ hash + 1×C++ primes（共 16 个外部作业）
    + Python join（校验所有结果/哈希/素数计数/重试次数）
    部分周期带 gate 步骤：首次运行 WAITING → approve() → 继续完成。
部分周期注入：
    chaos：跑到一半 kill Go 进程，期望 Runner failed；换新 Go 调度器重跑同 workdir 恢复 done。
    restart：关闭并重建 Go 调度器（正常 shutdown）。
输出：周期耗时 p50/p95/max、吞吐、Go/Python RSS 曲线、线程数、缓存命中、重试、故障恢复次数、
      事件队列/pump 线程/哈希校验等不变量；任何不变量失败退出码非 0。

用法：
    python benchmarks/hybrid_soak.py --minutes 20 --workers 8 --out docs/hybrid_soak_results.json
"""
import argparse
import json
import os
import random
import shutil
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "benchmarks"))
from taskflow import GoScheduler, Runner, Step, StepResult, WAITING  # noqa: E402
import hybrid_stress as hs  # noqa: E402  （复用 rss_mb / journal_lines / pump_thread_count）

N_SLEEP, N_GO, N_CPPH = 10, 3, 2
N_JOBS = N_SLEEP + N_GO + N_CPPH + 1          # +1 个 C++ primes
SLEEP_MS = [0, 0, 1, 2]


def cpp_direct(cpp, *args):
    import subprocess
    r = subprocess.run([cpp] + [str(a) for a in args], capture_output=True, text=True, check=True)
    return json.loads(r.stdout)


def build_steps(cycle, rng, with_gate, chaos=False, workers=8):
    gate_name = "gate" if with_gate else None
    gate_dep = [gate_name] if gate_name else []
    jobs = []
    if chaos:
        jobs = [Step("ch_%02d" % i, None, needs=[], job={"kind": "sleep", "ms": 200}) for i in range(12)]
        return jobs, {"expected_steps": 12, "jobs": 12}

    names = []
    steps = []
    if with_gate:
        def gate_fn(payload):
            if not payload.get("approved"):
                return WAITING
            return StepResult(data={"approved": True, "note": payload.get("note")})

        steps.append(Step("gate", gate_fn, needs=[]))

    def py_a(payload):
        return StepResult(data={"cycle": cycle})

    flaky_state = {"calls": 0}

    def flaky(payload):
        flaky_state["calls"] += 1
        if flaky_state["calls"] == 1:
            raise RuntimeError("soak flaky first attempt")
        return StepResult(data={"attempt": flaky_state["calls"]})

    def cached(payload):
        return StepResult(data={"v": 42})

    steps.append(Step("py_a", py_a, needs=gate_dep))
    names.append("py_a")
    steps.append(Step("py_flaky", flaky, needs=gate_dep, retries=2))
    names.append("py_flaky")
    # cached 不依赖 gate：key 只含 step+context，第一个周期执行后跨周期命中缓存
    steps.append(Step("cached", cached, needs=[], cache=True))
    names.append("cached")

    for i in range(N_SLEEP):
        nm = "sleep_%02d" % i
        steps.append(Step(nm, None, needs=gate_dep, job={"kind": "sleep", "ms": rng.choice(SLEEP_MS)}))
        names.append(nm)
    for i in range(N_GO):
        nm = "go_%02d" % i
        steps.append(Step(nm, None, needs=gate_dep,
                          job={"kind": "go", "op": "hash", "size": 200000, "rounds": 2}))
        names.append(nm)
    for i in range(N_CPPH):
        nm = "cpph_%02d" % i
        steps.append(Step(nm, None, needs=gate_dep,
                          job={"kind": "cpp", "mode": "hash", "size": 500000, "rounds": 2}))
        names.append(nm)
    steps.append(Step("cppp_00", None, needs=gate_dep,
                      job={"kind": "cpp", "mode": "primes", "n": 1000000}))
    names.append("cppp_00")

    expected = EXPECTED

    def join(payload):
        prior = payload["prior"]
        for i in range(N_SLEEP):
            v = prior.get("sleep_%02d" % i)
            if not isinstance(v, dict) or v.get("op") != "sleep":
                raise RuntimeError("sleep_%02d bad data: %r" % (i, v))
        for i in range(N_GO):
            v = prior.get("go_%02d" % i)
            if not isinstance(v, dict) or v.get("hash") != expected["hash_go"]:
                raise RuntimeError("go hash %d mismatch: %r" % (i, v))
        for i in range(N_CPPH):
            v = prior.get("cpph_%02d" % i)
            if not isinstance(v, dict) or v.get("hash") != expected["hash_cpp"]:
                raise RuntimeError("cpp hash %d mismatch: %r" % (i, v))
        if (prior.get("cppp_00") or {}).get("count") != expected["primes"]:
            raise RuntimeError("primes mismatch: %r" % (prior.get("cppp_00"),))
        if (prior.get("py_a") or {}).get("cycle") != cycle:
            raise RuntimeError("py_a cycle mismatch")
        if (prior.get("py_flaky") or {}).get("attempt") != 2:
            raise RuntimeError("py_flaky attempts mismatch: %r" % (prior.get("py_flaky"),))
        if (prior.get("cached") or {}).get("v") != 42:
            raise RuntimeError("cached mismatch")
        if with_gate and not (prior.get("gate") or {}).get("approved"):
            raise RuntimeError("gate not approved")
        return StepResult(data={"cycle": cycle, "prior": len(prior), "ok": True})

    steps.append(Step("join", join, needs=names + ([gate_name] if gate_name else [])))
    return steps, {"expected_steps": len(steps), "jobs": N_JOBS, "names": names, "join_name": "join"}


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=20.0)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--seed", type=int, default=20261231)
    ap.add_argument("--out", default="")
    ap.add_argument("--sample-seconds", type=float, default=5.0)
    ap.add_argument("--progress-seconds", type=float, default=15.0)
    ap.add_argument("--gate-every", type=int, default=7, help="每 N 个周期插入一个 WAITING/approve 周期；0 关闭")
    ap.add_argument("--restart-every", type=int, default=0, help="每 N 个周期正常重建 Go 调度器；0 关闭")
    ap.add_argument("--chaos-every", type=int, default=0, help="每 N 个周期注入一次 kill Go + 恢复；0 关闭")
    ap.add_argument("--fsync-every", type=int, default=20, help="每 N 个周期用 fsync=True；0 全用 False")
    ap.add_argument("--no-cleanup", action="store_true", help="保留周期 workdir 便于检查（默认每个周期删除）")
    ap.add_argument("--cpp-bin", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    args = ap.parse_args()
    cpp, go = args.cpp_bin, args.go_bin
    if not (Path(cpp).is_file() and Path(go).is_file()):
        print("缺少构建产物，请先运行 hybrid/build.ps1 或 sh hybrid/build.sh")
        return 2
    cpp = str(Path(cpp).resolve())
    go = str(Path(go).resolve())
    workers = max(1, args.workers)
    rng = random.Random(args.seed)
    root = Path(tempfile.mkdtemp(prefix="tf_hybrid_soak_"))
    cache_dir = str(root / "cache.jsonl")
    failures = []

    def fail(msg):
        failures.append(msg)
        print("  !! FAIL:", msg, flush=True)

    # 期望值（C++/Go 算法对拍）
    expected_go = cpp_direct(cpp, "hash", 200000, 2)["hash"]
    expected_cpp = cpp_direct(cpp, "hash", 500000, 2)["hash"]
    expected_primes = cpp_direct(cpp, "primes", 1000000)["count"]

    # 把期望值注入 join 闭包：build_steps 里 expected 初始为 None，这里通过环境闭包补不行；
    # 改为把期望值挂在模块级（每进程单次运行）。
    global EXPECTED
    EXPECTED = {"hash_go": expected_go, "hash_cpp": expected_cpp, "primes": expected_primes}

    current = {"sched": None}
    sampler_stop = threading.Event()
    samples = []
    sampler_threads = []

    def sampler():
        t0 = time.perf_counter()
        while not sampler_stop.is_set():
            sched = current["sched"]
            go_rss = None
            if sched is not None:
                try:
                    if sched.alive:
                        go_rss = hs.rss_mb(sched._proc.pid)
                except Exception:  # noqa: BLE001
                    go_rss = None
            samples.append({"t": round(time.perf_counter() - t0, 1), "go_rss_mb": go_rss,
                            "py_rss_mb": hs.rss_mb(os.getpid()), "threads": threading.active_count(),
                            "pumps": hs.pump_thread_count()})
            sampler_stop.wait(args.sample_seconds)

    def new_scheduler():
        s = GoScheduler(go, cpp_bin=cpp, workers=workers)
        current["sched"] = s
        return s

    sched = new_scheduler()
    sampler_threads.append(threading.Thread(target=sampler, name="soak-sampler", daemon=True))
    sampler_threads[0].start()

    start = time.perf_counter()
    deadline = start + max(0.0, args.minutes) * 60.0
    cycles = 0
    normal_cycles = waiting_cycles = chaos_cycles = 0
    total_steps = total_jobs = total_submitted = cache_hits = 0
    restarts = 0
    recovered = 0
    cycle_ms = []
    chaos_records = []
    last_progress = start
    t_end = start

    def close_sched(s):
        try:
            s.close()
        except Exception:  # noqa: BLE001
            pass

    try:
        while time.perf_counter() < deadline:
            idx = cycles
            elapsed = time.perf_counter() - start
            if args.progress_seconds > 0 and time.perf_counter() - last_progress >= args.progress_seconds:
                last_progress = time.perf_counter()
                s = current["sched"]
                gr = hs.rss_mb(s._proc.pid) if s is not None and s.alive else None
                print("  [%6.1fs] cycles=%d steps=%d submitted=%d cache_hits=%d restarts=%d go_rss=%sMB py_rss=%sMB threads=%d"
                      % (elapsed, cycles, total_steps, total_submitted, cache_hits, restarts,
                         gr, hs.rss_mb(os.getpid()), threading.active_count()), flush=True)

            # ---------- chaos 周期：kill Go → failed → 新调度器恢复 ----------
            if args.chaos_every > 0 and idx > 0 and idx % args.chaos_every == 0:
                t0 = time.perf_counter()
                wd = root / ("chaos_%06d" % idx)
                steps, meta = build_steps(idx, rng, False, chaos=True)
                before = sched.submitted
                box = {}

                def run_chaos():
                    r = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=False)
                    box["st"] = r.run()

                th = threading.Thread(target=run_chaos, name="soak-chaos", daemon=True)
                th.start()
                # 等到至少提交了一个作业后杀 Go
                wait_until = time.time() + 5
                while time.time() < wait_until and sched.submitted == before:
                    time.sleep(0.01)
                time.sleep(0.08)
                try:
                    sched._proc.kill()
                except Exception as exc:  # noqa: BLE001
                    fail("chaos kill failed: %s" % exc)
                th.join(10)
                st = box.get("st")
                if th.is_alive():
                    fail("chaos cycle %d: Runner thread did not finish" % idx)
                if st is None or st.status != "failed" or "Go 调度器意外退出" not in (st.error or ""):
                    fail("chaos cycle %d: expected failed after kill, got %s %r"
                         % (idx, st.status if st else None, (st.error if st else "")[:160]))
                done_before = sum(1 for e in (st.steps.values() if st else []) if e.get("ok"))
                first_submitted = max(0, sched.submitted - before)
                close_sched(sched)
                time.sleep(0.25)
                sched = new_scheduler()
                restarts += 1
                r2 = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=False)
                st2 = r2.run()
                if st2.status != "done" or len(st2.steps) != meta["expected_steps"]:
                    fail("chaos cycle %d recovery: status=%s steps=%d error=%s"
                         % (idx, st2.status, len(st2.steps), (st2.error or "")[:160]))
                else:
                    recovered += 1
                chaos_cycles += 1
                cycles += 1
                total_steps += len(st2.steps) if st2 else 0
                total_submitted += first_submitted + sched.submitted
                dt = time.perf_counter() - t0
                cycle_ms.append(dt * 1000)
                chaos_records.append({"cycle": idx, "sec": round(dt, 3), "done_before_kill": done_before,
                                      "recovered": st2.status == "done" if st2 else False,
                                      "recovered_steps": len(st2.steps) if st2 else 0})
                print("  chaos cycle %d: killed after %d done; recovery=%s steps=%d (%.2fs)"
                      % (idx, done_before, st2.status if st2 else None, len(st2.steps) if st2 else 0, dt), flush=True)
                if not args.no_cleanup:
                    shutil.rmtree(wd, ignore_errors=True)
                continue

            # ---------- 正常周期 ----------
            if args.restart_every > 0 and idx > 0 and idx % args.restart_every == 0:
                close_sched(sched)
                sched = new_scheduler()
                restarts += 1
            t0 = time.perf_counter()
            with_gate = args.gate_every > 0 and idx > 0 and idx % args.gate_every == 0
            fsync = args.fsync_every > 0 and idx % args.fsync_every == 0
            wd = root / ("cycle_%06d" % idx)
            # 期望值通过模块级 EXPECTED 传入 join；这里先把 build_steps 内的期望换成读取 EXPECTED
            steps, meta = build_steps(idx, rng, with_gate, workers=workers)
            before_sub = sched.submitted
            r = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=fsync, cache_dir=cache_dir)
            st = r.run()
            if with_gate:
                if st.status != "waiting" or st.waiting_step != "gate":
                    fail("gate cycle %d: expected waiting/gate, got %s/%s" % (idx, st.status, st.waiting_step))
                r2 = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=fsync, cache_dir=cache_dir)
                if not r2.approve("soak"):
                    fail("gate cycle %d: approve() returned False" % idx)
                st = r2.run()
                r = r2
                waiting_cycles += 1
            delta = sched.submitted - before_sub
            dt = time.perf_counter() - t0
            cycle_ms.append(dt * 1000)
            normal_cycles += 1
            cycles += 1
            exp_steps = meta["expected_steps"]
            if st.status != "done":
                fail("cycle %d: status=%s error=%r" % (idx, st.status, (st.error or "")[:200]))
            else:
                if len(st.steps) != exp_steps:
                    fail("cycle %d: steps=%d expected=%d" % (idx, len(st.steps), exp_steps))
                jd = r.result_of("join") or {}
                if jd != {"cycle": idx, "prior": exp_steps - 1, "ok": True}:
                    fail("cycle %d: join data=%r" % (idx, jd))
                if st.steps["py_flaky"]["attempts"] != 2:
                    fail("cycle %d: py_flaky attempts=%s expected 2" % (idx, st.steps["py_flaky"]["attempts"]))
                exp_src = "" if idx == 0 else "cache"
                if st.steps["cached"]["source"] != exp_src:
                    fail("cycle %d: cached source=%r expected %r" % (idx, st.steps["cached"]["source"], exp_src))
                if exp_src == "cache":
                    cache_hits += 1
                if delta != meta["jobs"]:
                    fail("cycle %d: submitted delta=%d expected=%d" % (idx, delta, meta["jobs"]))
                lines = hs.journal_lines(wd)
                if lines != exp_steps:
                    fail("cycle %d: journal lines=%d expected=%d" % (idx, lines, exp_steps))
                if sched._events.qsize() != 0 or hs.pump_thread_count() != 0:
                    fail("cycle %d: q=%d pumps=%d after done" % (idx, sched._events.qsize(), hs.pump_thread_count()))
                if with_gate and (st.steps.get("gate") or {}).get("data") != {"approved": True, "note": "soak"}:
                    fail("cycle %d: gate data=%r" % (idx, st.steps.get("gate", {}).get("data")))
            total_steps += len(st.steps) if st else 0
            total_jobs += exp_steps
            total_submitted += delta
            if not args.no_cleanup:
                shutil.rmtree(wd, ignore_errors=True)
            if failures and len(failures) >= 5:
                print("too many failures; stopping soak", flush=True)
                break
        t_end = time.perf_counter()
    except KeyboardInterrupt:
        print("interrupted", flush=True)
        t_end = time.perf_counter()
    finally:
        sampler_stop.set()
        for th in sampler_threads:
            th.join(timeout=1.0)
        close_sched(current["sched"])
        elapsed = t_end - start
        if failures:
            print("failures:", failures[:5])

    # ---------- 汇总 ----------
    times = sorted(cycle_ms) if cycle_ms else [0.0]
    per_cycle_avg = round(sum(cycle_ms) / len(cycle_ms), 1) if cycle_ms else 0.0
    p50 = round(statistics.median(times), 1)
    p95 = round(times[min(len(times) - 1, int(0.95 * (len(times) - 1)))], 1)
    go_vals = [s["go_rss_mb"] for s in samples if s["go_rss_mb"] is not None]
    py_vals = [s["py_rss_mb"] for s in samples if s["py_rss_mb"] is not None]
    th_vals = [s["threads"] for s in samples]
    summary = {
        "minutes_requested": args.minutes, "elapsed_sec": round(elapsed, 1),
        "workers": workers, "seed": args.seed,
        "cycles": cycles, "normal_cycles": normal_cycles, "waiting_cycles": waiting_cycles,
        "chaos_cycles": chaos_cycles, "restarts": restarts, "recovered_chaos": recovered,
        "total_steps": total_steps, "total_expected_steps": total_jobs,
        "total_jobs_submitted": total_submitted,
        "cache_hits": cache_hits,
        "steps_per_sec": round(total_steps / elapsed, 2) if elapsed > 0 else 0,
        "cycle_ms": {"p50": p50, "p95": p95, "max": round(max(times), 1), "avg": per_cycle_avg,
                     "count": len(cycle_ms)},
        "go_rss_mb": {"samples": len(go_vals), "start": go_vals[0] if go_vals else None,
                      "end": go_vals[-1] if go_vals else None, "min": min(go_vals) if go_vals else None,
                      "max": max(go_vals) if go_vals else None},
        "py_rss_mb": {"samples": len(py_vals), "start": py_vals[0] if py_vals else None,
                      "end": py_vals[-1] if py_vals else None, "min": min(py_vals) if py_vals else None,
                      "max": max(py_vals) if py_vals else None},
        "threads_min": min(th_vals) if th_vals else None,
        "threads_max": max(th_vals) if th_vals else None,
        "samples": samples,
        "chaos_records": chaos_records,
        "expected": {"hash_go": expected_go, "hash_cpp": expected_cpp, "primes": expected_primes},
        "failures": failures,
    }
    print("\n=== soak summary ===")
    print("elapsed=%.1fs cycles=%d (normal=%d waiting=%d chaos=%d) steps=%d submitted=%d cache_hits=%d restarts=%d recovered=%d"
          % (elapsed, cycles, normal_cycles, waiting_cycles, chaos_cycles, total_steps,
             total_submitted, cache_hits, restarts, recovered))
    print("cycle ms: p50=%.1f p95=%.1f max=%.1f avg=%.1f | %.2f steps/s"
          % (p50, p95, max(times), per_cycle_avg, summary["steps_per_sec"]))
    print("Go RSS MB: start=%s end=%s min=%s max=%s | Py RSS MB: start=%s end=%s max=%s | threads %s..%s"
          % (summary["go_rss_mb"]["start"], summary["go_rss_mb"]["end"], summary["go_rss_mb"]["min"],
             summary["go_rss_mb"]["max"], summary["py_rss_mb"]["start"], summary["py_rss_mb"]["end"],
             summary["py_rss_mb"]["max"], summary["threads_min"], summary["threads_max"]))
    print("failures=%d" % len(failures))
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print("results →", out)
    if not args.no_cleanup:
        shutil.rmtree(root, ignore_errors=True)
    else:
        print("kept root:", root)
    return 0 if not failures else 1


# join 闭包通过模块级期望值校验（每进程只跑一次 soak）
EXPECTED = None

if __name__ == "__main__":
    sys.exit(main())
