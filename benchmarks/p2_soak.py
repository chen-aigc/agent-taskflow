# -*- coding: utf-8 -*-
"""P2 特性综合浸泡（soak）：fan-out + 子工作流 + Go job + 审批 webhook + metrics + Go 崩溃自动回退。

每个普通周期（fresh workdir）：
    seed → fanout(4 items, source=fanout) → subflow(2 子步骤, source=subflow)
         → primes(2000, Go) → join(校验每一步结果与来源)
    每 N 个周期插入审批 gate：首次 WAITING → webhook 收到 wait → approve(by=soak) → webhook 收到 approve → 完成
    每周期校验：journal 行数、join 数据、metrics_prometheus 文本（tokens/cost/steps）
chaos 周期（每 N 个周期）：跑到一半 kill Go 进程；P2-5 行为下 Runner 首次自动回退 PyScheduler，
    同一次 run() 内完成（写 scheduler_fallback 事件），随后用新 Go 调度器继续后续周期。

用法：
    python benchmarks/p2_soak.py --minutes 4 --workers 4 --out docs/p2_soak_results.json
"""
import argparse
import http.server
import json
import os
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
from taskflow.state import RunStore  # noqa: E402
import hybrid_stress as hs  # noqa: E402


class _NotifyHandler(http.server.BaseHTTPRequestHandler):
    counts = {"wait": 0, "approve": 0, "rejected": 0, "other": 0}
    _lock = threading.Lock()

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n)
        try:
            ev = json.loads(body.decode("utf-8")).get("event", "other")
        except Exception:  # noqa: BLE001
            ev = "other"
        with self._lock:
            if ev in self.counts:
                self.counts[ev] += 1
            else:
                self.counts["other"] += 1
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *a):
        pass


def _notified():
    with _NotifyHandler._lock:
        return dict(_NotifyHandler.counts)


def build_steps(cycle, with_gate):
    """构造一个周期的步骤：gate(可选) → seed → fan / sub / job → join。"""
    gate_dep = ["gate"] if with_gate else []
    steps = []
    if with_gate:
        def gate_fn(payload):
            if not payload.get("approved"):
                return WAITING
            return StepResult(data={"approved": True, "note": payload.get("note")})

        steps.append(Step("gate", gate_fn, needs=[]))
    steps.append(Step("seed", lambda p: StepResult(data=[1, 2, 3, 4]), needs=gate_dep))

    def fan_item(p):
        return StepResult(data=p["item"] * 3, tokens=1, cost_si=2)

    steps.append(Step("fan", fan_item, needs=["seed"],
                      fanout=lambda p: p["prior"]["seed"], fanout_workers=2))

    def sub_spec(p):
        return [Step("s1", lambda q: StepResult(data=sum(q["context"]["prior"]["fan"])), needs=[]),
                Step("s2", lambda q: StepResult(data=q["prior"]["s1"] * 2), needs=["s1"])]

    steps.append(Step("sub", subflow=sub_spec, needs=["fan"]))
    steps.append(Step("job", None, needs=["fan"], job={"kind": "primes", "n": 2000}))

    names = gate_dep + ["seed", "fan", "sub", "job"]

    def join(payload):
        prior = payload["prior"]
        if prior.get("seed") != [1, 2, 3, 4]:
            raise RuntimeError("seed mismatch: %r" % (prior.get("seed"),))
        if prior.get("fan") != [3, 6, 9, 12]:
            raise RuntimeError("fan mismatch: %r" % (prior.get("fan"),))
        if prior.get("sub") != {"s1": 30, "s2": 60}:
            raise RuntimeError("sub mismatch: %r" % (prior.get("sub"),))
        if (prior.get("job") or {}).get("count") != 303:
            raise RuntimeError("job mismatch: %r" % (prior.get("job"),))
        if with_gate and not (prior.get("gate") or {}).get("approved"):
            raise RuntimeError("gate mismatch: %r" % (prior.get("gate"),))
        return StepResult(data={"cycle": cycle, "ok": True})

    steps.append(Step("join", join, needs=names))
    return steps, len(steps)


def chaos_steps():
    """kill Go 用周期：若干 150ms sleep + join，kill 后应由 PyScheduler 回退在同一次 run 内完成。"""
    names = []
    steps = []
    for i in range(6):
        nm = "c_%02d" % i
        steps.append(Step(nm, None, needs=[], job={"kind": "sleep", "ms": 150}))
        names.append(nm)
    steps.append(Step("c_join", lambda p: StepResult(data={"n": len(p["prior"])}), needs=names))
    return steps, len(steps)


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=4.0)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--seed", type=int, default=20270101)
    ap.add_argument("--out", default="")
    ap.add_argument("--sample-seconds", type=float, default=5.0)
    ap.add_argument("--progress-seconds", type=float, default=15.0)
    ap.add_argument("--gate-every", type=int, default=5, help="每 N 个周期插入 WAITING/approve 周期；0 关闭")
    ap.add_argument("--chaos-every", type=int, default=15, help="每 N 个周期 kill Go 验证自动回退；0 关闭")
    ap.add_argument("--fsync-every", type=int, default=20, help="每 N 个周期用 fsync=True（0 全 False）")
    ap.add_argument("--no-cleanup", action="store_true")
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    args = ap.parse_args()
    go = args.go_bin
    if not Path(go).is_file():
        print("缺少构建产物，请先运行 hybrid/build.ps1 或 sh hybrid/build.sh")
        return 2
    go = str(Path(go).resolve())
    workers = max(1, args.workers)
    root = Path(tempfile.mkdtemp(prefix="tf_p2_soak_"))
    failures = []

    def fail(msg):
        failures.append(msg)
        print("  !! FAIL:", msg, flush=True)

    handler = _NotifyHandler
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    srv_thread = threading.Thread(target=srv.serve_forever, name="p2-soak-notify", daemon=True)
    srv_thread.start()
    hook_url = "http://127.0.0.1:%d/hook" % srv.server_address[1]

    current = {"sched": None}
    sampler_stop = threading.Event()
    samples = []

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
        s = GoScheduler(go, workers=workers)
        current["sched"] = s
        return s

    def close_sched(s):
        try:
            s.close()
        except Exception:  # noqa: BLE001
            pass

    sched = new_scheduler()
    sampler_thread = threading.Thread(target=sampler, name="p2-soak-sampler", daemon=True)
    sampler_thread.start()
    start = time.perf_counter()
    deadline = start + max(0.0, args.minutes) * 60.0
    cycles = normal_cycles = gate_cycles = chaos_cycles = chaos_recovered = 0
    total_steps = total_jobs_submitted = metrics_checks = 0
    cycle_ms = []
    chaos_records = []
    last_progress = start
    t_end = start
    try:
        while time.perf_counter() < deadline:
            idx = cycles
            elapsed = time.perf_counter() - start
            if args.progress_seconds > 0 and time.perf_counter() - last_progress >= args.progress_seconds:
                last_progress = time.perf_counter()
                s = current["sched"]
                gr = hs.rss_mb(s._proc.pid) if s is not None and s.alive else None
                print("  [%6.1fs] cycles=%d (gate=%d chaos=%d) steps=%d notify=%s go_rss=%sMB py_rss=%sMB threads=%d"
                      % (elapsed, cycles, gate_cycles, chaos_cycles, total_steps, _notified(), gr,
                         hs.rss_mb(os.getpid()), threading.active_count()), flush=True)

            # ---------- chaos：kill Go → 首次自动回退 PyScheduler 同一次 run 完成 ----------
            if args.chaos_every > 0 and idx > 0 and idx % args.chaos_every == 0:
                t0 = time.perf_counter()
                wd = root / ("chaos_%06d" % idx)
                steps, nsteps = chaos_steps()
                before = sched.submitted
                box = {}

                def run_chaos():
                    r = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=False)
                    box["st"] = r.run()

                th = threading.Thread(target=run_chaos, name="p2-soak-chaos", daemon=True)
                th.start()
                wait_until = time.time() + 5
                while time.time() < wait_until and sched.submitted == before:
                    time.sleep(0.01)
                time.sleep(0.08)
                try:
                    sched._proc.kill()
                except Exception as exc:  # noqa: BLE001
                    fail("chaos kill failed: %s" % exc)
                th.join(20)
                st = box.get("st")
                if th.is_alive():
                    fail("chaos cycle %d: Runner thread did not finish" % idx)
                if st is None or st.status != "done":
                    fail("chaos cycle %d: expected done after fallback, got %s %r"
                         % (idx, st.status if st else None, (st.error if st else "")[:160]))
                else:
                    if len(st.steps) != nsteps:
                        fail("chaos cycle %d: steps=%d expected=%d" % (idx, len(st.steps), nsteps))
                    evs = RunStore(wd).events()
                    if not any(e.get("event") == "scheduler_fallback" and e.get("from_backend") == "go"
                               and e.get("to_backend") == "python" for e in evs):
                        fail("chaos cycle %d: missing scheduler_fallback event" % idx)
                    chaos_recovered += 1
                close_sched(sched)
                time.sleep(0.2)
                sched = new_scheduler()
                chaos_cycles += 1
                cycles += 1
                total_steps += len(st.steps) if st else 0
                dt = time.perf_counter() - t0
                cycle_ms.append(dt * 1000)
                chaos_records.append({"cycle": idx, "sec": round(dt, 3),
                                      "done": bool(st and st.status == "done"),
                                      "steps": len(st.steps) if st else 0})
                print("  chaos cycle %d: fallback done=%s steps=%d (%.2fs)"
                      % (idx, bool(st and st.status == "done"), len(st.steps) if st else 0, dt), flush=True)
                if not args.no_cleanup:
                    shutil.rmtree(wd, ignore_errors=True)
                continue

            # ---------- 正常 P2 特性周期 ----------
            t0 = time.perf_counter()
            with_gate = args.gate_every > 0 and idx > 0 and idx % args.gate_every == 0
            fsync = args.fsync_every > 0 and idx % args.fsync_every == 0
            wd = root / ("cycle_%06d" % idx)
            steps, nsteps = build_steps(idx, with_gate)
            n_before = _notified()
            r = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=fsync,
                       trace_path=str(wd / "trace.jsonl"), notify_url=hook_url, notify_timeout=2.0)
            before_sub = sched.submitted
            st = r.run()
            if with_gate:
                if st.status != "waiting" or st.waiting_step != "gate":
                    fail("gate cycle %d: expected waiting/gate, got %s/%s"
                         % (idx, st.status, st.waiting_step))
                    r2 = None
                else:
                    r2 = Runner(steps, wd, scheduler=sched, max_workers=workers, fsync=fsync,
                                trace_path=str(wd / "trace.jsonl"), notify_url=hook_url, notify_timeout=2.0)
                    if not r2.approve("p2-soak", by="soak"):
                        fail("gate cycle %d: approve() returned False" % idx)
                    st = r2.run()
                    r = r2
                    gate_cycles += 1
            dt = time.perf_counter() - t0
            cycle_ms.append(dt * 1000)
            normal_cycles += 1
            cycles += 1
            total_jobs_submitted += sched.submitted - before_sub
            if st.status != "done":
                fail("cycle %d: status=%s error=%r" % (idx, st.status, (st.error or "")[:200]))
            else:
                if len(st.steps) != nsteps:
                    fail("cycle %d: steps=%d expected=%d" % (idx, len(st.steps), nsteps))
                if r.result_of("join") != {"cycle": idx, "ok": True}:
                    fail("cycle %d: join data=%r" % (idx, r.result_of("join")))
                for nm, src in (("seed", ""), ("fan", "fanout"), ("sub", "subflow")):
                    if st.steps[nm].get("source") != src:
                        fail("cycle %d: %s source=%r expected %r" % (idx, nm, st.steps[nm].get("source"), src))
                if not (st.steps["job"].get("source") or "").startswith("hybrid:"):
                    fail("cycle %d: job source=%r expected hybrid:primes" % (idx, st.steps["job"].get("source")))
                if hs.journal_lines(wd) != nsteps:
                    fail("cycle %d: journal lines=%d expected=%d" % (idx, hs.journal_lines(wd), nsteps))
                prom = r.metrics_prometheus()
                if 'taskflow_tokens_total{task_id="task",status="done"} 4' not in prom:
                    fail("cycle %d: metrics tokens mismatch" % idx)
                if 'taskflow_cost_si_total{task_id="task",status="done"} 8' not in prom:
                    fail("cycle %d: metrics cost mismatch" % idx)
                if ('taskflow_steps_planned{task_id="task",status="done"} %d' % nsteps) not in prom:
                    fail("cycle %d: metrics steps_planned mismatch" % idx)
                metrics_checks += 1
                n_after = _notified()
                if with_gate:
                    if n_after["wait"] - n_before["wait"] != 1 or n_after["approve"] - n_before["approve"] != 1:
                        fail("gate cycle %d: webhook delta wrong: before=%s after=%s" % (idx, n_before, n_after))
                elif n_after != n_before:
                    fail("cycle %d: unexpected webhook on non-gate cycle: %s -> %s" % (idx, n_before, n_after))
                if sched._events.qsize() != 0 or hs.pump_thread_count() != 0:
                    fail("cycle %d: q=%d pumps=%d after done" % (idx, sched._events.qsize(), hs.pump_thread_count()))
            total_steps += len(st.steps) if st else 0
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
        sampler_thread.join(timeout=1.0)
        close_sched(current["sched"])
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:  # noqa: BLE001
            pass
    elapsed = t_end - start
    if failures:
        print("failures:", failures[:5], flush=True)
    times = sorted(cycle_ms) if cycle_ms else [0.0]
    per_cycle_avg = round(sum(cycle_ms) / len(cycle_ms), 1) if cycle_ms else 0.0
    p50 = round(statistics.median(times), 1)
    p95 = round(times[min(len(times) - 1, int(0.95 * (len(times) - 1)))], 1)
    py_vals = [s["py_rss_mb"] for s in samples if s["py_rss_mb"] is not None]
    th_vals = [s["threads"] for s in samples]
    summary = {
        "minutes_requested": args.minutes, "elapsed_sec": round(elapsed, 1),
        "workers": workers, "seed": args.seed,
        "cycles": cycles, "normal_cycles": normal_cycles, "gate_cycles": gate_cycles,
        "chaos_cycles": chaos_cycles, "chaos_recovered": chaos_recovered,
        "total_steps": total_steps, "total_jobs_submitted": total_jobs_submitted,
        "metrics_checks": metrics_checks,
        "notifications": _notified(),
        "steps_per_sec": round(total_steps / elapsed, 2) if elapsed > 0 else 0,
        "cycle_ms": {"p50": p50, "p95": p95, "max": round(max(times), 1), "avg": per_cycle_avg,
                     "count": len(cycle_ms)},
        "py_rss_mb": {"samples": len(py_vals), "start": py_vals[0] if py_vals else None,
                      "end": py_vals[-1] if py_vals else None, "max": max(py_vals) if py_vals else None},
        "threads_min": min(th_vals) if th_vals else None,
        "threads_max": max(th_vals) if th_vals else None,
        "samples": samples,
        "chaos_records": chaos_records,
        "failures": failures,
    }
    print("\n=== p2 soak summary ===")
    print("elapsed=%.1fs cycles=%d (normal=%d gate=%d chaos=%d recovered=%d) steps=%d submitted=%d metrics_checks=%d"
          % (elapsed, cycles, normal_cycles, gate_cycles, chaos_cycles, chaos_recovered,
             total_steps, total_jobs_submitted, metrics_checks))
    print("webhook:", _notified())
    print("cycle ms: p50=%.1f p95=%.1f max=%.1f avg=%.1f | %.2f steps/s"
          % (p50, p95, max(times), per_cycle_avg, summary["steps_per_sec"]))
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


if __name__ == "__main__":
    sys.exit(main())
