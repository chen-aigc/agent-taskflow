# -*- coding: utf-8 -*-
"""Go 原生混血演示：Python 编排 DAG → Go 并发池（固定内置 primes/hash）→ Python 汇总。

没有 C++ 子进程、没有 exec/插件：所有计算都在 Go 内完成。

运行前先构建（只需要 Go）：
    powershell -ExecutionPolicy Bypass -File hybrid\\build.ps1   （Windows）
    sh hybrid/build.sh                                           （Linux/macOS）

然后：
    python examples/hybrid_demo.py
产物在 runs/hybrid-demo/（state.json / steps.jsonl / events.jsonl），可看到每步来源；
第二次运行会全部幂等跳过，Go 作业一次都不会再提交。
"""
import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, RunStore, Step, StepResult  # noqa: E402


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--go", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--workdir", default=str(ROOT / "runs" / "hybrid-demo"))
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if not Path(args.go).is_file():
        print("缺少 Go 调度器，请先构建：")
        print("  powershell -ExecutionPolicy Bypass -File hybrid\\build.ps1")
        print("  或 sh hybrid/build.sh")
        return 2

    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)

    def plan(payload):
        print("  [Python] plan：把任务分成 4 个 primes 子任务 + 2 个 hash 子任务")
        return StepResult(data={"targets": [2000000, 3000000, 4000000, 5000000]})

    def merge(payload):
        prior = payload["prior"]
        total = sum(prior["p%d" % i]["count"] for i in range(4))
        print("  [Python] merge：汇总 4 个 primes 结果 + 2 个 hash 结果")
        return StepResult(data={"total_primes": total,
                                "hash_a": prior["hash_a"]["hash"],
                                "hash_b": prior["hash_b"]["hash"]})

    steps = [
        Step("plan", plan, needs=[]),
        Step("p0", None, needs=["plan"], job={"kind": "primes", "n": 2000000}),
        Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 3000000}),
        Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 4000000}),
        Step("p3", None, needs=["plan"], job={"kind": "primes", "n": 5000000}),
        Step("hash_a", None, needs=["plan"], job={"kind": "hash", "size": 5000000, "rounds": 4}),
        Step("hash_b", None, needs=["plan"], job={"kind": "hash", "size": 2000000, "rounds": 3}),
        Step("merge", merge, needs=["p0", "p1", "p2", "p3", "hash_a", "hash_b"]),
    ]

    print("① 首次运行：Python 编排 → Go 并发池（workers=%d，固定内置 primes/hash）" % args.workers)
    with GoScheduler(args.go, workers=args.workers) as sched:
        t0 = time.perf_counter()
        r = Runner(steps, workdir, scheduler=sched, max_workers=args.workers, fsync=False)
        st = r.run()
        dt = time.perf_counter() - t0
        print("  状态=%s 耗时=%.3fs 提交 Go 作业=%d" % (st.status, dt, sched.submitted))
        for name in ("p0", "p1", "p2", "p3", "hash_a", "hash_b", "merge"):
            entry = st.steps[name]
            print("  %-8s source=%-12s data=%s" % (name, entry["source"], entry["data"]))
        print("  最终 merge =", json.dumps(r.result_of("merge"), ensure_ascii=False))

    store = RunStore(workdir)
    try:
        loaded = store.load()
        lines = [ln for ln in (workdir / "steps.jsonl").read_text(encoding="utf-8").splitlines()
                 if ln.strip()]
        print("  journal: %d 行（DONE 自动 compact，每步一行），状态=%s，步骤=%d"
              % (len(lines), loaded.status, len(loaded.steps)))
    finally:
        store.close()

    print("\n② 幂等复跑（同输入）：全部应跳过，不提交 Go 作业")
    with GoScheduler(args.go, workers=args.workers) as sched2:
        t0 = time.perf_counter()
        r2 = Runner(steps, workdir, scheduler=sched2, max_workers=args.workers, fsync=False)
        st2 = r2.run()
        dt2 = time.perf_counter() - t0
        print("  状态=%s 耗时=%.4fs 提交 Go 作业=%d" % (st2.status, dt2, sched2.submitted))
        ok = st2.status == "done" and sched2.submitted == 0 and st2.steps["merge"]["source"] == ""
        print("  结论：%s（8 步全部幂等跳过，Go 零提交）" % ("✅ 符合预期" if ok else "❌ 异常"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
