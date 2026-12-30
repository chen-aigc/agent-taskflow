# -*- coding: utf-8 -*-
"""Go race detector 随机并发浸泡：用 `go build -race` 构建的 go_scheduler 跑多轮随机混合作业，
stderr 不得出现 DATA RACE。

用法（先构建 race 版 Go 调度器与 C++ worker）：
    go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
    sh hybrid/build.sh                      # 构建 hybrid/bin/cpu_worker
    python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160
"""
import argparse
import os
import random
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, Step  # noqa: E402


def make_jobs(rng, round_no, n):
    """确定性随机混合：sleep（快） / Go hash / C++ hash / C++ primes；每轮独立 DAG（全部无依赖）。"""
    steps = []
    for i in range(n):
        r = rng.random()
        if r < 0.45:
            job = {"kind": "sleep", "ms": rng.choice([0, 0, 1, 2, 3])}
        elif r < 0.70:
            job = {"kind": "go", "op": "hash", "size": rng.choice([50000, 100000, 200000, 300000]),
                   "rounds": rng.choice([1, 2, 3, 5])}
        elif r < 0.90:
            job = {"kind": "cpp", "mode": "hash", "size": rng.choice([200000, 500000, 1000000]),
                   "rounds": rng.choice([1, 2, 3])}
        else:
            job = {"kind": "cpp", "mode": "primes", "n": rng.choice([200000, 500000, 1000000])}
        steps.append(Step("r%02d_j%03d" % (round_no, i), None, needs=[], job=job))
    return steps


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--go-bin", required=True, help="go build -race 构建的 go_scheduler 路径")
    ap.add_argument("--cpp-bin", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--jobs-per-round", type=int, default=160)
    ap.add_argument("--seed", type=int, default=20261231)
    args = ap.parse_args()
    if not Path(args.go_bin).is_file():
        print("race Go 调度器不存在：%s" % args.go_bin)
        return 2
    if not Path(args.cpp_bin).is_file():
        print("C++ worker 不存在：%s（先运行 sh hybrid/build.sh / hybrid\\build.ps1）" % args.cpp_bin)
        return 2
    go_bin = str(Path(args.go_bin).resolve())
    cpp_bin = str(Path(args.cpp_bin).resolve())
    rounds = max(1, args.rounds)
    per_round = max(1, args.jobs_per_round)

    work = Path(tempfile.mkdtemp(prefix="tf_race_"))
    rng = random.Random(args.seed)
    race_lines = 0
    total_steps = total_submitted = 0
    problems = []
    try:
        # halt_on_error=1：一旦竞态立即让 Go 退出，避免大量报告刷过 stderr 尾部；正常时无影响
        with GoScheduler(go_bin, cpp_bin=cpp_bin, workers=args.workers,
                         env={"GORACE": "halt_on_error=1"}) as sched:
            for rd in range(rounds):
                steps = make_jobs(rng, rd, per_round)
                before = sched.submitted
                r = Runner(steps, work / ("w%02d" % rd), scheduler=sched,
                           max_workers=args.workers, fsync=False)
                st = r.run()
                tail = sched.stderr_tail(limit=200)
                rl = [ln for ln in tail.splitlines() if "DATA RACE" in ln]
                race_lines += len(rl)
                delta = sched.submitted - before
                total_steps += len(st.steps)
                total_submitted += delta
                print("round %d: status=%s steps=%d submitted=%d race_lines=%d"
                      % (rd, st.status, len(st.steps), delta, len(rl)), flush=True)
                if rl:
                    problems.append("round %d: DATA RACE detected" % rd)
                    print(tail, flush=True)
                if st.status != "done" or len(st.steps) != per_round or delta != per_round:
                    problems.append("round %d: status=%s steps=%d submitted=%d error=%s"
                                    % (rd, st.status, len(st.steps), delta, (st.error or "")[:200]))
                if sched._events.qsize() != 0:
                    problems.append("round %d: event queue not empty (%d)" % (rd, sched._events.qsize()))
            alive = sched.alive
        if not alive:
            problems.append("scheduler died during race soak")
        print("TOTAL rounds=%d jobs=%d submitted=%d race_lines=%d problems=%d"
              % (rounds, per_round * rounds, total_submitted, race_lines, len(problems)),
              flush=True)
        if problems:
            for p in problems:
                print("  PROBLEM:", p)
            return 1
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
