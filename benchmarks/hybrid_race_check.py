# -*- coding: utf-8 -*-
"""Go race detector 检查：用 `go build -race` 构建的 go_scheduler 跑混合并发负载，stderr 不得出现 DATA RACE。

用法（先构建 race 版 Go 调度器与 C++ worker）：
    go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
    sh hybrid/build.sh                      # 构建 hybrid/bin/cpu_worker
    python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race
"""
import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, Runner, Step  # noqa: E402


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--go-bin", required=True, help="go build -race 构建的 go_scheduler 路径")
    ap.add_argument("--cpp-bin", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--workers", type=int, default=16)
    args = ap.parse_args()
    if not Path(args.go_bin).is_file():
        print("race Go 调度器不存在：%s" % args.go_bin)
        return 2
    if not Path(args.cpp_bin).is_file():
        print("C++ worker 不存在：%s（先运行 sh hybrid/build.sh / hybrid\\build.ps1）" % args.cpp_bin)
        return 2
    go_bin = str(Path(args.go_bin).resolve())
    cpp_bin = str(Path(args.cpp_bin).resolve())

    work = Path(tempfile.mkdtemp(prefix="tf_race_"))
    try:
        steps = []
        steps += [Step("s%03d" % i, None, needs=[], job={"kind": "sleep", "ms": 1}) for i in range(80)]
        steps += [Step("g%03d" % i, None, needs=[],
                       job={"kind": "go", "op": "hash", "size": 200000, "rounds": 5}) for i in range(40)]
        steps += [Step("c%03d" % i, None, needs=[],
                       job={"kind": "cpp", "mode": "primes", "n": 1000000}) for i in range(20)]
        with GoScheduler(go_bin, cpp_bin=cpp_bin, workers=args.workers) as sched:
            r = Runner(steps, work / "w", scheduler=sched, max_workers=args.workers, fsync=False)
            st = r.run()
            submitted = sched.submitted
            tail = sched.stderr_tail(limit=200)
            alive = sched.alive
        race_lines = [ln for ln in tail.splitlines() if "DATA RACE" in ln]
        print("status=%s steps=%d submitted=%d alive=%s race_lines=%d"
              % (st.status, len(st.steps), submitted, alive, len(race_lines)))
        if race_lines:
            print("---- scheduler stderr tail ----")
            print(tail)
            return 1
        if st.status != "done" or len(st.steps) != len(steps):
            print("任务未完成：", st.status, (st.error or "")[:300])
            print(tail[-2000:])
            return 1
        return 0
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
