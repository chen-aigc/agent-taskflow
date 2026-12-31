# -*- coding: utf-8 -*-
"""native worker 演示：把 C++ worker（hybrid/cpp/cpu_worker.cpp）注册成普通 job kind，
由 Go 并发池或 Python 保底（--no-go）执行。行业自己的 C++/CUDA/GPU worker 用同一契约接入。

先构建（Go 必需；C++ worker 需要 g++）：
    powershell -ExecutionPolicy Bypass -File hybrid\\build.ps1    # 或 sh hybrid/build.sh

运行：
    python examples/native_worker_demo.py            # 优先 Go 池
    python examples/native_worker_demo.py --no-go    # 纯 Python 保底 + C++ worker 子进程
"""
import argparse
import os
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import (  # noqa: E402
    GoScheduler, PyScheduler, Runner, Step, StepResult, register_job_kind,
)


def _int(job, name, lo, hi):
    v = job.get(name)
    if isinstance(v, bool) or not isinstance(v, int) or not (lo <= v <= hi):
        raise ValueError("job.%s 必须是 [%d, %d] 的整数：%r" % (name, lo, hi, v))
    return v


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--cpp", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--go", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--workdir", default=str(ROOT / "runs" / "native-demo"))
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--no-go", action="store_true", help="不用 Go 池，走纯 Python 保底 + C++ worker")
    args = ap.parse_args()
    if not Path(args.cpp).is_file():
        print("缺少 C++ worker：先运行 hybrid/build.ps1（需要 g++）或 sh hybrid/build.sh")
        return 2
    use_go = (not args.no_go) and Path(args.go).is_file()
    if not use_go and not args.no_go:
        print("[提示] 没有找到 go_scheduler，自动改用 Python 保底")

    # 代码级注册：每个行业算子 → 自己的 normalize（校验/白名单）+ argv（参数数组，argv[0]=可执行文件）
    register_job_kind("cpp_primes", lambda job: {"n": _int(job, "n", 2, 200000000)},
                      lambda s: [args.cpp, "primes", str(s["n"])])
    register_job_kind("cpp_hash",
                      lambda job: {"size": _int(job, "size", 1, 50000000),
                                   "rounds": _int(job, "rounds", 1, 100000)},
                      lambda s: [args.cpp, "hash", str(s["size"]), str(s["rounds"])])

    def merge(payload):
        prior = payload["prior"]
        return StepResult(data={
            "primes": prior["p0"]["count"] + prior["p1"]["count"],
            "hash": prior["h"]["hash"],
        })

    steps = [
        Step("plan", lambda p: StepResult(data={"ok": True}), needs=[]),
        Step("p0", None, needs=["plan"], job={"kind": "cpp_primes", "n": 2000000}),
        Step("p1", None, needs=["plan"], job={"kind": "cpp_primes", "n": 3000000}),
        Step("h", None, needs=["plan"], job={"kind": "cpp_hash", "size": 5000000, "rounds": 4}),
        Step("merge", merge, needs=["p0", "p1", "h"]),
    ]
    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)

    def make_sched():
        if use_go:
            return GoScheduler(args.go, workers=args.workers)
        return PyScheduler(workers=args.workers)

    name = "Go 池" if use_go else "Python 保底"
    with make_sched() as sched:
        t0 = time.perf_counter()
        r = Runner(steps, workdir, scheduler=sched, max_workers=args.workers, fsync=False)
        st = r.run()
        dt = time.perf_counter() - t0
        print("① %s：状态=%s 耗时=%.3fs 提交=%d" % (name, st.status, dt, sched.submitted))
        print("   p0=%s" % (r.result_of("p0"),))
        print("   p1=%s" % (r.result_of("p1"),))
        print("   h =%s" % (r.result_of("h"),))
        print("   merge=%s" % (r.result_of("merge"),))
        print("   来源：p0=%s h=%s" % (st.steps["p0"]["source"], st.steps["h"]["source"]))

    with make_sched() as sched2:
        t0 = time.perf_counter()
        r2 = Runner(steps, workdir, scheduler=sched2, max_workers=args.workers, fsync=False)
        st2 = r2.run()
        dt2 = time.perf_counter() - t0
        ok = st2.status == "done" and sched2.submitted == 0
        print("② 幂等复跑：状态=%s 耗时=%.3fs 提交=%d → %s"
              % (st2.status, dt2, sched2.submitted, "✅ 全部跳过" if ok else "❌ 异常"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
