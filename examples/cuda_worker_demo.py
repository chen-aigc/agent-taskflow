# -*- coding: utf-8 -*-
r"""CUDA C++ native worker 演示：把 nvcc 编译的 cuda_worker 注册成常驻 job kind。

用法（需要先用 nvcc 编译 hybrid/cpp/cuda_worker.cu，并确保有 NVIDIA GPU）：
    nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid/bin/cuda_worker hybrid/cpp/cuda_worker.cu
    python examples\cuda_worker_demo.py --bin hybrid/bin/cuda_worker

容器/Linux 示例：
    python examples/cuda_worker_demo.py --bin /work/cuda_worker --go-bin /work/go_scheduler
不传 --go-bin（或路径不存在）时自动用 PyScheduler 保底。
"""
import argparse
import os
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from taskflow import GoScheduler, PyScheduler, Runner, Step, register_job_kind  # noqa: E402


def _norm(job):
    n = job.get("n")
    if isinstance(n, bool) or not isinstance(n, int) or not (1 <= n <= 2000000):
        raise ValueError("job.n 必须是 [1, 2000000] 的整数：%r" % (n,))
    return {"mode": "sum_sq", "n": n}


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=str(ROOT / "hybrid" / "bin" / ("cuda_worker" + exe)),
                    help="nvcc 编译出的 cuda_worker 可执行文件")
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + exe)))
    ap.add_argument("--workdir", default=str(ROOT / "runs" / "cuda-demo"))
    args = ap.parse_args()
    worker = Path(args.bin)
    if not worker.is_file():
        print("找不到 CUDA worker：%s（先用 nvcc 编译 hybrid/cpp/cuda_worker.cu）" % worker)
        return 2
    register_job_kind(
        "cuda_sum_sq", _norm,
        worker=[str(worker)],
        worker_args=("--daemon",), mode="daemon",
        env={"CUDA_VISIBLE_DEVICES": "0"}, startup_timeout_ms=30000,
    )
    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)

    steps = [
        Step("g1", None, needs=[], job={"kind": "cuda_sum_sq", "n": 1000000}),
        Step("g2", None, needs=["g1"], job={"kind": "cuda_sum_sq", "n": 1000001}),
    ]
    use_go = Path(args.go_bin).is_file()
    sched = GoScheduler(args.go_bin, workers=1) if use_go else PyScheduler(workers=1)
    try:
        t0 = time.perf_counter()
        r = Runner(steps, workdir, scheduler=sched, max_workers=1, fsync=False)
        st = r.run()
        dt = time.perf_counter() - t0
        if st.status != "done":
            print("失败：%s" % (st.error or st.status))
            return 2
        print("状态=%s 耗时=%.3fs（%s 引擎，backend=cuda-cpp）" % (
            st.status, dt, "Go 池" if use_go else "Python 保底"))
        for name in ("g1", "g2"):
            d = r.result_of(name)
            print("  %s: sum=%s backend=%s device=%s source=%s" % (
                name, d.get("sum"), d.get("backend"), d.get("device"), st.steps[name]["source"]))
    finally:
        sched.close()

    # 幂等复跑：同 workdir 不再执行
    sched2 = GoScheduler(args.go_bin, workers=1) if use_go else PyScheduler(workers=1)
    try:
        st2 = Runner(steps, workdir, scheduler=sched2, max_workers=1, fsync=False).run()
        print("幂等复跑：状态=%s 提交=%d" % (st2.status, sched2.submitted))
    finally:
        sched2.close()
    return 0 if st2.status == "done" and sched2.submitted == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
