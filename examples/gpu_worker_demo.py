# -*- coding: utf-8 -*-
"""GPU worker 演示：把 gpu_worker_torch.py 注册成常驻 job kind，由 Python 保底（或 Go 池）执行。

默认 --device cuda：需要 CUDA 版 PyTorch + 可用 GPU（本机若只有 CPU 版 torch 会给出明确报错）。
本机无 CUDA 时可以先验证协议/调度链路：
    python examples\\gpu_worker_demo.py --device cpu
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
    GoScheduler, PyScheduler, Runner, Step, register_job_kind,
)


def _norm(job):
    n = job.get("n")
    if isinstance(n, bool) or not isinstance(n, int) or not (1 <= n <= 2000000):
        raise ValueError("job.n 必须是 [1, 2000000] 的整数：%r" % (n,))
    return {"mode": "sum_sq", "n": n}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--device", default="cuda", help="cuda / cuda:0 / cpu")
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + (".exe" if os.name == "nt" else ""))))
    ap.add_argument("--workdir", default=str(ROOT / "runs" / "gpu-demo"))
    args = ap.parse_args()
    worker = ROOT / "examples" / "gpu_worker_torch.py"
    env = {"CUDA_VISIBLE_DEVICES": "0"} if args.device.startswith("cuda") else None
    register_job_kind(
        "gpu_sum_sq", _norm,
        worker=[sys.executable, str(worker), "--device", args.device],
        worker_args=("--daemon",), mode="daemon", env=env,
        startup_timeout_ms=20000,
    )
    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)

    steps = [
        Step("g1", None, needs=[], job={"kind": "gpu_sum_sq", "n": 1000000}),
        Step("g2", None, needs=["g1"], job={"kind": "gpu_sum_sq", "n": 1000001}),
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
            if args.device.startswith("cuda"):
                print("提示：本机需要 CUDA 版 torch + 可用 GPU；没有 GPU 时可先用 --device cpu 验证协议链路。")
            return 2
        print("状态=%s 耗时=%.3fs（%s 引擎，config=%s）" % (st.status, dt, "Go 池" if use_go else "Python 保底", args.device))
        for name in ("g1", "g2"):
            d = r.result_of(name)
            print("  %s: sum=%s device=%s source=%s" % (name, d.get("sum"), d.get("device"), st.steps[name]["source"]))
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
