# -*- coding: utf-8 -*-
"""GPU worker 演示：把 GPU 常驻 worker 注册成 job kind，由 Python 保底（或 Go 池）执行。

后端：
  --backend cupy   CuPy（不需要 CUDA Toolkit/nvcc；pip 安装 cupy-cuda12x + nvidia-* 运行库即可）
  --backend torch   PyTorch（需要 CUDA 版 torch）
  --backend auto   自动：能导入 CuPy 且用 cuda 时选 CuPy，否则选 PyTorch（默认）

真机 GPU（本机 RTX 3060 已实测）：
    python examples\\gpu_worker_demo.py --device cuda --backend cupy
无 GPU 时先用 PyTorch CPU 版验证协议/调度链路：
    python examples\\gpu_worker_demo.py --device cpu --backend torch
"""
import argparse
import importlib.util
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


def _pick_backend(requested, device):
    if requested != "auto":
        return requested
    if device.startswith("cuda") and importlib.util.find_spec("cupy") is not None:
        return "cupy"
    return "torch"


def main():
    # 演示脚本的输出统一 UTF-8（被 subprocess 捕获时 Windows 默认是 GBK，跨平台解析会乱码）
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--device", default="cuda", help="cuda / cuda:0 / cpu")
    ap.add_argument("--backend", choices=("auto", "torch", "cupy"), default="auto",
                    help="GPU worker 后端：auto（cupy 优先）/ torch / cupy")
    ap.add_argument("--go-bin", default=str(ROOT / "hybrid" / "bin" / ("go_scheduler" + (".exe" if os.name == "nt" else ""))))
    ap.add_argument("--workdir", default=str(ROOT / "runs" / "gpu-demo"))
    args = ap.parse_args()
    backend = _pick_backend(args.backend, args.device)
    worker_name = "gpu_worker_cupy.py" if backend == "cupy" else "gpu_worker_torch.py"
    worker = ROOT / "examples" / worker_name
    env = None
    if args.device.startswith("cuda"):
        env = {"CUDA_VISIBLE_DEVICES": args.device.split(":", 1)[1] if ":" in args.device else "0"}
    register_job_kind(
        "gpu_sum_sq", _norm,
        worker=[sys.executable, str(worker), "--device", args.device],
        worker_args=("--daemon",), mode="daemon", env=env,
        startup_timeout_ms=30000,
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
                print("提示：需要 CUDA 版 torch 或 CuPy + 可用 GPU；没有 GPU 时可先用 --device cpu --backend torch 验证协议链路。")
            return 2
        print("状态=%s 耗时=%.3fs（%s 引擎，backend=%s，device=%s）" % (
            st.status, dt, "Go 池" if use_go else "Python 保底", backend, args.device))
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
