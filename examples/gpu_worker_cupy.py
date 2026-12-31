# -*- coding: utf-8 -*-
"""GPU native worker 模板（常驻 daemon 协议，CuPy 后端）：不需要 CUDA Toolkit/nvcc。

只需 NVIDIA 驱动 + pip 安装 CuPy 与 CUDA 运行库 wheel：
    pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12
CuPy 通过 NVRTC 在运行时编译 kernel；`--device cuda` 在本机 RTX 3060 上真实调用 GPU。

协议与 gpu_worker_torch.py 相同：启动打印 {"op":"ready"}；读 {"op":"run","id":"<id>",
"spec":{"mode":"sum_sq","n":N}}；回 {"op":"result",...,"data":{"sum":<int>,"device":...}}；
{"op":"shutdown"} 退出。GPU 不可用/CuPy 初始化失败写 stderr 并非 0 退出。
"""
import argparse
import json
import sys


def _device(spec: str):
    """解析 cuda / cuda:0 形式的设备号；CuPy worker 不支持 cpu。"""
    if spec == "cuda":
        return 0
    if spec.startswith("cuda:"):
        idx = spec.split(":", 1)[1]
        if idx.isdigit():
            return int(idx)
    raise ValueError("CuPy worker 只支持 --device cuda / cuda:<序号>：%r" % (spec,))


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--device", default="cuda", help="cuda / cuda:0（CuPy 后端不支持 cpu）")
    ap.add_argument("--daemon", action="store_true", help="常驻 JSON Lines 模式（由调度器传入）")
    args = ap.parse_args()
    if not args.daemon:
        sys.stderr.write("gpu_worker_cupy.py 只支持 --daemon（由 register_job_kind(mode='daemon') 拉起）\n")
        return 2
    try:
        dev_idx = _device(args.device)
    except ValueError as exc:
        sys.stderr.write("%s\n" % exc)
        return 2
    try:
        import cupy as cp
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write("缺少 CuPy：%s（pip install cupy-cuda12x + nvidia-cuda-nvrtc-cu12 等运行库）\n" % exc)
        return 2
    try:
        n_dev = cp.cuda.runtime.getDeviceCount()
        if dev_idx >= n_dev:
            raise RuntimeError("GPU 设备号越界：%d >= %d" % (dev_idx, n_dev))
        cp.cuda.Device(dev_idx).use()
        props = cp.cuda.runtime.getDeviceProperties(dev_idx)
        dev_name = bytes(props["name"]).decode("utf-8", "replace").rstrip("\x00")
        # 初始化阶段（相当于加载模型）：在 ready 之前跑一个最小 kernel 并强制同步，
        # 保证「ready」意味着 GPU + NVRTC 确实可用，而不是只枚举到设备。
        warm = cp.arange(4, dtype=cp.int64)
        warm_sum = int((warm * warm).sum().item())
        if warm_sum != 14:
            raise RuntimeError("GPU 预热结果异常：%r" % (warm_sum,))
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write("CuPy CUDA 初始化失败：%s（CuPy %s）\n" % (exc, getattr(cp, "__version__", "?")))
        return 2
    print(json.dumps({"op": "ready"}), flush=True)

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            print(json.dumps({"op": "result", "id": "", "ok": False, "error": "bad json"}), flush=True)
            continue
        op = req.get("op")
        rid = req.get("id", "")
        if op == "shutdown":
            return 0
        if op != "run":
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": "bad op"}), flush=True)
            continue
        spec = req.get("spec") or {}
        mode = spec.get("mode", "sum_sq")
        if mode != "sum_sq":
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": "未知 mode: %s" % mode}), flush=True)
            continue
        try:
            n = int(spec.get("n", 1000000))
            if not (1 <= n <= 2000000):
                raise ValueError("n 超出 [1, 2000000]")
            x = cp.arange(n, dtype=cp.int64)
            total = int((x * x).sum().item())            # 整数求和：GPU/CPU 结果确定
            data = {"mode": "sum_sq", "n": n, "sum": total, "device": dev_name}
            print(json.dumps({"op": "result", "id": rid, "ok": True, "data": data}), flush=True)
        except Exception as exc:  # noqa: BLE001  worker 内部错误按 job 失败返回，worker 保持存活
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": str(exc)[:500]}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
