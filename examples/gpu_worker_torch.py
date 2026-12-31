# -*- coding: utf-8 -*-
"""GPU native worker 模板（常驻 daemon 协议，PyTorch 后端）：注册成 job kind 后由 Go 池或 Python 保底调度。

这是「行业 GPU worker」的最小可跑示例：把模型/张量初始化放在 ready 之前（只做一次），
之后每个 job 通过 stdin JSON Lines 收取参数、在 GPU 上计算、回一行 JSON 结果。

用法（由 taskflow 调度器拉起；也可以手动 smoke）：
    python gpu_worker_torch.py --device cuda --daemon
    python gpu_worker_torch.py --device cpu  --daemon     # 本机无 CUDA 时可验证协议

协议：启动打印 {"op":"ready"}；读 {"op":"run","id":"<id>","spec":{"mode":"sum_sq","n":N}}；
回 {"op":"result","id":"<id>","ok":true,"data":{"mode":"sum_sq","n":N,"sum":<int>,"device":...}}；
{"op":"shutdown"} 退出。GPU 可用性/模型加载失败写 stderr 并非 0 退出（调度器会报 native worker 启动失败）。
"""
import argparse
import json
import sys


def main():
    # worker 的 stdout/stderr 统一 UTF-8，避免 Windows 本地代码页把中文错误/协议写乱
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--device", default="cuda", help="cuda / cuda:0 / cpu")
    ap.add_argument("--daemon", action="store_true", help="常驻 JSON Lines 模式（由调度器传入）")
    args = ap.parse_args()
    if not args.daemon:
        sys.stderr.write("gpu_worker_torch.py 只支持 --daemon（由 register_job_kind(mode='daemon') 拉起）\n")
        return 2
    try:
        import torch
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write("缺少 torch：%s\n" % exc)
        return 2
    use_cuda = args.device.startswith("cuda")
    if use_cuda and not torch.cuda.is_available():
        sys.stderr.write("CUDA 不可用：torch=%s cuda_available=False（需要 CUDA 版 torch + 可用 GPU）；"
                         "本机可先用 --device cpu 做协议 smoke\n" % torch.__version__)
        return 2
    # —— 这里相当于 GPU 行业 worker 的「模型/显存初始化」：只在 ready 之前做一次 ——
    if use_cuda:
        torch.cuda.init()
        dev_name = torch.cuda.get_device_name(0)
    else:
        dev_name = "cpu"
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
            x = torch.arange(n, dtype=torch.int64, device=args.device)
            total = int((x * x).sum().item())            # 整数求和：GPU/CPU 结果确定
            data = {"mode": "sum_sq", "n": n, "sum": total, "device": dev_name}
            print(json.dumps({"op": "result", "id": rid, "ok": True, "data": data}), flush=True)
        except Exception as exc:  # noqa: BLE001  worker 内部错误按 job 失败返回，worker 保持存活
            print(json.dumps({"op": "result", "id": rid, "ok": False, "error": str(exc)[:500]}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
