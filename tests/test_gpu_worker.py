# -*- coding: utf-8 -*-
"""GPU worker 真机测试（CuPy 与 PyTorch CUDA 两个后端；缺对应依赖/GPU 时相关用例自动 skip）。

在装好 CuPy 的 GPU 环境运行：
    pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12 pytest
    python -m pytest tests/test_gpu_worker.py -q
PyTorch CUDA 后端的用例还需要 CUDA 版 torch（如 2.9.1+cu126）；只有 CPU 版 torch 时这 2 条 skip。
"""
import json
import subprocess
import sys
from pathlib import Path

import pytest

try:
    import cupy as cp
except Exception:  # noqa: BLE001  没装 CuPy 时只跳过 CuPy 用例
    cp = None


def _cupy_ready():
    if cp is None:
        return False
    try:
        return int(cp.cuda.runtime.getDeviceCount()) >= 1
    except Exception:  # noqa: BLE001
        return False


def _torch_cuda_ready():
    try:
        import torch
        return bool(torch.cuda.is_available())
    except Exception:  # noqa: BLE001
        return False


requires_cupy = pytest.mark.skipif(not _cupy_ready(), reason="需要 CuPy + 可用 NVIDIA GPU")
requires_torch_cuda = pytest.mark.skipif(not _torch_cuda_ready(), reason="需要 CUDA 版 torch + 可用 NVIDIA GPU")

ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "examples" / "gpu_worker_cupy.py"
DEMO = ROOT / "examples" / "gpu_worker_demo.py"


def _sum_sq(n):
    return n * (n - 1) * (2 * n - 1) // 6


@requires_cupy
def test_cupy_worker_protocol_runs_on_gpu():
    """直接驱动 worker：ready 前真实预热，run 的结果与 CPU 公式一致，坏请求不杀 worker。"""
    p = subprocess.Popen(
        [sys.executable, str(WORKER), "--device", "cuda", "--daemon"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, encoding="utf-8", errors="replace")
    try:
        assert json.loads(p.stdout.readline()) == {"op": "ready"}
        p.stdin.write(json.dumps({"op": "run", "id": "r1", "spec": {"mode": "sum_sq", "n": 1000}}) + "\n")
        p.stdin.flush()
        r1 = json.loads(p.stdout.readline())
        assert r1["op"] == "result" and r1["id"] == "r1" and r1["ok"] is True, r1
        assert r1["data"]["sum"] == _sum_sq(1000)
        assert r1["data"]["device"] and "cpu" not in r1["data"]["device"].lower(), r1
        # 业务错误：worker 保持存活，后续 job 仍可用（热池复用语义）
        p.stdin.write(json.dumps({"op": "run", "id": "bad", "spec": {"mode": "nope"}}) + "\n")
        p.stdin.write(json.dumps({"op": "run", "id": "r2", "spec": {"mode": "sum_sq", "n": 2000000}}) + "\n")
        p.stdin.flush()
        bad = json.loads(p.stdout.readline())
        r2 = json.loads(p.stdout.readline())
        assert bad["id"] == "bad" and bad["ok"] is False and r2["id"] == "r2" and r2["ok"] is True, (bad, r2)
        assert r2["data"]["sum"] == _sum_sq(2000000)   # 上限附近仍不溢出 int64
        p.stdin.write(json.dumps({"op": "shutdown"}) + "\n")
        p.stdin.flush()
        assert p.wait(timeout=30) == 0
    finally:
        if p.poll() is None:
            p.kill()
            p.wait(timeout=10)


def _run_demo(tmp_path, extra, backend="cupy"):
    wd = tmp_path / "wd"
    r = subprocess.run(
        [sys.executable, str(DEMO), "--device", "cuda", "--backend", backend, "--workdir", str(wd), *extra],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=180)
    assert r.returncode == 0, "rc=%s\nstdout=%s\nstderr=%s" % (r.returncode, r.stdout[-1500:], r.stderr[-1500:])
    return r.stdout


def _assert_gpu_demo_ok(out, engine, backend):
    assert "状态=done" in out and engine in out and ("backend=%s" % backend) in out and "device=cuda" in out, out
    assert "g1: sum=333332833333500000" in out and "g2: sum=333333833333500000" in out, out
    assert "source=native:gpu_sum_sq" in out
    assert "幂等复跑：状态=done 提交=0" in out


@requires_cupy
def test_gpu_demo_through_python_fallback(tmp_path):
    out = _run_demo(tmp_path, ["--go-bin", str(tmp_path / "no_such_go.exe")], backend="cupy")
    _assert_gpu_demo_ok(out, "Python 保底", "cupy")


@requires_cupy
def test_gpu_demo_through_go_pool(tmp_path, built):
    out = _run_demo(tmp_path, ["--go-bin", built["go"]], backend="cupy")
    _assert_gpu_demo_ok(out, "Go 池", "cupy")


@requires_torch_cuda
def test_torch_cuda_demo_through_go_pool(tmp_path, built):
    out = _run_demo(tmp_path, ["--go-bin", built["go"]], backend="torch")
    _assert_gpu_demo_ok(out, "Go 池", "torch")


@requires_torch_cuda
def test_torch_cuda_demo_through_python_fallback(tmp_path):
    out = _run_demo(tmp_path, ["--go-bin", str(tmp_path / "no_such_go.exe")], backend="torch")
    _assert_gpu_demo_ok(out, "Python 保底", "torch")
