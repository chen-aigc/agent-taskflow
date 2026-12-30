# -*- coding: utf-8 -*-
"""共享 fixture：构建 Go 并发执行池（内置 primes/hash/sleep）与参考 C++ native worker。"""
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _tool(name):
    return os.environ.get("TASKFLOW_GO") or shutil.which(name)


def _cxx():
    return (os.environ.get("TASKFLOW_GXX") or os.environ.get("CXX")
            or shutil.which("g++") or shutil.which("c++"))


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    go = _tool("go")
    if not go:
        pytest.skip("缺少 go，跳过混血/本地增强集成测试")
    out = tmp_path_factory.mktemp("hybrid_bin")
    exe = ".exe" if os.name == "nt" else ""
    gobin = out / ("go_scheduler" + exe)
    r = subprocess.run([go, "build", "-o", str(gobin), "."],
                       cwd=str(ROOT / "hybrid" / "go_scheduler"),
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("go build 失败：" + (r.stderr or "")[-500:])
    return {"go": str(gobin)}


@pytest.fixture(scope="session")
def cpp_worker(tmp_path_factory):
    """编译参考 C++ worker（hybrid/cpp/cpu_worker.cpp）；没有 g++ 时 skip。"""
    gxx = _cxx()
    if not gxx:
        pytest.skip("缺少 g++，跳过 C++ worker 相关测试")
    out = tmp_path_factory.mktemp("native_bin")
    exe = "cpu_worker.exe" if os.name == "nt" else "cpu_worker"
    worker = out / exe
    # 源文件用相对路径（cwd=hybrid/cpp）：Windows 上 MSYS g++ 对非 ASCII 路径参数不稳
    r = subprocess.run(
        [gxx, "-O3", "-std=c++17", "-o", str(worker), "cpu_worker.cpp"],
        cwd=str(ROOT / "hybrid" / "cpp"), capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("g++ build cpu_worker 失败：" + (r.stderr or "")[-500:])
    return str(worker)
