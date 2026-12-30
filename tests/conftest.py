# -*- coding: utf-8 -*-
"""共享 fixture：构建混血组件（C++ cpu_worker / Go go_scheduler）与测试用的异常输出 worker。"""
import os
import shlex
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

_FLOOD_SRC = r"""
#include <cstdio>
#include <cstring>
int main(int argc, char** argv) {
    char line[1024];
    if (argc > 1 && std::strcmp(argv[1], "stderr") == 0) {
        for (int i = 0; i < 1024; ++i) line[i] = 'E';
        for (int k = 0; k < 4096; ++k) std::fwrite(line, 1, 1024, stderr);   // 4 MiB
        return 0;
    }
    for (int i = 0; i < 1024; ++i) line[i] = 'A';
    for (int k = 0; k < 65536; ++k) std::fwrite(line, 1, 1024, stdout);      // 64 MiB
    return 0;
}
"""


def _tool(name):
    if name == "g++":
        env = os.environ.get("TASKFLOW_GPP")
    elif name == "go":
        env = os.environ.get("TASKFLOW_GO")
    else:
        env = None
    return env or shutil.which(name)


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    gpp = _tool("g++")
    go = _tool("go")
    if not gpp or not go:
        pytest.skip("缺少 g++ 或 go，跳过混血集成/安全测试")
    out = tmp_path_factory.mktemp("hybrid_bin")
    exe = ".exe" if os.name == "nt" else ""
    cpp = out / ("cpu_worker" + exe)
    gobin = out / ("go_scheduler" + exe)
    # 默认 -O3；CI/安全验证可用 TASKFLOW_CXXFLAGS 换成 -O1 -D_GLIBCXX_ASSERTIONS 等加固构建
    cxxflags = shlex.split(os.environ.get("TASKFLOW_CXXFLAGS", "")) or ["-O3"]
    r = subprocess.run([gpp, "-std=c++17", *cxxflags, "-o", str(cpp),
                        str(ROOT / "hybrid" / "cpp" / "cpu_worker.cpp")],
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("g++ 构建失败：" + (r.stderr or "")[-300:])
    r = subprocess.run([go, "build", "-o", str(gobin), "."],
                       cwd=str(ROOT / "hybrid" / "go_scheduler"),
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("go build 失败：" + (r.stderr or "")[-500:])
    return {"cpp": str(cpp), "go": str(gobin), "gpp": gpp}


@pytest.fixture(scope="session")
def flood_worker(built, tmp_path_factory):
    """异常输出 worker：默认向 stdout 写 64MiB；参数为 stderr 时向 stderr 写 4MiB。"""
    out = tmp_path_factory.mktemp("flood_worker")
    src = out / "flood.cpp"
    src.write_text(_FLOOD_SRC, encoding="utf-8")
    exe = ".exe" if os.name == "nt" else ""
    bin_path = out / ("flood" + exe)
    r = subprocess.run([built["gpp"], "-O2", "-std=c++17", "-o", str(bin_path), str(src)],
                       capture_output=True, text=True)
    if r.returncode != 0:
        pytest.skip("flood worker 构建失败：" + (r.stderr or "")[-300:])
    return str(bin_path)
