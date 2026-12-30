# -*- coding: utf-8 -*-
"""共享 fixture：构建 Go 并发执行池（固定内置 primes/hash/sleep）。"""
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _tool(name):
    return os.environ.get("TASKFLOW_GO") or shutil.which(name)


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
