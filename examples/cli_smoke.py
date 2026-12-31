# -*- coding: utf-8 -*-
"""跨平台 CLI smoke：验证 `python -m taskflow --help` 与安装后的 `taskflow` console script。"""
import shutil
import subprocess
import sys
from pathlib import Path


def _run(argv):
    r = subprocess.run(list(argv), capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        raise SystemExit("FAIL %r rc=%s stdout=%r stderr=%r"
                         % (argv, r.returncode, r.stdout[-500:], r.stderr[-500:]))
    return r.stdout


out = _run([sys.executable, "-m", "taskflow", "--help"])
assert "inspect" in out and "approve" in out, out
exe = shutil.which("taskflow")
if exe is None:
    base = Path(sys.executable).parent
    name = "taskflow.exe" if sys.platform == "win32" else "taskflow"
    for cand in (base / name, base / "Scripts" / name, base / "bin" / name):
        if cand.is_file():
            exe = str(cand)
            break
assert exe is not None, "console script 'taskflow' 不在 PATH（pip install 应安装入口）"
out2 = _run([exe, "--help"])
assert "inspect" in out2 and "approve" in out2, out2
print("CLI smoke ok:", exe)
