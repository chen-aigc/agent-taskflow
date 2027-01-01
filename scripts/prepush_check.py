#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""推送前本地检查：whitespace、文档链接/代码块、pytest、Go vet/test（有 Go 时）。

用法（仓库根目录）：
    python scripts/prepush_check.py
    python scripts/prepush_check.py --skip-tests   # 仅改文档时的快速检查

不替代 CI；检查通过后再 push，并在 push 后确认三平台 CI 结果。
"""
import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run_step(name, cmd, env=None):
    print("\n== %s ==" % name, flush=True)
    print("$", " ".join(str(c) for c in cmd), flush=True)
    try:
        rc = subprocess.run(cmd, cwd=str(ROOT), env=env).returncode
    except FileNotFoundError:
        print("  [SKIP] command not found:", cmd[0], flush=True)
        return None
    if rc != 0:
        print("  [FAIL] %s (exit %d)" % (name, rc), flush=True)
    else:
        print("  [OK] %s" % name, flush=True)
    return rc


def check_git_whitespace():
    print("\n== git whitespace ==", flush=True)
    failed = False
    for label, args in (
        ("working tree", ["git", "diff", "--check"]),
        ("index", ["git", "diff", "--cached", "--check"]),
        ("last commit", ["git", "show", "--check", "--format=", "HEAD"]),
    ):
        r = subprocess.run(args, cwd=str(ROOT), capture_output=True, text=True)
        if r.returncode != 0:
            failed = True
            print("  [FAIL] %s" % label)
            out = (r.stdout or r.stderr or "").strip()
            if out:
                print(out[:2000])
        else:
            print("  [OK] %s" % label)
    return not failed


def check_docs():
    print("\n== docs links / fences ==", flush=True)
    files = [ROOT / "README.md"] + sorted((ROOT / "docs").glob("*.md")) + [ROOT / "CHANGELOG.md"]
    bad = []
    for f in files:
        s = f.read_text(encoding="utf-8")
        base = f.parent
        # 逐行扫描并跳过围栏代码块/行内代码，避免把示例里的 [x](y) 误判为坏链接
        in_fence = False
        for line in s.splitlines():
            stripped = line.lstrip()
            if stripped.startswith(("```", "~~~")):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            line = re.sub(r"`[^`]*`", "", line)
            for m in re.finditer(r"!?\[[^\]]*\]\(([^)]*)\)", line):
                t = m.group(1).strip()
                if t.startswith("<") and ">" in t:
                    t = t[1:t.index(">")].strip()
                else:
                    t = t.split()[0] if t.split() else ""
                if not t or t.startswith(("http://", "https://", "mailto:", "tel:")):
                    continue
                path = t.split("#")[0]
                if not path:
                    continue
                if not (base / path).resolve().exists():
                    bad.append("%s -> %s" % (f.relative_to(ROOT), t))
        if s.count("```") % 2 != 0:
            bad.append("%s: unbalanced code fence" % f.relative_to(ROOT))
    if bad:
        print("  [FAIL] %d documentation issue(s):" % len(bad))
        for b in bad[:30]:
            print("   ", b)
        return False
    print("  [OK] %d markdown files: local links resolve, fences balanced" % len(files))
    return True


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-tests", action="store_true", help="skip pytest (docs-only fast check)")
    ap.add_argument("--skip-go", action="store_true", help="skip Go vet/test")
    args = ap.parse_args()

    failed = []
    skipped = []
    if not check_git_whitespace():
        failed.append("git whitespace")
    if not check_docs():
        failed.append("docs links/fences")

    if not args.skip_tests:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
        r = run_step("pytest", [sys.executable, "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider"], env=env)
        if r not in (0, None):
            failed.append("pytest")
    else:
        print("\n== pytest ==\n  [SKIP] --skip-tests", flush=True)
        skipped.append("pytest (--skip-tests)")

    go = shutil.which("go")
    if args.skip_go or not go:
        print("\n== Go ==\n  [SKIP] %s" % ("--skip-go" if args.skip_go else "go not found"), flush=True)
        skipped.append("go vet/test (%s)" % ("--skip-go" if args.skip_go else "go not found"))
    else:
        r = run_step("go vet", [go, "vet", "-C", "hybrid/go_scheduler", "./..."])
        if r not in (0, None):
            failed.append("go vet")
        r = run_step("go test", [go, "test", "-C", "hybrid/go_scheduler", "-count=1", "./..."])
        if r not in (0, None):
            failed.append("go test")

    print("\n===== pre-push check summary =====")
    if skipped:
        print("SKIPPED (not run):", ", ".join(skipped))
    if failed:
        print("FAILED:", ", ".join(failed))
        print("Do not push until fixed.")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
