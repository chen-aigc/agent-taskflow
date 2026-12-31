# -*- coding: utf-8 -*-
"""C++ cpu_worker 参数模糊测试：固定边界用例 + 随机 argv；可配合 ASan/UBSan 构建。

用法：
    python benchmarks/hybrid_cpp_fuzz.py --bin /tmp/cpu_worker_san --iterations 200 --seed 20261231

断言：
    · 退出码只能是 0（成功）或 2（参数/范围错误）；其他（崩溃/超时）记为失败
    · stderr 不得出现 ASan/UBSan/LSan 报告（AddressSanitizer / runtime error: / LeakSanitizer）
    · rc=0 时 stdout 必须恰好一行合法 JSON，mode ∈ {primes, hash}
    · rc=2 时 stderr 非空
"""
import argparse
import json
import os
import random
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SANITIZER_RE = re.compile(
    r"(AddressSanitizer|UndefinedBehaviorSanitizer|LeakSanitizer|runtime error:|SUMMARY: .*Sanitizer)")

EDGE = [
    [], ["primes"], ["primes", "1000"], ["primes", "1000", "extra"],
    ["primes", "0"], ["primes", "1"], ["primes", "2"], ["primes", "-1"],
    ["primes", "+1000"], ["primes", " 1000"], ["primes", "0x10"], ["primes", "1e3"],
    ["primes", "3.0"], ["primes", "١٢٣"], ["primes", ""], ["primes", "1000000"],
    ["primes", "1000001"], ["primes", "999999999999999999999999"], ["PRIMES", "1000"],
    ["hash"], ["hash", "1"], ["hash", "1024", "3"], ["hash", "1024", "3", "x"],
    ["hash", "1", "0"], ["hash", "1", "-1"], ["hash", "1024", "100001"],
    ["hash", "50000000", "100001"], ["hash", "100000", "5"], ["hash", "abc", "3"],
    ["hash", "1024", "abc"], ["hash", "1", "1"], ["hash", "2", "2"],
    ["primes", "1000\x01"], ["primes", "1000\n"], ["质数", "1000"], ["primes", "1" * 80],
]
MODES = ["primes", "hash", "PRIMES", "Hash", "", "primes ", " primes", "--help", "-h",
         "primes;echo", "../../cpu_worker", "质数"]
TOKENS = ["0", "1", "2", "3", "10", "1000", "1024", "65535", "100000", "100001",
          "200000000", "200000001", "50000000", "50000001", "-1", "+1000", " 1000",
          "0x10", "1e3", "3.0", "1_000", "١٢٣", "999999999999999999999999999999",
          "\t5", "\n5", "", " ", "x" * 64]


def _heavy(args):
    """避免随机生成一个合法但耗时的组合（有效的大 primes/hash）。"""
    if len(args) == 2 and args[0] == "primes":
        try:
            return int(args[1].strip()) > 2_000_000
        except ValueError:
            return False
    if len(args) == 3 and args[0] == "hash":
        try:
            s, r = int(args[1].strip()), int(args[2].strip())
        except ValueError:
            return False
        return s * r > 50_000_000
    return False


def build_cases(iterations, seed):
    rng = random.Random(seed)
    cases = [list(x) for x in EDGE]
    for _ in range(iterations):
        if rng.random() < 0.15:
            # 保证一定数量的合法成功路径
            if rng.random() < 0.5:
                args = ["primes", str(rng.choice([2, 3, 10, 97, 1000, 10000, 500000]))]
            else:
                args = ["hash", str(rng.choice([1, 2, 16, 1024, 65536])),
                        str(rng.choice([1, 2, 3, 5]))]
        else:
            argc = rng.randint(0, 4)
            args = []
            for j in range(argc):
                if j == 0 and rng.random() < 0.65:
                    args.append(rng.choice(MODES))
                elif rng.random() < 0.65:
                    args.append(rng.choice(TOKENS))
                else:
                    args.append("".join(rng.choice("abcXYZ0123_ -+./\t") for _ in range(rng.randint(0, 24))))
        if _heavy(args):
            args = ["primes", "1000"] if args[0] == "primes" else ["hash", "1024", "3"]
        cases.append(args)
    return cases


def main():
    exe = ".exe" if os.name == "nt" else ""
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=str(ROOT / "hybrid" / "bin" / ("cpu_worker" + exe)))
    ap.add_argument("--iterations", type=int, default=200)
    ap.add_argument("--seed", type=int, default=20261231)
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    bin_path = Path(args.bin)
    if not bin_path.is_file():
        print("cpu_worker 不存在：%s" % bin_path)
        return 2
    cases = build_cases(max(0, args.iterations), args.seed)
    bad = []
    rc0 = rc2 = 0
    for argv in cases:
        try:
            # 用字节捕获再自行解码：Windows 上 C++ 的 stderr 可能混有 ANSI argv 字节，
            # text=True 的严格解码会让读取线程失败（返回 None），这里不能依赖它。
            p = subprocess.run([str(bin_path)] + argv, capture_output=True, timeout=15)
        except subprocess.TimeoutExpired:
            bad.append({"args": argv, "error": "timeout"})
            continue
        except OSError as exc:
            bad.append({"args": argv, "error": "OSError: %s" % exc})
            continue
        err_b, out_b = p.stderr or b"", p.stdout or b""
        err, out = err_b.decode("utf-8", "replace"), out_b.decode("utf-8", "replace")
        if p.returncode not in (0, 2) or SANITIZER_RE.search(err) or "Sanitizer" in err or "runtime error:" in err:
            bad.append({"args": argv, "rc": p.returncode, "stderr": err[:400], "stdout": out[:160]})
            continue
        if p.returncode == 0:
            lines = [ln for ln in out.splitlines() if ln.strip()]
            if len(lines) != 1:
                bad.append({"args": argv, "error": "stdout 行数 != 1", "stdout": out[:200]})
                continue
            try:
                data = json.loads(lines[0])
            except Exception as exc:  # noqa: BLE001
                bad.append({"args": argv, "error": "stdout 非 JSON: %s" % exc, "stdout": out[:200]})
                continue
            if not isinstance(data, dict) or data.get("mode") not in ("primes", "hash"):
                bad.append({"args": argv, "error": "JSON 缺少 mode", "stdout": out[:200]})
                continue
            rc0 += 1
        else:
            rc2 += 1
            if not err_b.strip():
                bad.append({"args": argv, "error": "rc=2 但 stderr 为空"})
    summary = {"bin": str(bin_path), "seed": args.seed, "iterations": max(0, args.iterations),
               "cases": len(cases), "rc0": rc0, "rc2": rc2, "bad": bad}
    print("cases=%d rc0=%d rc2=%d bad=%d seed=%d bin=%s"
          % (len(cases), rc0, rc2, len(bad), args.seed, bin_path))
    for item in bad[:5]:
        print("  BAD:", json.dumps(item, ensure_ascii=False)[:400])
    if args.out:
        Path(args.out).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
