# -*- coding: utf-8 -*-
"""taskflow 基准。用法：python bench.py <src> <label> <out.json> [fast]

fast：Runner(fsync=False)（进程崩溃安全；掉电可能丢尾部，靠重跑补齐）。
"""
import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

SRC, LABEL, OUT = sys.argv[1], sys.argv[2], Path(sys.argv[3])
FAST = len(sys.argv) > 4 and sys.argv[4] == "fast"
sys.path.insert(0, SRC)
from taskflow import Runner, Step, StepResult, WAITING, RunStore  # noqa: E402

ROOT = Path(tempfile.mkdtemp(prefix="tf_bench_%s_" % LABEL))
R = {"fast": FAST}


def mk_runner(steps, d, context=None):
    return Runner(steps, d, context=context, fsync=not FAST)


def one_step(i, size):
    def fn(payload):
        return StepResult(data={"i": i, "pad": "x" * size}, tokens=1)
    return fn


def dirsize(p):
    return sum(f.stat().st_size for f in Path(p).rglob("*") if f.is_file())


# 1) 长链路 1KB/步
R["chain"] = []
for n in (200, 400, 800, 1600):
    d = ROOT / ("chain_%d" % n)
    steps = [Step("s%04d" % i, one_step(i, 1024)) for i in range(n)]
    t0 = time.perf_counter()
    st = mk_runner(steps, d).run()
    dt = time.perf_counter() - t0
    R["chain"].append({"n": n, "sec": round(dt, 3), "state_kb": round(dirsize(d) / 1024, 1)})

# 2) 200 步 × 100KB
d = ROOT / "wide_100k"
steps = [Step("s%04d" % i, one_step(i, 100 * 1024)) for i in range(200)]
t0 = time.perf_counter()
st = mk_runner(steps, d).run()
R["wide_200x100k"] = {"sec": round(time.perf_counter() - t0, 3), "state_mb": round(dirsize(d) / 1048576, 2)}

# 3) 幂等复跑（800 步；已完成重扫）
d = ROOT / "chain_800"
steps = [Step("s%04d" % i, one_step(i, 1024)) for i in range(800)]
t0 = time.perf_counter()
st = mk_runner(steps, d).run()
R["rerun_800_idempotent"] = {"sec": round(time.perf_counter() - t0, 3), "status": st.status}

# 4) 单步 50MB 结果 + 幂等复跑
d = ROOT / "huge_50"
big = "z" * (50 * 1024 * 1024)
steps = [Step("huge", lambda p: StepResult(data={"blob": big}, tokens=5))]
t0 = time.perf_counter()
st = mk_runner(steps, d).run()
dt1 = time.perf_counter() - t0
t0 = time.perf_counter()
st2 = mk_runner(steps, d).run()
dt2 = time.perf_counter() - t0
R["huge_50mb"] = {"run_sec": round(dt1, 3), "rerun_sec": round(dt2, 3),
                  "state_mb": round(dirsize(d) / 1048576, 1)}

# 5) 200 个串行 WAITING gate
n = 200
d = ROOT / "gates_200"


def gate(i):
    def fn(payload):
        if not payload.get("approved"):
            return WAITING
        return StepResult(data={"gate": i})
    return fn


steps = [Step("gate%04d" % i, gate(i)) for i in range(n)]
t0 = time.perf_counter()
r = mk_runner(steps, d)
st = r.run()
cnt = 0
while st.status == "waiting":
    cnt += 1
    r.approve("ok-%d" % cnt)
    r.run()
    st = r.state
R["gates_200"] = {"sec": round(time.perf_counter() - t0, 3), "count": cnt}

# 6) 1600 步 state 重载时间
d = ROOT / "chain_1600"
t0 = time.perf_counter()
loaded = RunStore(d).load()
R["load_1600"] = {"sec": round(time.perf_counter() - t0, 3), "steps": len(loaded.steps)}

OUT.write_text(json.dumps({"label": LABEL, "src": SRC, "result": R}, ensure_ascii=False, indent=2), encoding="utf-8")
print("BENCH_DONE", LABEL, json.dumps(R, ensure_ascii=False))
shutil.rmtree(ROOT, ignore_errors=True)
