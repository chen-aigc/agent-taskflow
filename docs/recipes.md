# 场景模板（可复制改写）

这些模板都只依赖 taskflow 核心（标准库）。代码块可按需要直接改成自己的业务函数；示例中的“假 LLM / 本地文件”都是可替换占位实现。

## 模板 1：LLM 多步任务（带预算、缓存与人工审批）

适合：内容生成、报告整理、Agent 多步调用。重点是 **贵的调用只跑一次、失败可重试、超出预算立即停、发出前人工把关**。

```python
from taskflow import Runner, Step, StepResult, WAITING

# 替换成真实模型调用：返回 (文本, tokens, cost_si)
def call_llm(prompt):
    return "[fake] " + prompt[:80], 800, 2000

def plan(payload):
    topic = payload["context"]["topic"]
    text, tokens, cost = call_llm("规划：" + topic)
    return StepResult(data={"outline": text}, tokens=tokens, cost_si=cost, source="llm")

def draft(payload):
    outline = payload["prior"]["plan"]["outline"]
    text, tokens, cost = call_llm("草稿：" + outline)
    return StepResult(data={"draft": text}, tokens=tokens, cost_si=cost, source="llm")

def review(payload):
    # 人工审批门：首次返回 WAITING；批准后带 approved/note 重新执行
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"final": payload["prior"]["draft"]["draft"],
                            "note": payload.get("note", "")}, source="manual")

steps = [
    Step("plan", plan, needs=[], retries=2, cache=True),
    Step("draft", draft, needs=["plan"], retries=2, cache=True),
    Step("review", review, needs=["draft"]),
]

r = Runner(
    steps,
    "runs/llm-task",
    context={"topic": "季度复盘"},
    cache_dir="runs/llm-task/cache.jsonl",
    token_budget=50_000,
    cost_budget_si=200_000,
)
st = r.run()
# 首次通常停在 waiting/review；用 CLI 或脚本审批：
#   runner.approve("可以发出", by="alice")
# 也可以直接改结果：runner.approve("改好了", by="alice", data={"final": "...", "note": "已修订"})
st = r.run()
print(st.status, r.result_of("review"))
```

要点：

- `cache=True` 只给纯/幂等且贵的步骤（相同输入不重复扣费）；带随机性/时间的步骤不要开，或把随机种子放进 `context`/`version`。
- `token_budget` / `cost_budget_si` 可放在 `Runner`（任务级）或 `Step`（单步）；超限后任务 `failed` 且有粘性。
- 审批用 `WAITING`；`approve(note, by, data=...)` 支持直接覆盖该步结果（`source="manual"`，记录 `manual_by`/`manual_note`）。

## 模板 2：批量本地文件（动态 fan-out + 续跑）

适合：批量校验、批量转码、批量摘要。`Step(fanout=...)` 在运行时按前序结果展开 items，并发处理后按原顺序聚合成列表；整批是一个幂等步骤。

```python
import hashlib
from pathlib import Path
from taskflow import Runner, Step, StepResult

def list_files(payload):
    root = Path(payload["context"]["root"])
    files = sorted(p for p in root.iterdir() if p.is_file())
    return StepResult(data=[str(p) for p in files])

def digest_one(payload):
    p = Path(payload["item"])
    return StepResult(data={"path": p.name, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()})

def summarize(payload):
    rows = payload["prior"]["digests"]
    return StepResult(data={"count": len(rows), "rows": rows})

steps = [
    Step("list", list_files, needs=[]),
    Step("digests", digest_one, needs=["list"],
         fanout=lambda p: p["prior"]["list"], fanout_workers=4),
    Step("summary", summarize, needs=["digests"]),
]

r = Runner(steps, "runs/batch-files", context={"root": "./input"})
st = r.run()
print(st.status, r.result_of("summary")["count"])
```

要点：

- `items_fn(payload)` 必须返回 `list`/`tuple`；每个 item 的 payload 额外带 `item`/`index`/`total`。
- 任一 item 异常会让整个步骤按 `retries` 重试（重跑整批）；也可在 `fanout` 步骤外再加 `fallback`。
- 结果来源是 `fanout`；列表顺序与 items 顺序一致，与线程完成顺序无关。

## 模板 3：子流程编排 + 审批通知 + 指标

适合：一个父任务里复用一组标准子步骤（如“检查 → 生成 → 校验”），并希望在等待人工确认时收到通知、运行中用指标观测。

```python
from taskflow import Runner, Step, StepResult, WAITING

def check(payload):
    return StepResult(data={"ok": True})

def build(payload):
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"artifact": "build-001"})

def sub_steps(payload):
    # 子流中可以用 q["context"]["prior"] 读取父步骤结果
    return [
        Step("s_check", check, needs=[]),
        Step("s_build", build, needs=["s_check"]),
    ]

def parent_join(payload):
    return StepResult(data={"sub": payload["prior"]["run_sub"]})

steps = [
    Step("seed", lambda p: StepResult(data={"n": 1}), needs=[]),
    Step("run_sub", subflow=sub_steps, needs=["seed"]),
    Step("join", parent_join, needs=["run_sub"]),
]

r = Runner(steps, "runs/subflow-demo")
st = r.run()          # 子流停在 s_build → 父步骤 waiting
print(st.status, st.waiting_step)
r.approve("可以构建", by="alice")
st = r.run()
print(st.status, r.result_of("join"))
```

审批通知（可选）：把 `Runner(..., notify_url="http://127.0.0.1:8787/hook", notify_timeout=3.0)` 配上，默认在 `wait` / `approve` / `rejected` 时 POST JSON（`event`、`task`、`step`、`note`、`by` 等字段）；失败只写 trace，不影响任务。可用一个最小本地接收器调试：

```python
import http.server

class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        print(body.decode("utf-8"))
        self.send_response(200); self.end_headers()
    def log_message(self, *args):
        pass

http.server.HTTPServer(("127.0.0.1", 8787), Hook).serve_forever()
```

指标：运行后执行 `python -m taskflow metrics runs/subflow-demo --format prometheus`，或 `--out metrics.prom` 原子写入文件；代码里可用 `Runner.metrics()` / `Runner.metrics_prometheus()`。

## 模板 4：本地 Go / native 计算（可选）

需要重计算时，把步骤换成 job（无 Go 时自动走 `PyScheduler`；有 Go 更快）：

```python
from taskflow import GoScheduler, Runner, Step, StepResult

steps = [
    Step("a", None, needs=[], job={"kind": "primes", "n": 2_000_000}),
    Step("b", None, needs=[], job={"kind": "primes", "n": 3_000_000}),
    Step("merge", lambda p: StepResult(data={"counts": [p["prior"]["a"]["count"], p["prior"]["b"]["count"]]}),
         needs=["a", "b"]),
]
with GoScheduler("hybrid/bin/go_scheduler.exe", workers=2) as sched:  # Linux/macOS 去掉 .exe
    r = Runner(steps, "runs/go-demo", scheduler=sched, max_workers=2)
    print(r.run().status, r.result_of("merge"))
```

自定义 C++/CUDA/GPU worker 见 [worker-protocol.md](worker-protocol.md)、[hybrid.md](hybrid.md) 与 `examples/`。

## 常见改造点

| 需求 | 做法 |
|---|---|
| 失败重试/退避 | `Step(..., retries=3, retry_delay=1.0, retry_backoff=2.0)` |
| 失败降级 | `Step(..., fallback=fn)`（fallback 结果不写缓存） |
| 条件执行 | `Step(..., when=lambda p: p["prior"]["flag"])`；为假时记录 `source="skipped"`、data=None |
| 定时/外部触发 | 本运行时只负责单次任务执行；用系统计划任务/你自己的调度器按 workdir 拉起 `Runner.run()` 即可（本库不做常驻调度服务） |
| 长任务可观测 | `on_event=fn`、`events_max`、CLI `events --follow`、`metrics`；等待人工可用 `wait_timeout` 防无限挂起 |
| 需要加固边界 | 工作目录设为私有；不要把不受信 worker/代码接入；边界见 [security.md](security.md) |
