# 5 分钟上手

目标：从零跑出一个本地任务，看到 **人工审批、修改审批结果、断点续跑、成本记录、CLI 指标导出** 都能工作。

前置：Python `>= 3.9`，不需要第三方 Python 库；在仓库根目录安装一次：

```bash
pip install -e .
```

> 没有 Go 也能跑；只有使用内置 `primes` / `hash` / `sleep` job 或 native worker 时才需要 Go（见 [hybrid.md](hybrid.md)）。

## 1. 最小任务：两个步骤 + 幂等复跑

新建 `demo.py`：

```python
from taskflow import Runner, Step, StepResult

calls = []

def make(name, fn):
    def wrapped(payload):
        calls.append(name)
        return StepResult(data=fn(payload))
    return wrapped

steps = [
    Step("double", make("double", lambda p: 21), needs=[]),
    Step("inc", make("inc", lambda p: p["prior"]["double"] + 1), needs=["double"]),
]

r = Runner(steps, "runs/demo")
st = r.run()
print(st.status, st.steps["inc"]["data"])   # done 22
# 再跑一次：已完成步骤按 key 跳过，calls 不会重复追加
Runner(steps, "runs/demo").run()
print("calls =", calls)                     # ['double', 'inc']
```

运行：

```bash
python demo.py
```

第二次 `run()`（无论同进程还是新进程）会跳过已完成的 `double` / `inc`，只补未完成步骤。查看状态与指标：

```bash
python -m taskflow inspect runs/demo
python -m taskflow inspect runs/demo --json
python -m taskflow metrics runs/demo --format prometheus
```

`metrics` 只读导出指标；加 `--out metrics.prom` 可原子写入文件（适合本地 node_exporter textfile collector）。

## 2. 人工审批：返回 WAITING，批准后再继续

```python
from taskflow import Runner, Step, StepResult, WAITING

def gate(payload):
    if not payload.get("approved"):
        return WAITING
    # 也可以读取 payload["note"] / payload["approved_by"]（如由调用方传入）
    return StepResult(data="original")

r = Runner([Step("gate", gate, needs=[])], "runs/approval")
st = r.run()
print(st.status, st.waiting_step)   # waiting gate

r.approve("内容可以", by="alice")
st = r.run()
print(st.status, r.result_of("gate"))   # done original
```

注意：

- `approve()` 会把 `approved=True`、`note`、`approved_by` 写入状态；最终要由调用方脚本再次调用 `run()` 才继续执行。
- `reject()` 把任务置为 `failed`，适合退回修改。

## 3. 批准时修改步骤结果

审批人可以直接覆盖这一步的结果：后续步骤不执行 `gate` 的 `fn`，直接用覆盖值，并留下 `manual` 来源与审批人记录。

```python
r = Runner([Step("gate", lambda p: WAITING, needs=[])], "runs/edit")
print(r.run().status)                         # waiting
r.approve("改成人工修订稿", by="alice", data={"text": "人工修订稿"})
st = r.run()
print(st.status, r.result_of("gate"))         # done {'text': '人工修订稿'}
print(st.steps["gate"]["source"])             # manual
```

命令行等价写法（脚本再 `run()` 续跑）：

```bash
python -m taskflow approve runs/edit --note "改成人工修订稿" --by alice --data "{\"text\": \"人工修订稿\"}"
python -m taskflow approve runs/edit --note "..." --by alice --data-file payload.json
```

## 4. 成本预算与缓存

```python
from taskflow import Runner, Step, StepResult

def expensive(payload):
    return StepResult(data={"text": "草稿"}, tokens=1200, cost_si=3000, source="llm")

r = Runner(
    [Step("draft", expensive, needs=[], cache=True, retries=2)],
    "runs/budget",
    cache_dir="runs/budget/cache.jsonl",   # 注意：文件路径，不是目录
    token_budget=10_000,
    cost_budget_si=100_000,
)
st = r.run()
print(st.status, st.steps["draft"]["tokens"], st.steps["draft"]["cost_si"])
```

- `cache=True` 只给纯/幂等且贵的步骤开启；命中缓存跨 workdir 生效（共享同一个 `cache_dir`）。
- 超预算会置 `failed`，同一预算复跑仍失败（预算失败有粘性）。

## 5. 崩溃后继续跑

把第 1 步的 workdir 保留下来，进程崩溃后重新执行同一段脚本即可：已落 journal 的步骤按 key 跳过，只补未完成步骤。也可以在同进程里验证：

```bash
# 第一次运行，看到 done
python demo.py
# 模拟崩溃/重启：再运行一次，已完成的 double/inc 不会重新执行（可用 events/trace 观察到 skip_done）
python demo.py
```

更细的恢复流程（`state.json` 损坏、`state.json.bak`、journal 重放）见 [state-and-recovery.md](state-and-recovery.md)。

## 6. 查看等待中任务/跨进程审批

任务停在 `waiting` 时，可以用 CLI 从另一个进程审批（会获取 workdir 锁）：

```bash
python -m taskflow inspect runs/approval
python -m taskflow approve runs/approval --note "可以" --by alice
python -m taskflow events runs/approval --tail 20
```

## 7. 下一步

- 需要 Python 步骤硬超时/硬取消：`Step("name", module_level_fn, process=True, timeout=30)`（`fn` 必须可 pickle、模块级函数，见 [api-reference.md](api-reference.md) `process` 参数）；调度器可运行期 `resize(n)` 动态扩缩容
- 真实场景模板（LLM 多步、批量文件、子流程 + 通知）：[recipes.md](recipes.md)
- 条件分支 `Step.when`、动态 `Step.fanout`、子工作流 `Step.subflow`：见 [api-reference.md](api-reference.md) 与 [recipes.md](recipes.md)
- 并行与混血执行：`Runner(..., max_workers=N, scheduler=GoScheduler(...))`；无 scheduler 时 job 步骤自动走 `PyScheduler`
- 完整 API 与边界：[README.md](../README.md)、[api-reference.md](api-reference.md)、[state-and-recovery.md](state-and-recovery.md)

## 常见问题

| 现象 | 处理 |
|---|---|
| `状态不是 waiting，无需 approve` | 先 `inspect` 看状态；只有 `waiting` 能 approve/reject |
| `workdir 正被另一个 Runner 占用` | 同一目录只允许一个写者；等正在运行的进程结束，或换 workdir |
| job 步骤提示缺少 Go | 不用 Go 也能跑（自动 `PyScheduler`）；要 Go 内置算子则按 README 构建 `hybrid/bin/go_scheduler` |
| 改了步骤代码但复跑没变 | 已有步骤按 key 跳过；提升 `Step(..., version=2)` 或换 `context` 才能触发重跑 |
| 想看某一步为什么这样花钱 | `python -m taskflow events <workdir>` 与 `inspect --json`；`trace` 事件记录 `step_ok`/`retry`/`cache_hit` 等 |
