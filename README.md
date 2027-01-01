# taskflow

单机、文件持久化的通用任务运行时。用 Python 定义步骤，用可替换的执行层跑 Python 函数、Go 内置算子或 native worker（C++ / CUDA / GPU）；核心不依赖第三方 Python 库，也不需要数据库、消息队列或 Web 服务。

English overview: [README.en.md](README.en.md)

- 适用版本：`0.16.x`（本目录源码）
- Python：`>= 3.9`
- 许可：MIT
- 验证记录：[docs/verification.md](docs/verification.md)

## 文档

上手：

| 文档 | 内容 |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | 5 分钟上手：安装 → 最小示例 → 审批/修改结果 → 指标 |
| [docs/recipes.md](docs/recipes.md) | 场景模板：LLM 多步、批量文件、子流程 + 通知、Go job |
| [README.en.md](README.en.md) | English overview / quick start |

技术参考（先看这五篇）：

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 组件划分、执行模型、幂等 key、并发与失败语义 |
| [docs/state-and-recovery.md](docs/state-and-recovery.md) | 目录布局、`state.json` / `steps.jsonl` / `events.jsonl` 格式、恢复与压缩 |
| [docs/worker-protocol.md](docs/worker-protocol.md) | 内置 job、oneshot / daemon worker 契约、超时与输出上限 |
| [docs/api-reference.md](docs/api-reference.md) | `Step` / `Runner` / `GoScheduler` / `PyScheduler` / `register_job_kind` 等 API |
| [docs/development.md](docs/development.md) | 本地构建、测试矩阵、代码约定与发布检查 |

专题与证据：

- [docs/design.md](docs/design.md)：设计背景与取舍
- [docs/hybrid.md](docs/hybrid.md)：Go 调度器、native worker、Python 保底实现细节
- [docs/performance.md](docs/performance.md)：基准与性能边界
- [docs/security.md](docs/security.md)：威胁模型、信任边界与安全测试
- [docs/gpu_verification.md](docs/gpu_verification.md)：CuPy / PyTorch CUDA / CUDA C++ 真机验证
- [docs/verification.md](docs/verification.md)：全量验证记录
- [docs/compatibility.md](docs/compatibility.md)：版本与兼容性策略
- [CONTRIBUTING.md](CONTRIBUTING.md)：参与贡献、开发检查与 PR 约定
- [SECURITY.md](SECURITY.md)：漏洞报告与信任边界摘要
- [docs/architecture.png](docs/architecture.png)、[docs/hybrid_architecture.png](docs/hybrid_architecture.png)：架构图

## 核心特性

- **步骤与 DAG**：`Step(name, fn, needs=[...])`；顺序、单机并行、以及 Python 步骤 + job 混血执行；`Step(..., when=cond)` 条件为假时跳过并记录 `source="skipped"`（data=None），下游照常执行；`Step(..., fanout=items_fn, fanout_workers=N)` 在运行时按 payload 展开 items 并并发 map（每个 item 的 payload 附 `item`/`index`/`total`），按序聚合为 data 列表（`source="fanout"`，整批仍是单个幂等步骤）；`Step(subflow=...)` 在步骤内运行嵌套子工作流（独立子目录状态，结果聚合为 `{子步骤名: data}`，`source="subflow"`，审批可向上透传）。
- **进程级隔离（可选）**：`Step(..., process=True)` 把普通 Python 步骤放到独立子进程执行：`timeout` / 任务级 deadline / `.cancel` / Runner 收尾都会杀掉子进程树（硬超时/硬取消）；`fn` 必须是可 pickle 的模块级函数（不能是闭包、lambda 或运行脚本 `__main__` 里的函数）。
- **幂等**：步骤 key 由步骤名、context、依赖结果指纹、`Step.version` 以及（job 步骤）规范化 job 规格与 worker 身份组成；已完成步骤按 key 跳过。
- **持久化**：`state.json` 原子写 + `steps.jsonl` 追加 journal；崩溃后从磁盘状态/键恢复；`state.json` 损坏时从 journal 重放。
- **重试与降级**：`retries`、`retry_delay/backoff/max_delay/jitter`、`fallback`、WAITING 人工审批。
- **人工审批增强**：`WAITING` → `approve(note, by, data=..., source="manual")` / `reject(note, by)`；`approve` 带 `data` 时直接以人工修订值作为该步结果落盘（不执行该步 fn/job，`source="manual"`，记录 `manual_by`/`manual_note`），下游 `prior` 读到修订值。
- **执行层可替换**：Go 原生内置 `primes/hash/sleep`、native worker（oneshot / daemon 热池，支持 `daemon_idle_ms` 空闲回收与可选 `progress` 流式进度）；无 Go 时自动回退 `PyScheduler`；运行期 Go 进程意外退出时 Runner 首次自动回退 `PyScheduler` 并续跑在途 job（写 `scheduler_fallback` 事件/trace）。
- **运行控制**：`task_timeout` / `run(timeout=)`、任务级 `token_budget` / `cost_budget_si`（`Step` 亦支持单步预算）、`wait_timeout` 等待超时、`on_event` 回调（可选异步 `on_event_async`）、`events_max` / `trace_max_rows` 保留上限、`metrics()` 指标快照；`python -m taskflow` 运维 CLI（含 `cache-stats`）。
- **CLI 审批通知**：`approve`/`reject` 支持 `--notify-url`（与 `--notify-timeout`），审批事件 POST JSON；失败只在 stderr 警告、不影响退出码/已落盘状态。
- **可观测与通知**：`Runner.metrics()` / `metrics_prometheus()`；CLI `metrics <workdir> [--format json|prometheus] [--out FILE]`（只读导出，`--out` 原子写文件）；`Runner(notify_url=..., notify_timeout=..., notify_events=...)` 审批/任务 webhook 通知（默认 `wait`/`approve`/`rejected`，POST JSON；失败只写 trace `notify_error`，不影响任务）。
- **可选 GPU/native 计算**：C++ worker、CuPy、PyTorch CUDA、CUDA C++ 参考 worker；核心不依赖这些库。

## 安装与构建

仅使用 Python 编排时：

```bash
pip install -e .
```

可选构建 Go 调度器 + C++ 参考 worker：

```powershell
# Windows
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
```

```bash
# Linux / macOS / MSYS
sh hybrid/build.sh
```

- Go 组件需要 Go 1.21+；`hybrid/bin/` 为构建产物（不入库）。
- 没有 Go 时可运行 job 步骤，自动使用 `PyScheduler`（内置算子受 GIL 限制，native worker 仍以子进程并行）。
- CUDA C++ 参考 worker 的编译与验证见 [docs/gpu_verification.md](docs/gpu_verification.md)。

## 最小示例

```python
from taskflow import Runner, Step, StepResult, WAITING

def plan(payload):
    return StepResult(data={"shots": 4})

def draft(payload):
    if not (payload["prior"].get("plan")):
        raise RuntimeError("缺少 plan")
    return StepResult(data={"text": "草稿"}, tokens=1200, source="llm")

def review(payload):
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"ok": True}, source="manual")

steps = [
    Step("plan", plan, needs=[]),
    Step("draft", draft, needs=["plan"], retries=3, cache=True),
    Step("review", review, needs=["draft"]),
]

r = Runner(steps, "runs/task-1", cache_dir="runs/task-1/cache.jsonl")
st = r.run()          # WAITING
r.approve("内容可以")
# 也可在批准时直接修改该步结果：r.approve("改好了", by="alice", data={"text": "修订稿"})
st = r.run()          # DONE
```

步骤收到的 payload 固定包含 `context`、`prior`、`approved`、`note`；返回值可以是 `StepResult`、可 JSON 序列化的值，或 `WAITING`。详见 [docs/api-reference.md](docs/api-reference.md)。

## 内置 job 与自定义 worker

```python
import sys
from taskflow import GoScheduler, Runner, Step, StepResult

steps = [
    Step("plan", lambda p: StepResult(data={"n": 5_000_000}), needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 2_000_000}),
    Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 3_000_000}),
    Step("merge", lambda p: StepResult(data={"deps": sorted(p["prior"])}), needs=["p1", "p2"]),
]

go_bin = "hybrid/bin/go_scheduler.exe" if sys.platform == "win32" else "hybrid/bin/go_scheduler"
with GoScheduler(go_bin, workers=4) as sched:
    r = Runner(steps, "runs/go-1", scheduler=sched, max_workers=4)
    print(r.run().status, r.result_of("merge"))
```

内置 job 规格：

| job | 含义 | 范围 / 输出 |
|---|---|---|
| `{"kind": "primes", "n": N}` | `<= N` 的素数计数与总和 | `2 <= N <= 200,000,000` |
| `{"kind": "hash", "size": S, "rounds": R}` | FNV-1a 64，字节模式 `(i*31+7)&0xff` | `1 <= S <= 50,000,000`，`1 <= R <= 100,000` |
| `{"kind": "sleep", "ms": M}` | 可取消等待（测试/调度用） | `0 <= M <= 3,600,000` |

自定义 worker 通过 `register_job_kind(...)` 注册；完整契约、JSON 报文、错误语义见 [docs/worker-protocol.md](docs/worker-protocol.md)，参考实现：`hybrid/cpp/cpu_worker.cpp`、`hybrid/cpp/cuda_worker.cu`、`examples/gpu_worker_cupy.py`、`examples/gpu_worker_torch.py`。

## 执行模型概要

| 模式 | 触发条件 | 调度行为 |
|---|---|---|
| 顺序 | `max_workers=1`、无 job 步骤 | 按 `steps` 顺序执行；`needs=None` 依赖全部前序 |
| 单机并行 DAG | `max_workers>1`、无 job 步骤 | `needs` 声明依赖；就绪队列 + 有界线程池；要求 `key_scheme=2` |
| 混血（Python + job） | 存在 job 步骤 | Python 步骤与 job 作业合计在途 ≤ `max_workers`；需要 scheduler，缺省自动 `PyScheduler` |

- `needs` 只能引用列表中更早的步骤；重名、重复依赖在 `Runner` 初始化时拒绝。
- 失败或 WAITING 后不再提交新步骤，等待在途步骤收尾；已完成步骤始终落 journal。
- `Step.timeout` 默认对 Python 是软超时（抛 `TimeoutError`，线程可能继续运行）；`Step(process=True)` 时是子进程硬超时（到点杀子进程树）；对 job 是硬超时（到点取消/杀进程树）。
- 任务级超时/预算/审批等边界见 [docs/architecture.md](docs/architecture.md)。

## 持久化目录

```text
<workdir>/
├── state.json      # 任务级小字段；原子写（临时文件 + os.replace）
├── state.json.bak  # 最近成功保存的状态副本（state.json 损坏/缺失时优先恢复任务级字段）
├── steps.jsonl     # 步骤结果 journal；追加写，每步一行
├── events.jsonl    # 运行事件；追加写
├── .lock           # 单写者锁文件（OS 锁只在运行期间持有；文件可能保留）
├── .cancel         # 可选：CLI cancel 写给运行中任务的取消请求（Runner 消费后删除）
├── .pause          # 可选：CLI pause 写给运行中任务的暂停请求（Runner 消费后删除）
├── cache.jsonl     # 可选动作缓存；由 Runner(cache_dir=...) 指定
└── trace.jsonl     # 可选轨迹文件；由 Runner(trace_path=...) 指定
```

`state.json` / `steps.jsonl` 的字段与恢复规则见 [docs/state-and-recovery.md](docs/state-and-recovery.md)。旧任务（`key_scheme=1`）可用 `scripts/migrate_state_v1_to_v2.py` 离线迁移到新格式（用法与安全校验见该文档 §6）。

## 运行控制与运维

```python
r = Runner(
    steps, "runs/task-1",
    task_timeout=60, token_budget=100_000, cost_budget_si=2_000_000,
    on_event=lambda name, fields: print(name, fields),
)
r.run(timeout=30)      # 覆盖 task_timeout；到点停止提交并取消在途 job
```

```bash
python -m taskflow inspect runs/task-1 [--json]
python -m taskflow approve runs/task-1 --note "可以" --by "alice"
python -m taskflow reject  runs/task-1 --note "退回修改" --by "alice"
python -m taskflow cancel  runs/task-1 --note "不需要了"
python -m taskflow pause   runs/task-1 --note "稍后再继续"
python -m taskflow resume  runs/task-1
python -m taskflow list    runs/
python -m taskflow cache-stats runs/task-1/cache.jsonl [--json]
python -m taskflow cache-prune runs/task-1/cache.jsonl [--max-entries N] [--ttl-seconds S] [--apply]
python -m taskflow gc runs/ --older-than-days 7 [--status done,failed] [--apply]
python -m taskflow events  runs/task-1 --tail 20 --follow
python -m taskflow trim-events runs/task-1 --keep 1000
python -m taskflow compact runs/task-1
```

CLI 只读写 workdir 文件，不执行步骤；`approve`/`cancel`/`trim-events`/`compact` 获取 workdir 锁；`gc` 默认只预览候选，只有显式 `--apply` 才删除符合条件的已结束任务（默认 `done,failed` 且最后更新超过 N 天；busy/unreadable 跳过；删除不可恢复）。`cancel` 对运行中任务写 `.cancel` 请求（Runner 在步骤间/调度循环检查，Python 在跑线程为软放弃；无法强制终止）；对 waiting 任务直接置 `failed`（错误 `任务已取消`）；未运行且非 waiting 返回 1。`pause` 对运行中任务写 `.pause` 请求：Runner 停止提交新步骤，等在途步骤收尾后把状态置 `paused`；`resume` 把 `paused` 置回 `running`（再用脚本 `run()` 续跑；`paused` 状态直接 `run()` 也会续跑）。`approve`/`reject` 支持 `--by` 记录审批人（`approve` 写入 `waiting_input.approved_by` 与事件/trace；`reject` 写入事件/trace）；`reject` 把 waiting 置 `failed`（错误 `人工拒绝[：note]`）并清空审批字段，之后可修改再 `run()` 重新进入等待。`list` 只读扫描目录，不影响任务。

## 边界

- **单机单写者**：一个 workdir 同时只允许一个 `Runner`；没有多机/多用户/分布式调度、HTTP API、Web UI、RBAC。
- **信任模型**：workdir 与 worker 是受信范围；状态/缓存/审批无签名；worker 代码不是沙箱；不强制 CPU/内存/磁盘/GPU 显存配额。
- **Python 步骤默认超时/取消是软超时**；`Step(process=True)` 用独立子进程提供硬超时/硬取消（杀子进程树，`fn` 须可 pickle，不适用于闭包/lambda/`__main__` 函数）；外部 `cancel` 为协作式请求（顺序模式在步骤间检查，并行/混血放弃在跑 Python 线程并取消在途 job）；`pause` 也是协作式的：停止提交新步骤、等已在跑步骤/在途 job 收尾后进入 `paused`（不会中断在途工作）；硬超时/进程树回收同样覆盖 Go job / native worker。调度器支持运行期 `resize(n)` 动态扩缩容（Go/Python 双引擎）。
- **持久化是文件级**：`fsync=True`（默认）牺牲部分吞吐换取掉电安全；`fsync=False` 可能丢尾部。
- **大结果内联**：步骤结果写入 journal 并驻留内存，GB 级结果应写文件后传路径。
- **不做的平台功能**：多租户、跨机调度、调度器 UI、连接器生态、GPU 资源配额。taskflow 的定位是嵌入式执行内核，不是平台替代品。

## 仓库结构

```text
src/taskflow/
  runner.py        Step / StepResult / Runner / WAITING / 重试 / 并行 / 混血
  state.py         TaskState / RunStore：state.json、steps.jsonl、events.jsonl、锁、恢复
  cache.py         fingerprint / chain_fingerprint / Cache
  trace.py         Trace 轨迹
  jobs.py          JobKind 注册、内置 job 校验、wire 转换、worker 身份
  hybrid.py        GoScheduler / open_scheduler
  py_scheduler.py  PyScheduler（纯 Python 保底）与 daemon 热池
  cli.py           inspect / metrics / approve / reject / cancel / pause / resume / list / cache-stats / cache-prune / gc / events / trim-events / compact
  __main__.py      python -m taskflow
hybrid/
  go_scheduler/    Go 并发池（内置算子 + native oneshot/daemon）
  cpp/             cpu_worker.cpp（参考 native worker）、cuda_worker.cu（CUDA 参考 worker）
examples/          各能力可运行示例与 GPU/CUDA worker demo
benchmarks/        基准、压力、race、fuzz、soak
tests/             pytest 测试
docs/              设计与技术参考、验证记录、架构图
README.en.md       English overview / quick start
CONTRIBUTING.md   贡献指南
SECURITY.md       安全策略与信任边界摘要
```

## 开发与测试

```bash
pip install -e ".[dev]"
python -m pytest tests -q
go vet -C hybrid/go_scheduler ./...
go test -C hybrid/go_scheduler -count=1 ./...
```

三平台 CI 配置见 `.github/workflows/ci.yml`；本地完整验证、GPU/ASan/UBSan/CUDA C++ 及 soak 结果见 [docs/verification.md](docs/verification.md)。开发约定与发布步骤见 [docs/development.md](docs/development.md)。
