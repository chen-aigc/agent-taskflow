# taskflow 架构与执行模型

适用版本：`0.15.x`。实现入口：[`src/taskflow/runner.py`](../src/taskflow/runner.py)、[`state.py`](../src/taskflow/state.py)、[`jobs.py`](../src/taskflow/jobs.py)、[`hybrid.py`](../src/taskflow/hybrid.py)、[`py_scheduler.py`](../src/taskflow/py_scheduler.py)。

本文描述单机、文件持久化版本的规范性行为。存储格式细节见 [state-and-recovery.md](state-and-recovery.md)，worker 契约见 [worker-protocol.md](worker-protocol.md)，API 签名见 [api-reference.md](api-reference.md)。

## 1. 设计约束

taskflow 的目标是把“多步任务”的重复基础设施从业务代码里抽出来：

- 步骤可重跑（幂等 key）
- 进程崩溃后从磁盘恢复（原子 state + journal）
- 失败可重试/降级，人工介入可暂停/恢复
- 贵调用可缓存，成本可记账
- 执行后端可替换（Python 函数 / Go 内置 job / native worker / GPU worker）
- 核心不依赖第三方 Python 库或外部服务

非目标（明确不在核心实现范围）：

- 多机/分布式调度、高可用、跨进程共享池
- 多用户、多租户、RBAC、Web UI、HTTP API、定时调度
- 容器沙箱、CPU/内存/磁盘硬配额、GPU 显存/多卡配额

## 2. 组件与数据流

```text
                 +-------------------------------+
   user script ->| Runner                        |
                 |  - step scheduling            |
                 |  - idempotency / retry        |
                 |  - WAITING / budgets / timeout|
                 +----+-----------+--------------+
                      |           |
              +-------v----+  +---v---------------------+
              | RunStore   |  | Scheduler               |
              | state.json |  | GoScheduler | PyScheduler|
              | steps.jsonl|  |  - submit / cancel      |
              | events     |  |  - job event stream     |
              | .lock      |  +---+---------------------+
              +------------+      |
                                  +--> built-in primes/hash/sleep (Go or Python)
                                  +--> native worker: oneshot / daemon hot pool
                                  +--> GPU workers: C++/CUDA, CuPy, PyTorch
```

| 模块 | 职责 |
|---|---|
| `runner.py` | `Step` / `StepResult` / `WAITING` / `Runner`；重试、退避、降级、幂等、并行/混血调度、任务级控制 |
| `state.py` | `TaskState` / `StepState`；`state.json` 原子写、`steps.jsonl` 追加、`events.jsonl`、`.lock`、`.cancel` 取消请求、`.pause` 暂停请求、恢复与压缩 |
| `cache.py` | `fingerprint` / `chain_fingerprint`；跨 workdir 的 JSONL 动作缓存（FIFO/LRU、TTL、单条大小上限、墓碑/compact） |
| `trace.py` | 运行轨迹（内存 + 可选 JSONL 文件） |
| `jobs.py` | 内置 job 校验、`JobKind` 注册、normalize / wire 转换、worker 身份指纹 |
| `hybrid.py` | `GoScheduler`（常驻 Go 进程，JSON Lines 协议，支持 `daemon_idle_ms` 空闲回收参数）、`open_scheduler` 选择与回退 |
| `py_scheduler.py` | `PyScheduler`：线程池执行内置算子与 native worker，daemon 热池（可选 `daemon_idle_ms` 空闲回收），Go 缺失时的保底 |
| `cli.py` | `inspect` / `approve` / `events` / `trim-events` / `compact` 运维命令 |

## 3. 执行模式

`Runner` 根据是否有 job 步骤和 `max_workers` 选择执行路径：

| 模式 | 条件 | 实现路径 | 依赖语义 |
|---|---|---|---|
| 顺序 | `max_workers == 1` 且无 job 步骤 | `_run_locked` | `needs=None` 依赖全部前序；`needs=[...]` 仅依赖声明步骤 |
| 单机并行 DAG | `max_workers > 1` 且无 job 步骤 | `_run_parallel_locked` | 依赖计数 + 就绪队列 + 线程池；要求 `key_scheme=2` |
| 混血 | 存在任意 `job` 步骤 | `_run_hybrid_locked` | Python 步骤 + job 作业共用 `max_workers` 在途上限；要求 `key_scheme=2` |

混血模式的 scheduler 选择：

- 显式传入 `GoScheduler` 或 `PyScheduler`：使用传入对象；Runner 不负责关闭它。
- 未传入 scheduler：自动创建 `PyScheduler(workers=max_workers)`，并在本次 `run()` 结束时关闭。
- `GoScheduler` 与 `PyScheduler` 的 `submit` / 事件语义对齐；`open_scheduler` 可在 Go 启动失败时回退 Python。

并发/调度规则：

1. **有界在途**：Python 步骤 + job 作业合计不超过 `max_workers`（混血模式）；顺序模式天然为 1。
2. **DAG 约束**：`Step.needs` 必须只引用列表中更早的步骤；重名、重复依赖、非法名称在 `Runner.__init__` 拒绝。
3. **停止提交**：出现失败或 WAITING 后，不再提交尚未开始的新步骤，只等待在途步骤收尾并落盘。
4. **单写者落盘**：并行/混血模式下 worker 只执行函数；状态与 journal 的写入由主线程串行完成。
5. **调度器生命周期**：`GoScheduler` / `PyScheduler` 由调用方管理，同一时刻只应服务一个 `Runner`；`Runner` 不关闭外部传入的 scheduler。
6. **旧任务**：`key_scheme=1` 的旧状态只支持顺序模式；并行/混血要求新格式 `key_scheme=2`。

## 4. 步骤输入与返回值

普通步骤（`fn`）收到一个 dict：

```json
{
  "context": {"...": "构造 Runner 时的 context"},
  "prior": {"步骤名": "该步骤的 data"},
  "approved": true,
  "note": "人工批准备注"
}
```

- `context`：构造 `Runner(..., context={...})` 时传入，必须可 JSON 序列化并可按 UTF-8 编码。
- `prior`：只包含当前步骤的依赖步骤结果；`needs=None` 时为所有前序结果，`needs=[...]` 时为声明依赖的结果（按 steps 顺序），且只包含当前步骤之前的已完成结果。
- `approved` / `note`：只对刚刚被 `approve()` 的那个步骤为真/非空；该步骤完成、失败或再次 WAITING 后批准状态被清除。批准标记**不参与 key**，因此 approve 不会让前面步骤重跑。
- 返回 `StepResult` 时：`data` 写入状态；`tokens` / `cost_si` 累计；`source` 进入状态与事件。
- 返回普通 dict/list/标量时：作为 `data`，`tokens=cost_si=0`。
- 返回 `WAITING`：步骤暂停，不落为完成；`Runner.run()` 返回 `status="waiting"`，`waiting_step` 记录步骤名。
- `StepResult(ok=False)` 只是把 `ok=false` 写入状态，**不会**触发重试/降级，也不会自动终止任务；下一次 `run()` 会因 `prev["ok"]` 为假而重新执行该步骤。需要重试/降级/失败时应抛异常。
- `Step(when=cond)`：`cond(payload)` 为假时步骤**不执行**，记录一条 `ok=True`、`skipped=True`、`source="skipped"`、`data=None`、成本 0 的已完成条目（下游 `prior` 取到 None，依赖关系照常推进）；条件为真正常执行；条件抛异常按普通步骤异常进入重试/降级/失败；`when` 不参与 key（幂等复跑时已完成/已跳过的步骤按 key 直接跳过，不再求值 `when`；条件若依赖外部状态应把它纳入 `version`/`context`），缓存命中时不求值 `when`。

## 5. 幂等 key

`key_scheme=2`（当前新任务默认）的 key 由以下内容计算：

```text
ctx_fp = fingerprint({"context": context})
```

- **无 `needs`（`needs=None`）**：依赖前序结果链。链从 `ctx_fp` 开始，对每个前序步骤依次执行 `chain = chain_fingerprint(chain, step.name, data_fp)`；当前步骤 key = `fingerprint({"step": name, "ctx": ctx_fp, "prior": chain})`。
- **显式 `needs=[...]`**：只取声明依赖的数据指纹：`fingerprint({"step": name, "ctx": ctx_fp, "needs": [[依赖名, data_fp], ...]})`。
- **job 步骤**：在上述 base 上增加 `"job": 规范化后的 job 字典`；若注册了 worker 身份，再增加 `"native_identity": "version:<v>"` 或 `"sha256:<16位>"`。
- **`Step.version`**：非 `None` 时增加 `"version": <值>`。

补充：

- `fingerprint` 是 `sha1(排序后的 JSON UTF-8)` 的前 20 位十六进制；`data_fp` 对 dict/list 使用同一公式，其他标量用 `fingerprint(data)`。
- key **不包含**执行引擎（Go / Python 保底）或 worker 可执行文件路径；因此同一任务可在 Go 池与 Python 保底间互相续跑/共享缓存。
- 已完成跳过条件：已有步骤 `ok == True` 且 `prev["key"] == key`。输入、`needs` 结果、`Step.version`、job 规格或 worker 身份变化都会导致 key 变化并重跑。
- 由于 `approved` / `note` 不进 key，人工审批不会改变 key。
- 旧格式 `key_scheme=1` 使用全量 `context` + `prior` 的 JSON 指纹，并内联步骤数据；升级后旧任务保持旧 key 算法，不强制重跑。

## 6. 重试、退避、降级

`Runner._execute(step, payload, key)` 的执行顺序：

1. 最多尝试 `1 + step.retries` 次（`attempts` 从 1 开始计数）。
2. 任一次返回 `WAITING` 立即返回 `WAITING`，不消耗重试、不触发 fallback。
3. 抛异常时：如果还有重试机会，计算延迟并重试；否则若有 `fallback`，调用 `fallback(payload)`；否则向上抛出，Runner 将任务置为 `failed`。
4. 延迟公式：`min(retry_max_delay, retry_delay * retry_backoff ** (attempt - 1))`；若 `retry_jitter > 0`，再乘 `1 + U(-jitter, jitter)`。
5. Python 步骤每次 `fn` / `fallback` 的调用默认受 `Step.timeout` 软超时保护；`Step(process=True)` 时 `fn` 在独立子进程执行，到点杀子进程树（硬超时），`fallback` 仍在主进程软超时；job 步骤的 `Step.timeout` 作为 wire 的 `timeout_ms` 传给调度器，由其在硬超时到点时取消/杀进程树。
6. `fallback` 与 `fn` 使用同一份 payload，并受同一个 `timeout` 限制；`fallback` 返回的 `StepResult` 若没有设置 `source`，Runner 会补为 `"fallback"`。

## 7. 状态机与人工审批

任务状态（`TaskState.status`）：`pending` / `running` / `waiting` / `paused` / `done` / `failed`。

```text
pending --run()--> running --全部步骤完成--> done
                       |-- 步骤失败且无法降级 --> failed --run()--> 重试该步骤
                       |-- 步骤返回 WAITING --> waiting --approve()--> running --run()--> ...
done/failed 再次 run()：从 0 重扫，按 key 跳过已完成步骤
waiting 必须先 approve() 再 run()；未批准直接 run() 返回 waiting（still_waiting），不执行
running --pause 请求（在途收尾后）--> paused --resume 或直接 run()--> running --run()--> ...
```

- `run()` 开始前获取 workdir 独占锁（`.lock`）；`lock_timeout` 控制重试等待；拿锁后重新从磁盘加载最新状态。
- `run()` 从 `done` 再次调用时清空 cursor/批准状态，从 0 重扫；已完成步骤靠 key 跳过，新增步骤继续执行。
- `waiting` 状态下未 `approve()` 直接 `run()`：只记录 `still_waiting` trace 并返回原状态，不执行。
- `wait_timeout`（可选）：waiting 超过上限后，下一次 `run()` 或 `approve()` 会将任务置为 `failed`（`等待人工确认超时（Ns）`），不会再批准/继续等待；超时检查不是后台定时器。
- `approve(note="", by="")`：先获取 workdir 单写者锁并重读磁盘状态（避免调用方持有的 Runner 状态过期），仅当磁盘上的 `status == waiting` 时生效；磁盘状态已被删除/清空时不凭内存旧状态批准（返回 `False`）。批准时把 `waiting_step` 的记录转为 `approved_step`，在 `waiting_input` 写入 `approved=True`、`note`、`approved_by`（审批人 `by`），并把任务状态改回 `running`；事件/trace `approve` 记录 `by`；不执行步骤，需要下一次 `run()`；返回后释放锁。
- `reject(note="", by="")`：同样持锁并重读磁盘，仅 `waiting` 生效（超时/非 waiting/磁盘状态缺失返回 `False`）：置 `failed`、`error="人工拒绝[：note]"`，清空 `waiting_step`/`approved_step`/`waiting_input`，写 `rejected` + `failed` 事件与 trace `rejected`（含 step/note/by）；不执行步骤。之后重新 `run()` 会重试该步并可能再次进入 waiting。
- 外部取消：`CLI cancel` 对运行中任务写 `.cancel` 请求（不要求持有锁），Runner 在步骤间/调度循环轮询并尽快收尾为 `failed`、错误 `任务已取消[：note]`；对 `waiting`/`paused` 任务（锁空闲）直接置 `failed`。取消是协作式的：顺序模式在当前步结束后停止，并行/混血放弃在跑 Python 线程并取消在途 job；已完成步骤保留，消费请求后删除 `.cancel`。未运行且非 waiting/paused 返回 1。
- 外部暂停：`CLI pause` 对运行中任务写 `.pause` 请求，Runner 停止提交新步骤/新 job，等在途步骤/在途 job 收尾后把状态置 `paused`（`error=""`）并写 `paused` 事件 + trace `paused`；失败/WAITING 优先于 `paused`，`cancel` 优先于 `pause`。`CLI resume` 把 `paused` 置回 `running`（不执行步骤）；之后脚本 `run()` 续跑（`paused` 直接 `run()` 也可）。
- 批准只对下一步中被批准的那个步骤生效；该步骤完成/失败/再次 WAITING 后清除。
- CLI `approve`/`reject` 与 `Runner.approve`/`reject` 同信任边界（workdir 写权限），只是多了单写者锁和状态检查；`--by` 仅是审批人记录，不是鉴权。

## 8. 运行级控制

| 机制 | 行为 |
|---|---|
| `Runner(task_timeout=秒)` / `run(timeout=秒)` | 到 deadline 后停止提交新步骤；取消在途 job（`scheduler.cancel(job_id)`）；结束状态 `failed`，`error="任务超时（Ns）"`；`run(timeout=)` 覆盖构造参数；同一 scheduler 之后仍可复用 |
| `token_budget` / `cost_budget_si`（任务级与 `Step` 级） | `run()` 开始前与每步落盘后都检查累计值（以及每个已记录步骤的 `Step.token_budget`/`cost_budget_si`）；超限即 `failed`（`成本超预算：...` / `步骤 <name> 超预算：...`）并停止提交新步骤；并行/混血会软放弃在跑 Python 线程并取消在途 job（不等待其自然结束；Python 线程不可强杀仍可能继续运行）。预算失败具有粘性：同一预算再次 `run()` 仍直接 failed，不会把已超限任务跳过步骤后标成 done；只有新建 Runner 提高（任务或步骤）预算才可继续 |
| `wait_timeout` | 状态为 `waiting` 且距进入等待（`state.updated`）超过该秒数时，下一次 `run()` 或 `Runner.approve()` 收尾为 `failed`，`error="等待人工确认超时（Ns）"`，清空 waiting/审批字段并写 `failed` 事件 + trace `wait_timeout`；未超时行为不变；不是后台定时器 |
| `metrics()` | 返回 JSON 可序列化指标快照：`task_id/status/steps_planned/steps_recorded/steps_ok/tokens/cost_si/duration_s/trace`（trace 汇总受 `trace_max_rows` 影响） |
| `on_event=fn` / `on_event_async` | `fn(name, fields)` 默认同步调用；`on_event_async=True` 时 `run()` 内后台线程按序派发（不阻塞调度），结束/关闭前排队并排空，`run()` 外事件回退同步；事件同时追加到 `events.jsonl`；回调异常被吞并写入 trace `event_callback_error`，不影响任务 |
| `events_max` / `trace_max_rows` | `events_max=N`：每累计 N 条新事件自动裁剪 `events.jsonl` 到最近 N 条（两次裁剪间最多约 2×）；`trace_max_rows=N`：内存 `trace.rows` 只保留最近 N 条（文件仍完整） |
| `Step(timeout=秒)` | Python：默认软超时（抛 `TimeoutError`，后台线程可能继续运行）；`Step(process=True)`：子进程硬超时/杀进程树；job：传 `timeout_ms`，调度器硬超时/杀进程树 |
| 并行任务超时 | 在跑 Python 线程软放弃（`shutdown(wait=False, cancel_futures=True)`）；顺序模式只在步骤之间检查 deadline |
| 取消语义 | job 取消后结果 `已取消`；daemon worker 被取消时丢弃并后续重起；Python 步骤无法强杀 |
| 外部取消（CLI `cancel` / `.cancel` 请求） | 运行中：Runner 在步骤间/调度循环（≤50ms 轮询）检测，状态 `failed`、错误 `任务已取消[：note]`，并行/混血软放弃在跑线程并取消在途 job，已完成步骤保留；waiting/paused（锁空闲）：CLI 直接置 `failed` 并写 `cancelled`+`failed` 事件；未运行且非 waiting/paused 返回 1；请求消费后删除 `.cancel` |
| 外部暂停/恢复（CLI `pause`/`resume` / `.pause` 请求） | 运行中：Runner 停止提交新步骤/新 job，在途步骤/在途 job 收尾后置 `paused`（已完成步骤与审批字段保留，写 `paused` 事件 + trace `paused`）；失败/WAITING 优先于暂停，cancel 优先于 pause；`resume` 把 `paused` 改回 `running`（不执行步骤），之后脚本 `run()` 续跑（`paused` 直接 `run()` 也可）；未运行/等待返回 1 |

## 9. 失败与恢复语义

| 场景 | 行为 |
|---|---|
| 进程在步骤之间崩溃 | 已完成步骤在 `steps.jsonl`；重启后 `Runner` 从磁盘加载，已完成且 key 一致则跳过，未完成/在跑步骤重跑（最多一次） |
| `state.json` 被截断/损坏/删除 | 先尝试 `state.json.bak`（最近成功保存副本）恢复任务级字段，并叠加 `steps.jsonl` 重放的步骤；已完成步骤按 key 跳过；仅当备份也不可用时才退回 journal-only（`key_scheme=2`、`status=pending`，任务级字段不恢复） |
| `steps.jsonl` 尾部半行/坏行/非法 UTF-8 | 重放时只跳过坏行；已成功步骤保留 |
| `state.json` 原子写 | 写临时文件、可选 fsync、`os.replace`；写成功后同步原子写 `state.json.bak`；不会出现半写 state；备份写失败 fail-fast |
| journal 追加写失败（只读/磁盘满/权限） | 抛 `OSError`，fail-fast，不静默写坏；恢复权限后重新 run 只补未完成步骤 |
| worker 崩溃/非 JSON/输出超限/超时 | 当前 job 失败，进入 retry → fallback → failed；daemon/oneshot worker 被丢弃/重起，不影响其他 kind |
| Go 调度器意外退出 | 首次自动回退 PyScheduler：重启事件泵、重提交在途 job（至少一次语义），写 scheduler_fallback 事件/trace，任务可继续完成；回退后再次退出或回退失败才 failed；新调度器 + 同 workdir 仍可恢复 |
| on_event 回调抛异常 | 吞掉异常，trace 记录 `event_callback_error`；任务继续 |
| 预算超限 | 当前步骤已落盘后任务 failed；并行/混血软放弃在跑 Python 线程并取消在途 job，尽快收尾（Python 线程不可强杀） |
| `StepResult(ok=False)` | 记录 `ok=false`，不重试/不失败；下次 run 重跑该步 |

## 10. 边界与不变量

必须成立/需要调用方保证的约束：

1. **单写者**：同一 workdir 同时仅一个 `Runner`/运维写命令；违反由文件锁拒绝（POSIX 删除 `.lock` 可绕过，属于已记录边界）。
2. **状态与缓存无签名**：有 workdir 写权限即可伪造结果/审批/缓存；workdir 必须私有。
3. **worker 是受信代码**：`register_job_kind` 的 `normalize`/`argv`/`worker` 与业务同级信任，不是运行期不受信插件；不提供 OS 沙箱/降权。
4. **进程树回收是尽力而为**：Windows 使用 `taskkill /T /F`，POSIX 使用进程组；worker 故意 detached 的孙进程不保证回收。
5. **Python 步骤默认可强杀性有限**：`Step.timeout` 默认是软超时，后台线程可能继续执行并产生副作用；需要硬超时/硬取消时用 `Step(process=True)`（子进程隔离、可杀进程树，`fn` 须可 pickle）或 job 步骤。
6. **资源配额**：只限制并发数、超时、输出上限；不强制 CPU/内存/磁盘/GPU 显存配额。
7. **大结果**：步骤结果内联进 journal 与内存；GB 级结果应写文件后传路径。
8. **不承诺跨平台锁安全**：Windows/ POSIX 锁实现不同；POSIX `.lock` 被删除可绕过单写者保护。
9. **异常/等待不影响已完成步骤**：失败或 WAITING 后，已经落盘的步骤结果不会丢；下一次 run 继续。

## 11. 扩展点

- **`Step.job` + `register_job_kind`**：接入任意可执行 worker；`normalize` 必须校验白名单字段，防止不可信输入进入 `argv` 或常驻请求。
- **`scheduler` 注入**：`GoScheduler` / `PyScheduler` 均实现 `workers`、`submit`、`get_event`、`cancel`、`close`，Runner 只依赖该协议。
- **缓存/轨迹路径**：`cache_dir` 是 JSONL 缓存文件路径（不是目录）；`trace_path` 是可选轨迹文件路径；两者不影响核心状态格式。
- **事件消费**：`on_event` 与 `events.jsonl` 可用于外部监控/通知；默认同步回调（耗时操作不要在回调里阻塞）；可设 `on_event_async=True` 让 `run()` 内回调异步入队派发（结束前排空），并用 `events_max`/`trace_max_rows` 控制事件与内存轨迹的保留上限。

更细的 worker 报文与约束见 [worker-protocol.md](worker-protocol.md)；存储 schema 见 [state-and-recovery.md](state-and-recovery.md)。
