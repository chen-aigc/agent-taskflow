# API 参考

适用版本：`0.16.x`。公开导出位于 [`src/taskflow/__init__.py`](../src/taskflow/__init__.py)；实现以源码为准。

```python
from taskflow import (
    Runner, Step, StepResult, WAITING,
    GoScheduler, PyScheduler, open_scheduler,
    register_job_kind, unregister_job_kind, get_job_kind, list_job_kinds, JobKind,
    RunStore, TaskState, Cache, Trace,
)
```

## Step / StepResult / WAITING

### `Step`

```python
Step(
    name, fn=None, retries=1, fallback=None, description="", cache=False,
    needs=None, job=None, timeout=None,
    retry_delay=0.0, retry_backoff=2.0, retry_max_delay=30.0, retry_jitter=0.0,
    version=None, token_budget=None, cost_budget_si=None, when=None,
    fanout=None, fanout_workers=None, subflow=None, process=False,
)
```

| 参数 | 约束 / 语义 |
|---|---|
| `name` | 非空字符串、合法 UTF-8；`Runner` 中必须唯一 |
| `fn` | 可调用；签名 `fn(payload) -> StepResult | JSON 值 | WAITING`；与 `job` 二选一（都提供/都不提供抛 `ValueError`） |
| `job` | dict（内置或已注册自定义 kind）；在 `Step` 构造时即通过 `normalize_job` 校验；`fn` 必须为 `None` |
| `needs` | `None` 或字符串序列；`None` = 依赖全部前序（旧行为）；`[]` = 无依赖；非 `None` 时只依赖声明步骤（必须是更早定义的步骤名，不能重复） |
| `retries` | `>=0` 整数；最多尝试 `1 + retries` 次 |
| `fallback` | 可调用；所有重试都失败后以同一 payload 调用一次；受同一 `timeout` 限制 |
| `cache` | `bool`；为真且 Runner 配了缓存时按 key 复用结果；只对纯/幂等且贵的步骤开启 |
| `timeout` | 正数秒或 `None`；Python 步骤默认软超时；`process=True` 时为子进程硬超时；job 步骤作为硬超时 `timeout_ms` 下发 |
| `retry_delay` / `retry_max_delay` | 非负数秒；退避基数与上限 |
| `retry_backoff` | `>=1` 的数；默认 2.0 |
| `retry_jitter` | `[0,1]`；在计算出的延迟上乘 `1 + U(-jitter, jitter)`，结果不小于 0 |
| `version` | `str/int/float` 或 `None`；非 `None` 时进步骤 key（变更即重跑/缓存失效） |
| `token_budget` | 非负整数或 `None`；单步结果 `tokens` 超限 → 任务 `failed`（错误 `步骤 <name> 超预算：tokens X > Y`）；具有粘性（同预算重跑仍 failed），不进入 key |
| `cost_budget_si` | 非负整数或 `None`；单步 `cost_si` 超限同理（错误 `步骤 <name> 超预算：cost_si X > Y`） |
| `when` | 可调用 `cond(payload) -> bool` 或 `None`；为假时本步不执行，记录 `ok=True`、`skipped=True`、`source="skipped"`、`data=None`、成本 0 的已完成条目（下游 prior 取到 `None`）；条件异常按普通步骤异常进入重试/降级/失败；**不参与 key**（条件应由 payload 确定，否则放进 `version`/`context`）；缓存命中时不再求值 |
| `process` | `bool`（默认 `False`）；为真时普通 Python 步骤在独立子进程执行（`python -m taskflow.runner`）：`fn` 必须可 pickle（模块级函数，不能是闭包/lambda/`__main__` 内定义），`payload` 也须可 pickle；`Step.timeout` 到点、任务级 deadline、`.cancel` 或 Runner 收尾都会杀掉子进程树（硬超时/硬取消）；支持返回 `StepResult`/普通值/`WAITING`，异常类型尽量保留（未知类型为 `RuntimeError`）；不能与 `job`/`fanout`/`subflow` 同用；`fallback` 仍在主进程按软超时执行 |
| `fanout` | 可调用 `items_fn(payload) -> list/tuple` 或 `None`；运行时按原 payload 计算 items，并对每个 item 并发调用 `fn`（item 级 payload = 原 payload + `item`/`index`/`total`）；结果按 items 顺序聚合为 `data` 列表，`tokens`/`cost_si` 求和，`source="fanout"`；空 items → `data=[]`；items 超过 10000 抛 `ValueError`；任一 item 异常/`WAITING` 使整个步骤按 `retries` 重试、再走 `fallback`/失败（整批仍是单个幂等步骤，key/journal/cache 原子覆盖，重试会重跑全部 items）；不能与 `job` 同用 |
| `fanout_workers` | 正整数或 `None`；fan-out 内并发线程数，默认 `min(len(items), max(1, os.cpu_count()))`；`fn` 需线程安全 |
| `subflow` | `Step` 列表或可调用 `spec(payload) -> list[Step]`；列表须非空、≤1000 个、名称唯一；不能与 `fn`/`job`/`fanout` 同用。父步骤内运行嵌套 `Runner`（目录 `<workdir>/subflows/wf-<sha1(step.name)[:12]>/`，独立 state/journal/trace/cache/锁）；子 Runner 的 context = 父 payload 去掉 `approved`/`note`/`override`（即父 context + prior），子步骤用 `q["context"]["prior"]` 读取父依赖结果；结果 `data={子步骤名: data}`、`tokens`/`cost_si` 为子任务累计、`source="subflow"`；子工作流 `WAITING` 向上传播，父步骤 `approve(note, by)` 后重入时把审批（note/by）转发给子 Runner；子失败抛异常按父步骤 `retries`/`fallback`/失败处理；父步骤幂等复跑不再执行子工作流；子 job 步骤由子 Runner 自动 PyScheduler 运行；`Step.timeout` 作为子任务 `task_timeout` |
| `description` | 字符串说明（不参与 key） |

### `WAITING`

单例哨兵对象：`Step.fn` 返回 `WAITING` 表示需要人工确认。`Runner.run()` 返回 `TaskState(status="waiting")`；`approve()` 后下一次 `run()` 会用相同 payload 的 `approved=true`/`note` 重新执行该步骤；`approve(data=...)` 时下一次 `run()` 不执行该步，直接以 `data` 作为该步结果（`source=manual`，记录 `manual_by`/`manual_note`）。

### `StepResult`

```python
StepResult(data=None, tokens=0, cost_si=0, ok=True, error="", source="")
```

- `data`：任意可 JSON 序列化值；二进制/大结果存路径。
- `tokens` / `cost_si`：整数成本；`cost_si` 单位为 10^-6 元。
- `ok=False`：记录失败标记，不触发重试/降级/失败；下次 run 因 `ok=false` 重跑该步。
- `source`：结果来源（`llm` / `manual` / `cache` / `fallback` / `skipped` / `hybrid:<kind>` / `python:<kind>` / `native:<kind>`）；不填时内置默认为空或 `fallback`。
- `attempts`：由 Runner 在完成时写入（尝试次数）。

## Runner

```python
Runner(
    steps, workdir, task_id="task", cache_dir=None, trace_path=None,
    context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0,
    max_workers=None, scheduler=None, on_event=None,
    cost_budget_si=None, token_budget=None, task_timeout=None,
    events_max=None, trace_max_rows=None, on_event_async=False,
    wait_timeout=None,
    cache_max_entry_bytes=None, cache_ttl_seconds=None, cache_policy="fifo",
    notify_url=None, notify_timeout=5.0, notify_events=None,
)
```

| 参数 | 语义 |
|---|---|
| `steps` | `Step` 序列；初始化时校验名称唯一、`needs` 只能引用前序步骤且无重复 |
| `workdir` | 状态目录；必须可写且不被其他 Runner 占用 |
| `task_id` | 字符串；新任务写入 state；恢复时若 state 空则补回 |
| `cache_dir` | 动作缓存 JSONL **文件路径**（不是目录）；`None` 关闭缓存 |
| `trace_path` | 可选轨迹文件路径；`None` 仅内存轨迹 |
| `context` | dict；必须可 JSON 序列化且 UTF-8；进入 payload 与步骤 key |
| `fsync` | 默认 `True`；False 仅原子替换/flush，掉电可能丢尾部（更快） |
| `cache_max_entries` | 正整数或 `None`；缓存条目上限（默认按 `cache_policy` 淘汰） |
| `cache_policy` | `"fifo"`（默认，最早插入先淘汰）或 `"lru"`（`get` 命中移到最近使用，淘汰最久未使用） |
| `cache_ttl_seconds` | 正数或 `None`；缓存条目按 `ts` 过期（过期后 `get`/`has` 不命中、加载时跳过；写入时清理过期并写墓碑） |
| `cache_max_entry_bytes` | 正整数或 `None`；单条缓存写入（序列化行含换行）超过该字节数时拒绝（`Cache.put` 抛 `ValueError`；Runner 捕获并写 trace `cache_error`，任务继续） |
| `lock_timeout` | 获取 workdir 锁的最长等待秒数；0 立即失败 |
| `max_workers` | 在途上限（Python + job）；`None` 时：有 job 步骤且传了 scheduler 用其 `workers`，否则 1 |
| `scheduler` | `GoScheduler`/`PyScheduler` 或兼容对象；有 job 步骤且为 `None` 时自动创建 `PyScheduler` |
| `on_event` | 可调用 `fn(name, fields)` 或 `None`；异常被吞并写 trace；默认同步，`on_event_async=True` 时异步派发 |
| `on_event_async` | bool，默认 `False`；`True` 时 `run()` 内回调在后台线程按序派发（不阻塞步骤调度），结束/关闭前排队并排空；`run()` 外（如 `approve`）回退同步 |
| `events_max` | 正整数或 `None`（默认不自动裁剪）；每累计 `events_max` 条新事件自动把 `events.jsonl` 裁剪到最近 `events_max` 条（两次裁剪间最多约 2× 上限）；裁剪失败只写 trace `events_trim_error` |
| `trace_max_rows` | 正整数或 `None`（默认不限制）；只保留内存 `trace.rows` 最近 N 条（文件仍完整；`summary()` 基于保留的 rows） |
| `cost_budget_si` / `token_budget` | 非负整数或 `None`；`run()` 开始前与每步落盘后检查累计值，超限 → failed（`成本超预算：...`）；并行/混血超限时软放弃在跑 Python 线程并取消在途 job，尽快收尾；已超限时同一预算重跑仍 failed（不执行步骤），新建 Runner 提高预算后可恢复。规则同样适用于 `Step(token_budget=.../cost_budget_si=...)` 单步预算 |
| `task_timeout` | 正数秒或 `None`；任务级 deadline；`run(timeout=)` 可覆盖 |
| `notify_url` | `http(s)://` URL 或 `None`；配置后在 `notify_events` 事件发生时 POST JSON（`{"event":..., "task":..., ...事件字段}`，含 `step`/`note`/`by`/`error` 等）；失败/非 2xx 只写 trace `notify_error`（含 `notify_event`/`url`/`error`），不阻塞、不影响任务结果 |
| `notify_timeout` | 正数秒，默认 `5.0`；每个 webhook 请求超时 |
| `notify_events` | 事件名列表/元组或 `None`；默认 `("wait", "approve", "rejected")`；可另行包含 `done`/`failed`/`paused`/`cancelled` 等 |
| `wait_timeout` | 正数秒或 `None`；WAITING 等待人工确认的最长时间（以进入 waiting 时写入的 `state.updated` 计时）；超时后下一次 `run()` 或 `Runner.approve()` 把任务收尾为 `failed`，错误 `等待人工确认超时（Ns）`，清空 waiting/审批字段并写 `failed` 事件 + trace `wait_timeout` |

初始化异常：`ValueError`/`TypeError`（步骤名/needs/job/回调/预算/超时/context 非法）；`job` 校验发生在 `Step` 构造时。

### 方法

| 方法 | 行为 |
|---|---|
| `run(timeout=None) -> TaskState` | 获取 workdir 锁、重读状态、执行/继续任务；成功/等待/失败均返回 `TaskState`；锁与文件句柄在结束时释放/关闭。`timeout` 覆盖构造参数 |
| `approve(note="", by="", data=..., source="manual") -> bool` | 获取 workdir 锁并重读磁盘状态；仅磁盘上的 `status == "waiting"` 时返回 True：写 `approved_step`、`waiting_input={"approved": True, "note": note, "approved_by": by}`、状态改 `running`；否则返回 False（磁盘状态不存在时也不凭内存旧状态批准）。`data` 省略时下一次 `run()` 照旧重新执行该步；传入 `data`（可为 `None`，须可 JSON 序列化，否则抛 `ValueError`）时下一次 `run()` 不执行该步的 fn/job，直接以 `data` 作为结果落盘：`source=source`（默认 `manual`，空串按 `manual`）、条目附 `manual=True`/`manual_by`/`manual_note`，写 `manual_override` 事件与 trace；人工覆盖优先于缓存且不写缓存。`by` 必须是字符串；`approve` 事件/trace 记录 `by`。不执行步骤。workdir 被占用时抛 `RuntimeError` |
| `reject(note="", by="") -> bool` | 获取 workdir 锁并重读磁盘状态；仅 `status == "waiting"` 时返回 True：置 `failed`、`error="人工拒绝[：note]"`，清空 `waiting_step`/`approved_step`/`waiting_input`，写 `rejected` + `failed` 事件与 trace `rejected`（含 step/note/by）；否则返回 False。不执行步骤；之后重新 `run()` 该步会再次执行并可能重新进入 waiting |
| `result_of(name)` | 返回该步骤 `data`；不存在返回 `None` |
| `cost_summary() -> dict` | `{"tokens": int, "cost_si": int, "steps": int, "status": str}` |
| `metrics() -> dict` | JSON 可序列化指标快照：`task_id/status/steps_planned/steps_recorded/steps_ok/tokens/cost_si/duration_s/trace`（`trace` 为 `Trace.summary()`，受 `trace_max_rows` 影响） |
| `metrics_prometheus() -> str` | 把 `metrics()` 渲染为 Prometheus 文本暴露格式（`taskflow_steps_planned/steps_recorded/steps_ok/tokens_total/cost_si_total/duration_seconds` 与 `taskflow_events_total/retries_total/fallbacks_total/cache_hits_total/waits_total/failures_total`，标签 `task_id`/`status`；标签值转义 `\`/`"`/换行） |
| 属性 `state` | 当前 `TaskState` |
| 属性 `store` / `cache` / `trace` | `RunStore` / `Cache|None` / `Trace` |

`run()` 运行时异常：锁被占用（`RuntimeError`）；状态数据损坏等极端情况；持久化写入失败（`OSError`，fail-fast）。步骤自身抛异常会在 `retries`/`fallback` 用尽后变成 `TaskState.status="failed"`，不会从 `run()` 抛出。

## 调度器

### `GoScheduler`

```python
GoScheduler(go_bin, workers=None, cwd=None, env=None, startup_timeout=10.0, job_timeout_ms=600_000, daemon_idle_ms=0)
```

- `go_bin`：Go 调度器可执行文件（`hybrid/bin/go_scheduler(.exe)`）；不存在抛 `FileNotFoundError`。
- `workers`：≥1；默认 `os.cpu_count()`。
- `cwd`/`env`：Go 进程工作目录/额外环境（合并到继承环境）。
- `startup_timeout`：启动 `ping/pong` 握手超时秒数。
- `job_timeout_ms`：默认 job 超时毫秒；`Step.timeout` 可覆盖。
- `daemon_idle_ms`：非负整数，默认 `0`（关闭）；常驻 worker 空闲超过该毫秒数时自动 graceful shutdown（下次 job 新起 worker）；>0 时通过 `-daemon-idle-ms` 传给 Go 调度器。
- 属性：`backend="go"`、`workers`、`submitted`（已提交 job 数）。
- 方法：`submit(job_id, kind, spec)`（阻塞背压）、`get_event(timeout=None)`、`cancel(job_id)`、`resize(workers)`（1..1024 整数；运行期动态调整 worker 数，更新 `workers` 属性并返回它）、`close(timeout=5.0)`；支持 `with`。

### `PyScheduler`

```python
PyScheduler(workers=None, job_timeout_ms=600_000, daemon_idle_ms=0)
```

- 属性：`backend="python"`、`workers`、`submitted`。
- 方法同 `GoScheduler`：`submit(job_id, kind, spec)`、`get_event(timeout=None)`、`cancel(job_id)`、`resize(workers)`、`close(timeout=5.0)`；支持 `with`。
- 内置 `primes/hash/sleep` 为 Python 实现（受 GIL 限制）；native worker 以子进程/daemon 热池运行，可并行。
- `daemon_idle_ms`：非负整数，默认 `0`；空闲超时后空闲 worker 被 shutdown（等待 1s 未退再杀进程树），下次 job 自动重起。
- `Runner` 未传 scheduler 且有 job 步骤时自动使用本类（本次 run 结束自动关闭）。

### `open_scheduler`

```python
open_scheduler(go_bin=None, workers=None, job_timeout_ms=600_000, python_fallback=True, daemon_idle_ms=0, **go_kwargs)
```

- `go_bin` 指向存在文件 → 尝试 `GoScheduler`；启动失败且 `python_fallback=True` → 回退 `PyScheduler`（`fallback_reason` 保存原因）。
- `go_bin` 为 `None`/不存在 → `PyScheduler`；`python_fallback=False` 时抛 `FileNotFoundError`/启动异常。
- 运行期回退：外部 `GoScheduler` 进程意外退出（EOF）时，`Runner` 首次自动创建 `PyScheduler` 接管：重启事件泵、重提交在途 job（**至少一次**语义，已完成步骤不重跑）、写 `scheduler_fallback` 事件与 trace；回退后再次退出才使任务 `failed`。回退调度器由 Runner 收尾关闭；非 Go backend 的调度器退出仍按原 fail-closed 处理。
- 返回对象有 `backend`（`"go"`/`"python"`）、`workers`、`submit`/`get_event`/`cancel`/`resize`/`close`；回退时有 `fallback_reason`；`daemon_idle_ms` 同时传给 Go/Python 调度器。

## Job kind 注册

```python
register_job_kind(
    name, normalize, argv=None, max_output=1 << 20, *,
    worker=None, worker_args=(), mode=None, env=None, version=None,
    startup_timeout_ms=30_000,
) -> JobKind
```

约束与报文见 [worker-protocol.md](worker-protocol.md)。相关：

- `unregister_job_kind(name) -> bool`
- `get_job_kind(name) -> JobKind | None`
- `list_job_kinds() -> list[str]`
- `JobKind` 属性：`name`、`normalize`、`argv`、`worker`、`worker_args`、`mode`、`env`、`identity`、`max_output`、`startup_timeout_ms`

## 存储 / 缓存 / 轨迹

### `RunStore`

```python
RunStore(root, fsync=True)
```

属性：`root`、`state_path`、`steps_log_path`、`events_path`、`lock_path`、`cancel_path`、`pause_path`、`fsync`。

| 方法 | 行为 |
|---|---|
| `load() -> TaskState | None` | 按 [state-and-recovery.md](state-and-recovery.md) §5 恢复；无有效状态返回 `None` |
| `save(state)` | 原子写 `state.json`；`key_scheme=2` 只写任务级字段（未 journal 的步骤先补写 journal），并先把 `tokens`/`cost_si` 从步骤重新汇总后写入 |
| `append_step(name, entry, data_text=None)` | 追加 `steps.jsonl`；`fsync` 时每行 fsync；写失败抛 `OSError` |
| `compact(state=None) -> dict` | 按 journal 每步最后一行原子重写 `steps.jsonl`；返回 `steps/before/after/compacted` |
| `event(kind, **fields)` | 追加 `events.jsonl`（flush） |
| `events() -> list[dict]` | 读取合法事件对象行（坏 UTF-8/坏 JSON/非对象行跳过） |
| `trim_events(keep_last=1000) -> dict` | 只统计/保留合法事件对象，原子重写只保留最近 N 条；返回 `kept/removed/before/after` |
| `acquire_lock(timeout=0.0)` / `release_lock()` | 单写者文件锁；占用超时抛 `RuntimeError` |
| `request_cancel(note="")` | 原子写 `.cancel` 取消请求（不要求持锁）；返回请求内容 |
| `cancel_requested() -> str | None` | 读取取消请求的 note；无请求返回 None，坏文件按空 note 请求处理 |
| `clear_cancel()` | 删除 `.cancel`（幂等） |
| `request_pause(note="")` | 原子写 `.pause` 暂停请求（不要求持锁）；返回请求内容 |
| `pause_requested() -> str | None` | 读取暂停请求的 note；无请求返回 None，坏文件按空 note 请求处理 |
| `clear_pause()` | 删除 `.pause`（幂等） |
| `close()` | 关闭 journal/events 句柄并释放锁 |

### `TaskState` / `StepState`

`TaskState` 字段见 [state-and-recovery.md](state-and-recovery.md) §2；`StepState` 字段：`key`、`ok`、`data`、`attempts`、`tokens`、`cost_si`、`error`、`ts`、`source`（`data_fp`、`_journaled` 为运行时/持久化扩展字段）。

### `Cache`

```python
Cache(path, max_entries=None, ttl_seconds=None, policy="fifo", max_entry_bytes=None)
```

- `get(key)`（未命中返回 `None`）、`has(key)`、`put(key, value, tokens=0)`、`compact() -> dict`、`close()`、`stats() -> dict`（含 `expirations`）。
- JSONL 格式、FIFO/LRU 淘汰、TTL 过期、单条大小上限、墓碑、坏行跳过（含合法 JSON 但非对象/不可哈希 key 的行）见 [state-and-recovery.md](state-and-recovery.md) §4。
- 只有在 `Runner(cache_dir=<file>)` 且 `Step(cache=True)` 时才自动参与 Runner。

### `Trace`

```python
Trace(path=None, max_rows=None)
```

- `log(event, **fields)`：追加内存行，有 path 时写 JSONL；线程安全。`max_rows` 非 None 时内存只保留最近 N 条（文件仍写全量）。
- `summary() -> dict`：events/steps/retries/fallbacks/cache_hits/waits/failures（基于当前保留的 rows）。
- `close()`；属性 `rows`（内存列表，受 `max_rows` 限制）。

## CLI

入口：`python -m taskflow` 或安装后的 `taskflow`。

| 命令 | 说明 |
|---|---|
| `inspect <workdir> [--json]` | 只读查看状态、步骤、成本 |
| `metrics <workdir> [--format json\|prometheus] [--out FILE]` | 只读导出指标（默认 JSON；prometheus 为文本暴露格式）；`--out` 原子写入文件；workdir/状态不可读返回 2 |
| `approve <workdir> --note "..." [--by "..."] [--data JSON \| --data-file FILE] [--source manual] [--notify-url URL] [--notify-timeout S]` | 批准 waiting 步骤（持 workdir 锁）；写 `approved_by`、事件/trace 记录 `by`；非 waiting 返回 1。`--data`/`--data-file` 提供人工修改后的步骤结果 JSON（二者互斥；坏 JSON/文件不可读返回 2 且不改状态），下一次 `run()` 不执行该步，直接以该值作为结果（`source=manual`、`manual_by`/`manual_note` 留痕）。`--notify-url`（http/https）在审批落盘后 POST JSON（含 event=approve/task/step/note/by/override）；webhook 失败只在 stderr 警告、不影响退出码；非法 URL 在改状态前返回 2 |
| `reject <workdir> --note "..." [--by "..."] [--notify-url URL] [--notify-timeout S]` | 拒绝 waiting 步骤（持 workdir 锁）：置 `failed`（错误 `人工拒绝[：note]`）并清空审批字段；写 `rejected`+`failed` 事件；`--notify-url` 在拒绝落盘后 POST `event=rejected`（失败只警告）；非 waiting 返回 1 |
| `cancel <workdir> [--note "..."]` | 运行中任务写 `.cancel` 请求并返回 0；waiting 或 paused 任务直接置 `failed` 并返回 0；未运行且非 waiting/paused 返回 1；工作目录被其他写者占用且非运行场景不返回 3（运行中写请求即成功） |
| `pause <workdir> [--note "..."]` | 运行中任务写 `.pause` 请求并返回 0（在途收尾后置 `paused`）；已 paused 返回 0；未运行/等待返回 1 |
| `resume <workdir>` | 把 `paused` 改回 `running` 并写 `resumed` 事件（不执行步骤，之后脚本 `run()` 续跑）；非 paused 返回 1；workdir 被占用返回 3 |
| `list <runs_dir> [--json]` | 只读扫描目录下的任务子目录，输出 workdir/task_id/status/steps/tokens/cost_si/waiting_step/error；目录不存在返回 2 |
| `cache-stats <cache_file> [--json]` | 只读加载缓存 JSONL，输出 entries/bytes/max_entries（不修改文件、不写锁）；文件不存在/无法读取返回 2 |
| `cache-prune <cache_file> [--max-entries N] [--ttl-seconds S] [--apply]` | 按 TTL/最大条目数清理缓存：默认 dry-run 输出 before_entries/kept/dropped_expired/dropped_max_entries/bytes_before（不写文件）；显式 `--apply` 才原子重写（保留最近写入的 N 条）；参数错误/文件不存在返回 2；不要在 Runner 正在写同一缓存文件时执行 |
| `gc <runs_dir> [--older-than-days N] [--status done,failed] [--apply]` | 清理旧任务目录：默认 dry-run 只输出 `candidates`；显式 `--apply` 才删除符合状态（可为 paused 等任意合法状态）与年龄（按 state.updated）的任务目录。逐目录尝试加锁，busy/unreadable/不安全路径跳过并写入 `skipped`；输出 JSON（scanned/candidates/deleted/skipped）；参数错误/目录不存在返回 2 |
| `events <workdir> [--tail N] [--follow]` | 打印/跟踪事件；`--tail 0` 为全部，默认 20 |
| `trim-events <workdir> --keep N` | 只保留最近 N 条事件（持锁） |
| `compact <workdir>` | 压缩 `steps.jsonl`（持锁） |

通用错误：workdir 不存在/非法 → 退出码 2；workdir 被占用 → 3（`cancel` 例外：占用即写取消请求返回 0）。CLI 不执行步骤；继续执行需调用方的 `Runner.run()`。CLI 与 `Runner.approve`/`cancel` 同信任边界（workdir 写权限即可取消，无鉴权）。

## 小型组合示例

```python
from taskflow import Runner, Step, StepResult, GoScheduler, open_scheduler

# 没有 Go 时自动回退 Python 保底
sched = open_scheduler(go_bin="hybrid/bin/go_scheduler", workers=4)  # Windows: 路径加 .exe
try:
    steps = [
        Step("a", lambda p: StepResult(data={"n": 1000}), needs=[]),
        Step("b", None, needs=["a"], job={"kind": "primes", "n": 2000}),
    ]
    with_go_or_py = Runner(steps, "runs/demo", scheduler=sched, max_workers=2)
    assert with_go_or_py.run().status == "done"
finally:
    sched.close()
```

工作示例见 [`examples/`](../examples/)；完整测试见 [`tests/`](../tests/)。
