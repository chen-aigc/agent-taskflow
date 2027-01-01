# 状态、存储与恢复

适用版本：`0.15.x`。实现：[`src/taskflow/state.py`](../src/taskflow/state.py)、[`cache.py`](../src/taskflow/cache.py)、[`trace.py`](../src/taskflow/trace.py)；调用方见 [`runner.py`](../src/taskflow/runner.py)。

## 1. workdir 目录布局

```text
<workdir>/
├── state.json      # 任务级状态（原子替换写）
├── state.json.bak  # 最近成功保存的状态副本（state.json 损坏/缺失时优先恢复任务级字段）
├── steps.jsonl     # 步骤结果 journal（追加写；key_scheme=2）
├── events.jsonl    # 运行事件（追加写；flush，不保证 fsync）
├── .lock           # 单写者锁文件（OS 文件锁；文件可能保留，锁只在运行期持有）
├── .cancel         # 可选：跨进程取消请求（CLI cancel → Runner 消费后删除）
├── .pause          # 可选：跨进程暂停请求（CLI pause → Runner 消费后删除）
├── <cache>.jsonl   # 可选：Runner(cache_dir=<file>) 指定的动作缓存
└── <trace>.jsonl   # 可选：Runner(trace_path=<file>) 指定的轨迹
```

- `cache_dir` 参数名带 `_dir`，但实际是**缓存文件路径**，例如 `runs/task-1/cache.jsonl`。
- 一个 workdir 对应一个任务/一个 `task_id`；同一时刻必须只有一个 `Runner` 或运维写命令持有锁。
- 所有路径由调用方给出；taskflow 不创建全局目录、不使用数据库。

## 2. `state.json`

当前格式（`key_scheme: 2`）只保存任务级字段，不内联步骤结果。示例：

```json
{
  "task_id": "task",
  "status": "running",
  "cursor": 0,
  "waiting_step": "",
  "approved_step": "",
  "waiting_input": {},
  "tokens": 0,
  "cost_si": 0,
  "error": "",
  "created": 1798700000.0,
  "updated": 1798700001.0,
  "key_scheme": 2
}
```

| 字段 | 类型 | 语义 |
|---|---|---|
| `task_id` | str | 调用方指定/恢复补回的任务 ID |
| `status` | enum | `pending` / `running` / `waiting` / `paused` / `done` / `failed` |
| `cursor` | int ≥0 | 当前执行游标；`key_scheme=2` 的 `run()` 会从 0 重扫并靠 key 跳过，不依赖它跳过步骤 |
| `waiting_step` | str | 正在等待人工确认的步骤名 |
| `approved_step` | str | 最近被批准、尚待执行的步骤名（批准只对该步生效） |
| `waiting_input` | object | 等待时保存的附加输入；`approve()` 写入 `approved=True`、`note`、`approved_by`（审批人）；带 `data` 批准时另写 `has_override=True`、`override_data`、`override_source`（恢复时不执行该步，直接以 `override_data` 作为结果，条目带 `manual=True`/`manual_by`/`manual_note` 并写 `manual_override` 事件）；`reject()` 清空该字段 |
| `tokens` / `cost_si` | int | 任务级累计；`RunStore.save()` 在 `key_scheme=2` 时从步骤重新汇总写入（与步骤条目一致）；逐步骤权威记录仍在步骤条目中；汇总时损坏的非数值字段按 0 跳过（不会因一条坏记录让收尾/预算检查崩溃） |
| `error` | str | 任务失败/超时/预算错误信息 |
| `created` / `updated` | float | Unix 时间戳 |
| `key_scheme` | int | `2` = 当前格式；`1` = 旧格式（步骤数据内联在 state.json） |

写入方式：

- `state.json` 用临时文件 + flush +（默认 `fsync=True` 时）`fsync` + `os.replace` 原子替换；不会出现半写 state。
- `fsync=False` 仍原子替换，但掉电/OS 崩溃可能丢最近的写入（速度换持久性）。
- 任务级字段只在状态切换时写：run 开始、WAITING、failed、approve、done 等；`key_scheme=2` 不每步重写整个 state。
- `state.json` 损坏（无法解析/字段非法）或缺失：`RunStore.load()` 尝试从 `steps.jsonl` 重放（见 §5）。

旧格式 `key_scheme=1`：`state.json` 包含内联 `steps`，使用旧 key 算法（全量 context/prior JSON 指纹）；只支持顺序模式。新任务默认 `key_scheme=2`。

## 3. `steps.jsonl`（journal）

每完成一个步骤追加一行；`key_scheme=2` 下它是步骤结果的**真实来源**。格式：

```json
{"name": "draft", "state": {"key": "4f0...", "ok": true, "attempts": 1, "tokens": 1200, "cost_si": 0, "error": "", "ts": 1798700000.0, "source": "llm", "data_fp": "9a1...", "data": {"text": "草稿"}}}
```

| 字段 | 语义 |
|---|---|
| `name` | 步骤名 |
| `state.key` | 该次执行的输入/版本指纹（幂等 key） |
| `state.ok` | `StepResult.ok`；仅 `ok=true` 且 key 相同的步骤会在重跑时跳过 |
| `state.data` | 步骤结果（JSON 值；大结果建议存文件路径） |
| `state.data_fp` | `data` 的 SHA-1 前 20 位（dict/list 用排序 JSON；与缓存/fingerprint 一致） |
| `state.attempts` | 实际尝试次数（1 = 首次成功；含重试/fallback 归属） |
| `state.tokens` / `state.cost_si` | 该步骤记录的成本（整数；cost_si 为 10^-6 元） |
| `state.error` | 步骤错误信息（成功时为空） |
| `state.source` | 结果来源：如 `llm` / `manual` / `cache` / `fallback` / `fanout` / `hybrid:<kind>` / `python:<kind>` / `native:<kind>` |
| `state.ts` | 步骤完成时间戳 |

- 动态 fan-out（`Step(fanout=...)`）的整批 item 结果写在单个步骤条目的 `data` 列表中（按 items 顺序）；`tokens`/`cost_si` 为各 item 之和，`source="fanout"`；条目数量不随 item 展开，因此整批是一个幂等/缓存/重试单元。
- 子工作流（`Step(subflow=...)`）：子任务状态位于 `<workdir>/subflows/wf-<sha1(step.name)[:12]>/`，有独立的 `state.json`、`state.json.bak`、`steps.jsonl`、`events.jsonl`、`trace.jsonl`、`cache.jsonl`、`.lock`；父步骤条目 `source="subflow"`，`data` 为 `{子步骤名: data}`，`tokens`/`cost_si` 为子任务累计；子审批状态保存在子 `state.json`，父审批转发写入子 `waiting_input` 与子 trace。

写入规则：

- 追加写，一行一个 JSON；同一 `name` 多次追加时**最后一行为准**（重跑覆盖语义）。
- 默认 `fsync=True` 对每行执行 flush + fsync；`fsync=False` 仅 flush。
- 写失败（只读、磁盘满、权限）会抛 `OSError`，fail-fast；不会静默写坏。恢复权限后重跑会按 key 跳过已完成步骤。
- 数据序列化：`data` 必须是可 JSON 序列化值；非法值在落盘前导致步骤失败。
- 内部字段 `_journaled` 只存在于内存状态，不写入文件。

## 4. 其他文件

### `events.jsonl`

一行一个运行事件：

```json
{"ts": 1798700000.123, "event": "step_ok", "task": "task", "step": "draft", "tokens": 1200, "cost_si": 0, "source": "llm"}
```

- `event` 名称来自 Runner 的 `_emit`：`run_start`、`step_ok`、`wait`、`approve`、`cancelled`、`done`、`failed`（不同事件携带字段以实际写入为准；外部取消时状态为 `failed`，事件同时记录 `cancelled` 与 `failed`，错误 `任务已取消[：note]`）。
- `Runner(on_event=fn)` 收到与 `events.jsonl` 同名的 `name` 和 `fields`；回调异常只写 trace，不影响任务；默认同步，`on_event_async=True` 在 `run()` 内异步按序派发并在结束前排空。
- `events.jsonl` 使用 append + flush（不额外 fsync）；不是恢复的权威数据源。
- `Runner(wait_timeout=秒)` 的等待超时在下一次 `run()`/`Runner.approve()` 触发时写 `failed` 事件（trace 记录 `wait_timeout`），不会由后台线程主动写。
- 读取时跳过坏 UTF-8/坏 JSON/非对象行（`events()` 只返回 dict）；`RunStore.trim_events(keep_last=N)` 同样只统计并保留合法事件对象、原子重写只保留最近 N 条；CLI 命令 `events` / `trim-events`。
- 长期运行任务可按需 trim，或构造 `Runner(..., events_max=N)` 自动裁剪（每累计 N 条新事件重写为最近 N 条；两次裁剪间最多约 2×；失败只写 trace `events_trim_error`）。

### 动作缓存（`cache_dir` 指定的 JSONL 文件）

由 `Cache(path, max_entries=None, ttl_seconds=None, policy="fifo", max_entry_bytes=None)` 管理；只有 `Runner(cache_dir=<file>)` 且 `Step(cache=True)` 时参与。

```json
{"k": "<key>", "v": {"text": "草稿"}, "t": 1200, "ts": 1798700000}
{"k": "<旧 key>", "d": 1, "ts": 1798700001}
```

- `k` = 步骤 key；`v` = 缓存结果；`t` = 记录时的 tokens；`ts` = 写入 epoch 秒（新行使用浮点时间以支持亚秒 TTL）；`d:1` = 淘汰/过期墓碑。
- 命中：返回 `v`；Runner 把结果作为 `source="cache"` 的步骤落盘，`tokens=cost_si=0`，不重新执行。
- 写入：`Step.cache=True`、`StepResult.ok=True` 且 `source != "fallback"`。先序列化/写盘成功，再更新内存。
- `max_entries`：达到上限后按 `policy` 淘汰（默认 `fifo` = 最早插入；`lru` = 最久未使用，`get` 命中会把 key 移到末尾），写墓碑；墓碑数 > `max(64, len(data))` 时自动 `compact()`。
- `ttl_seconds`：条目 `ts` 距今超过 TTL 即视为过期（`get`/`has` 返回未命中，且加载时跳过；写入时清理过期条目并写墓碑防止回退 TTL 后复活）；`stats()["expirations"]` 计数。
- `max_entry_bytes`：单条缓存写入序列化后超过上限时拒绝（`Cache.put` 抛 `ValueError`；Runner 捕获并写 trace `cache_error`，任务继续）。
- `Cache.stats()` 返回 entries/hits/misses/evictions/expirations/hit_rate；CLI `cache-prune` 可按 `--ttl-seconds` / `--max-entries` 清理（默认预览，`--apply` 才原子重写；运行中的 Runner 正在写同一缓存文件时不要执行）。
- 读取兼容旧格式 `{"h": key, "r": value, ...}`；坏行/坏 UTF-8/合法 JSON 但非对象/不可哈希 key 的行逐行跳过（缓存损坏只导致未命中，不崩）。
- `Cache.compact()`：关闭句柄 → 原子重写只保留活跃条目；`Cache.close()` 关闭文件句柄。
- 人工覆盖（`approve(data=...)`）优先于动作缓存且**不写入缓存**；步骤本身仍是 journaled 条目，幂等复跑保留人工修订值。
- 缓存是**优化**：损坏/缺失只导致未命中，不破坏任务正确性；缓存无签名，受 workdir/文件写权限边界保护。

### 轨迹（`trace_path`）

- `Trace(path, max_rows=None)` 可无文件（只保留内存 `rows`）；有路径时 JSONL 追加。`max_rows` 限制内存只保留最近 N 条（文件仍完整；`summary()` 基于保留的 rows）。
- 事件：`step_ok`、`step_skipped`、`step_progress`、`step_heartbeat`、`step_partial`、`scheduler_fallback`、`notify_error`、`retry`、`fallback`、`cache_hit`、`cache_error`、`skip_done`、`step_fail`、`wait`、`still_waiting`、`approve`、`manual_override`、`rejected`、`cancel`、`paused`、`wait_timeout`、`done`、`compact`、`compact_error`、`event_callback_error`、`go_unexpected_result` 等；`approve`/`rejected` 事件含 step/note/by（审批人记录）；CLI `resume` 写 `resumed` 事件。
- `Trace.summary()` 汇总 events/steps/retries/fallbacks/cache_hits/waits/failures。
- 轨迹不是恢复依据；`trace.rows` 默认随进程内存增长，长任务可用 `Trace(max_rows=...)` / `Runner(trace_max_rows=...)` 限制，或关闭文件路径/控制步数。

### `.lock`

- `RunStore.acquire_lock(timeout)`：Windows `msvcrt.locking` / POSIX `flock` 非阻塞加锁；`timeout>0` 每 50ms 重试，超时抛 `RuntimeError("任务目录正在被另一个 Runner 占用：...")`。
- 进程崩溃时 OS 自动释放文件锁，不会留下“死锁文件”；锁文件本身可能保留在目录中。
- POSIX 上删除 `.lock` 后重建可绕过锁（已记录的边界）；不要把 workdir 暴露给不可信写者。

### `.cancel`（跨进程取消请求）

- 由 `python -m taskflow cancel <workdir> [--note ...]` 或 `RunStore.request_cancel(note)` 原子写入；
  Runner 在 `run()` 开始时清除旧标记，并在顺序步骤间、并行调度循环（≤50ms 轮询）与混血事件循环（≤50ms 轮询）检查。
- 检测到请求后：状态置 `failed`，`error="任务已取消[：note]"`，清空审批字段；并行/混血软放弃在跑 Python 线程、取消在途 job（与任务超时同一套收尾），已完成步骤保留；消费后删除 `.cancel`。
- CLI `cancel` 若拿到锁则直接取消 `waiting` 或 `paused` 任务（状态置 `failed` 并写事件），否则对运行中任务写请求；任务未运行且非 waiting/paused 返回 1。取消是协作/尽力而为，不能强杀 Python 步骤；顺序模式只能在当前步结束后停止。

### `.pause`（跨进程暂停请求）

- 由 `python -m taskflow pause <workdir> [--note ...]` 或 `RunStore.request_pause(note)` 原子写入；Runner 在 `run()` 开始时清除旧标记，并在顺序步骤间、并行调度循环与混血事件循环（≤50ms 轮询）检查。
- 检测到请求后：不再提交新步骤/新 job；顺序模式在当前步结束后、并行/混血在已提交的在途步骤/在途 job 收尾后，把状态置 `paused`（`error=""`），写 `paused` 事件 + trace `paused`（带 `note`），消费后删除 `.pause`；已完成步骤保留，审批字段保留。
- 若在等待在途期间出现失败或步骤返回 WAITING，则 `failed`/`waiting` 优先于 `paused`。`cancel` 优先于 `pause`。
- 恢复：`python -m taskflow resume <workdir>` 把 `paused` 改回 `running` 并写 `resumed` 事件（不执行步骤）；之后脚本 `run()` 从 0 重扫（scheme=2 按 key 跳过已完成）或旧 scheme=1 从 cursor 继续；`paused` 状态直接 `run()` 也能续跑。
- CLI `pause` 拿到锁时：已 paused 返回 0；未运行/等待返回 1；锁被占用则写请求返回 0。

## 5. 恢复流程

`RunStore.load()`：

1. 依次尝试 `state.json` → `state.json.bak`（最近成功保存的副本）：
   - 文件存在且合法：读取任务级字段；`key_scheme == 2` 时调用 `_replay_steps()` 用 journal 覆盖 `st.steps`（journal 是步骤结果真实来源）。
   - `key_scheme == 1` → 使用 state 内联 steps；不重放 journal。
   - 文件缺失/解析失败/字段类型错误：继续尝试下一份副本（损坏文件不抛异常）。
2. 两份都不可用时尝试 `_load_from_journal()`；无有效 journal 行则返回 `None`（Runner 视为新任务）。
3. `_load_from_journal()`：按二进制逐行读 `steps.jsonl`，逐行 UTF-8 解码、JSON 解析；非法/半行/结构不符只跳过该行；同名步骤后行覆盖前行；返回 `TaskState(task_id="", steps=..., key_scheme=2)`，`status` 默认 `pending`，并从步骤汇总 tokens/cost_si（仅展示）。
4. Runner 拿到恢复状态后：补 `task_id`（若空）；`run()` 从 0 重扫；每个步骤重新计算 key，`prev.ok and prev.key == key` 则跳过，否则执行；依赖步骤结果按 `needs` 从已恢复 steps 中取。

恢复时的语义边界：

- `state.json` 损坏/缺失时优先从 `state.json.bak` 恢复任务级字段（`status`、`waiting_step`、`approved_step`、`waiting_input`、`task_id`），并叠加 journal 步骤；只有备份也缺失/损坏时才退回 journal-only（此时只恢复步骤结果，任务级字段不恢复，审批状态需重新建立）。
- 若想有意清空任务状态重新开始，需同时删除 `state.json`、`state.json.bak`（并视需要清理 `steps.jsonl`）。`state.json.bak` 与 state 同信任边界（无签名）。
- 恢复依赖步骤定义/context/worker 身份未变；若 key 变化（例如修改 context、步骤函数对应的 `Step.version`、job 规格、worker 版本），该步骤会按新 key 重跑。
- journal 被整体删除/清空/所有行都坏：等价于没有已完成步骤，需要重跑。
- in-flight 步骤没有 journal 行；崩溃后最多重跑这一次（若步骤有外部副作用，应自行做幂等/去重）。
- 写失败是 fail-fast，不做自动重试；修复文件系统/权限后重新 `run()` 即可（已完成步骤已在 journal 中）。

## 6. 压缩与维护

- **状态副本**：`RunStore.save()` 在 `state.json` 写成功后，同步原子写同内容到 `state.json.bak`；备份写失败也 fail-fast 抛 `OSError`（`state.json` 仍是新的有效文件）。
- **DONE 自动 compact**：任务完成时 Runner 调 `store.compact()`（按 journal 最后一行去重，原子重写 `steps.jsonl`）；只压缩 journal，不动 `state.json` / `events.jsonl`。若每步本来只有一行，跳过重写（`compacted=False`）。
- 手动 compact：`python -m taskflow compact <workdir>` 或 `RunStore(workdir).compact(state)`；单写者前提下使用。
- `trim_events(keep_last=N)` / CLI `trim-events --keep N`：只保留最近 N 条事件，原子重写。
- 备份/迁移：复制 workdir（state.json + state.json.bak + steps.jsonl ± 可选 cache/trace）即可；不要同时运行两个 Runner 复制同一个正在写入的目录。
- 清理旧任务：`python -m taskflow gc <runs_dir> --older-than-days N [--status done,failed]` 默认只预览候选；加 `--apply` 才删除符合状态与年龄（按 state.updated）的任务目录。逐目录尝试锁，busy/unreadable 跳过；删除不可恢复，建议先确认预览或保留备份。
- 版本兼容：`key_scheme=1` 旧任务保持旧格式；新任务默认 `2`。修改步骤/任务规格前请评估 key 变化与重跑成本。

### 旧任务离线迁移（`key_scheme=1` → `2`）

`scripts/migrate_state_v1_to_v2.py` 把旧任务的内联 state 迁移为 `state.json`（任务级字段）+ `steps.jsonl`（journal），
并按 scheme=2 重算已完成步骤的 key，迁移后新 Runner 在同 context/步骤定义下仍可直接跳过已完成步骤（不重跑）。

```bash
python scripts/migrate_state_v1_to_v2.py runs/old-task --context-json '{"v": 1}' --dry-run
python scripts/migrate_state_v1_to_v2.py runs/old-task --context-json '{"v": 1}'
# 旧任务带 needs / version / job 时，提供与任务一致的 Step 定义：
python scripts/migrate_state_v1_to_v2.py runs/old-task --spec task_spec.py
```

- `--spec task_spec.py`：文件需定义 `steps`（`Step` 列表，含 `needs`/`version`/`job`），可选定义 `context`；不给 `--spec` 时按旧 `state.steps` 顺序构造等价的无 needs 步骤，context 用 `--context-json`（默认 `{}`）。
- 安全性：脚本获取 workdir 锁（运行中返回 3）；迁移前按旧算法重算每个已记录步骤的 key 并与 `state.json` 里的旧 key 比对，错配（context/步骤定义不符）默认拒绝（返回 4，可用 `--allow-legacy-key-mismatch` 强制）；`--dry-run` 只输出旧/新 key 与步骤计划；正式迁移先备份 `state.json`/`steps.jsonl` 为 `*.v1.bak`（已存在加时间戳），再原子写 journal 与 `state.json`，最后重新加载校验 key/tokens。
- 退出码：0 成功（已是 scheme=2 时输出 `migrated=false`）；2 workdir/state/参数错误；3 workdir 被占用；4 旧 key 校验失败/不可迁移。
- 限制：迁移只处理已记录的步骤；迁移后新增步骤应追加在原步骤之后。若旧任务实际使用了与提供 spec/context 不同的定义，请修正输入后再迁移（否则会按新 key 重跑）。

## 7. 与其它模块的交互

- Runner 在状态切换时调用 `store.save()`；每步完成调用 `store.append_step()`；结束时 `store.close()`（关闭 journal/events 句柄并释放锁）。
- `cli.py` 只读写 workdir 文件，不执行步骤；`inspect`/`list` 只读；`approve`/`cancel`/`pause`/`resume`/`trim-events`/`compact` 获取 workdir 锁（`cancel`/`pause` 遇到占用会写 `.cancel`/`.pause` 请求）。
- 缓存不参与 `steps.jsonl` 恢复判断；缓存命中只发生在步骤被判定为需要执行后、真正调用 `fn`/job 之前。
- 任何并发/写入修改（外部脚本直接改 state/journal）都不在支持范围内；违反单写者锁可能导致状态不一致。
