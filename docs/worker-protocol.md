# Worker 协议与扩展

适用版本：`0.15.x`。实现：[`src/taskflow/jobs.py`](../src/taskflow/jobs.py)、[`hybrid.py`](../src/taskflow/hybrid.py)、[`py_scheduler.py`](../src/taskflow/py_scheduler.py)；参考实现：[`hybrid/cpp/cpu_worker.cpp`](../hybrid/cpp/cpu_worker.cpp)、[`hybrid/cpp/cuda_worker.cu`](../hybrid/cpp/cuda_worker.cu)、[`examples/gpu_worker_cupy.py`](../examples/gpu_worker_cupy.py)、[`examples/gpu_worker_torch.py`](../examples/gpu_worker_torch.py)。

## 1. 模型

`Step(name, fn=None, job={...})` 表示一个由执行层完成的作业。执行层根据 `job["kind"]` 分派：

- 内置：`primes` / `hash` / `sleep`（Go 原生计算；无 Go 时 `PyScheduler` 提供同语义的 Python 实现）。
- 自定义：`register_job_kind(name, normalize, ...)` 注册的 native worker。

两种 worker 形态：

| 模式 | 适用 | 进程模型 | 结果协议 |
|---|---|---|---|
| `oneshot` | 短作业、每次启动成本低 | 每个 job 启动一个进程 | 退出码 0，stdout **恰好一行 JSON** |
| `daemon` | GPU/模型、加载成本高 | 每个 worker 常驻，顺序复用多个 job | stdin/stdout JSON Lines：`ready` → `run` → `result` → `shutdown` |

Go 调度器与 `PyScheduler` 对两种模式提供一致的校验、超时、输出上限、进程树回收和错误语义。调用方也可以直接向 `GoScheduler.submit(job_id, kind, spec)` / `PyScheduler.submit(...)` 提交低层 wire spec（受信原语）。

## 2. 注册自定义 kind

```python
register_job_kind(
    name, normalize,
    argv=None, max_output=1 << 20,      # oneshot 参数（默认 1MiB）
    *,
    worker=None, worker_args=(), mode=None,
    env=None, version=None,
    startup_timeout_ms=30_000,
)
```

| 参数 | 说明 |
|---|---|
| `name` | 非空字符串；不能与内置 `primes/hash/sleep` 重名；同名重复注册会覆盖 |
| `normalize` | 必须可调用：`normalize(job: dict) -> dict`；必须返回可 JSON 序列化 dict；若返回的 `kind` 缺失会自动补为注册名；若带 `kind` 必须等于注册名 |
| `argv` | oneshot 必需：`argv(spec: dict) -> list[str]`；非空、全字符串、不含 NUL；`argv[0]` 必须为存在的文件 |
| `worker` | daemon 必需；可执行文件路径或命令前缀（如 `[sys.executable, "worker.py"]`）；`worker_args` 为字符串序列；第一个元素必须是存在的文件 |
| `mode` | `"oneshot"` 或 `"daemon"`；省略时：给了 `worker` 且未给 `argv` → `daemon`，否则 `oneshot` |
| `env` | `{str: str}`；以合并到当前进程环境的方式注入 worker 进程（不覆盖其他变量）；例如 `CUDA_VISIBLE_DEVICES`、`OMP_NUM_THREADS` |
| `version` | 非空字符串；显式 worker 版本，进入 `native_identity` |
| `max_output` | worker 输出上限，整数 `[1024, 64MiB]`；默认 1MiB |
| `startup_timeout_ms` | daemon `ready` 握手超时，整数 `[100, 3_600_000]`；默认 30,000ms |

身份进入步骤 key：

- 给 `version` → `native_identity = "version:<version>"`。
- 未给 `version` 但给了 `worker`/`argv[0]` → 对 worker 文件内容计算 SHA-256，取前 16 位：`"sha256:<16hex>"`。
- 两者都没有 → 无 `native_identity`。

`register_job_kind` 是**进程级、代码级**配置（受信），不是运行期不受信插件。`normalize` 必须校验并限制字段，避免不可信输入进入 `argv` 或常驻请求。

相关函数：`unregister_job_kind(name) -> bool`、`get_job_kind(name)`、`list_job_kinds()`；可在测试/示例结束时清理注册。

## 3. 内置 job 规格

内置 job 由 `normalize_job` 白名单校验，未知字段丢弃：

| job | 范围 | worker 输出 / 结果 `data` |
|---|---|---|
| `{"kind": "primes", "n": N}` | `2 <= N <= 200_000_000` | `{"mode":"primes","n":N,"count":C,"sum":S}`；`<= N` 的素数数量与总和 |
| `{"kind": "hash", "size": S, "rounds": R}` | `1 <= S <= 50_000_000`，`1 <= R <= 100_000` | `{"mode":"hash","size":S,"rounds":R,"hash":"<16hex>","bytes":S*R}`；FNV-1a 64，字节模式 `(i*31+7)&0xff`，重复 `R` 轮 |
| `{"kind": "sleep", "ms": M}` | `0 <= M <= 3_600_000` | `{"mode":"sleep","ms":M}` |

内置 job 的 worker 输出是一行 JSON；`StepResult.data` 为该 JSON 对象。

## 4. 调度器 wire 格式

### 4.1 自定义 job → 调度器

`job_to_wire(job, timeout_ms)` 把规范 job 转换为：

- **oneshot**：
  ```json
  {"mode":"oneshot","argv":["D:\\worker.exe","--size","100"],"timeout_ms":600000,"max_output":1048576,"env":{"CUDA_VISIBLE_DEVICES":"0"}}
  ```
- **daemon**：
  ```json
  {"mode":"daemon","spawn":["python.exe","worker.py","--daemon"],"request":{"kind":"gpu_sum_sq","mode":"sum_sq","n":1000000},"env":{"CUDA_VISIBLE_DEVICES":"0"},"startup_timeout_ms":30000,"timeout_ms":600000,"max_output":1048576}
  ```
- 内置 job（发送给 Go 调度器）：
  ```json
  {"op":"submit","id":"p1","kind":"primes","spec":{"n":2000000,"timeout_ms":600000}}
  ```

`Step.timeout` 若设置，作为 `timeout_ms` 覆盖调度器默认 `job_timeout_ms`（默认 600,000ms）。`max_output` 与 `startup_timeout_ms` 来自 `register_job_kind`。

### 4.2 调度器 ↔ Go 进程（内部协议）

Python 侧 `GoScheduler` 通过 stdin/stdout JSON Lines 与常驻 Go 进程通信：

- 启动：`{"op":"ping"}` → `{"op":"pong","workers":N}`（默认 10s 超时）。
- 提交：`{"op":"submit","id":"<id>","kind":"<kind>","spec":{...}}`；队列容量 1024，满时阻塞提交（背压）。
- 取消：`{"op":"cancel","id":"<id>"}`；无响应，结果最终回 `{"ok":false,"error":"已取消"}`。
- 结果：每个 submit 恰好一个 `{"op":"result","id":"...","ok":true,"kind":"...","output":"<一行 JSON 字符串>","error":"","exit_code":0,"elapsed_ms":N}` 或 `ok:false` 带错误。
- 中间消息（可选，v2）：daemon worker 的 `progress` / `heartbeat` / `partial` 行被转发为同 op 的事件 `{"op":"progress|heartbeat|partial","id":"...","kind":"...","data":...}`；`GoScheduler.get_event()` 与 `PyScheduler.get_event()` 返回相同外形；`Runner` 收到后写 `step_progress` / `step_heartbeat` / `step_partial` 事件 + trace。progress/partial 不替代 result；heartbeat 不替代 result，但会续期当前 job 超时窗口（每次续满 tms）；id 不匹配或 data 非法按坏响应丢弃 worker 并报错。
- 关闭：`{"op":"shutdown"}`。Go 进程的日志只写 stderr；客户端保留 stderr 尾部用于报错（最多 200 行）。
- `GoScheduler` 由调用方管理生命周期（`with`/`close()`）；同一时刻只应服务一个 `Runner`；Runner 不关闭外部 scheduler。

低层 Go `submit` 可传任意 spec（oneshot/daemon 字段），属于受信调用方能力；普通业务应通过 `register_job_kind` + `Step.job` 使用。

## 5. oneshot 契约

调度器以 `argv` 直接 exec worker（**不经过 shell**）：

1. 进程启动，stdout 必须输出**恰好一行**合法 JSON（结果对象）；退出码必须为 0。
2. `stderr` 可写诊断信息；保留尾部 ≤ 64KiB，用于错误消息。
3. 非 0 退出、非 JSON、多行/空 stdout、输出超过 `max_output`、超时均按 job 失败处理。
4. 结果必须是确定性的（相同 spec → 相同输出），否则会破坏幂等 key 与缓存语义。
5. 超时到点调度器尝试回收整棵进程树（Windows `taskkill /T /F`；POSIX 进程组）；worker 故意 detached 的孙进程不保证回收。
6. 每次 job 都启动新进程，失败/超时后进程被丢弃；重试会重新启动。

示例 worker 输出：

```json
{"mode":"primes","n":2000000,"count":148933,"sum":142913828922}
```

## 6. daemon 契约

### 6.1 报文

| 方向 | 报文 |
|---|---|
| worker → 调度器（启动后） | `{"op":"ready"}`（v1）或 `{"op":"ready","protocol":2}`（v2；protocol 仅接受 1/2，缺省 1） |
| 调度器 → worker（job） | `{"op":"run","id":"<job id>","spec":{...规范化 job 字段...}}`（v2 worker 额外带 `"protocol":2`；v1 不带） |
| worker → 调度器（进度，可选 0..N 条） | `{"op":"progress","id":"<job id>","data":<任意 JSON>}` |
| worker → 调度器（心跳，可选 0..N 条，v2） | `{"op":"heartbeat","id":"<job id>","data":<任意 JSON，可省略>}`；每次心跳续期当前 job 超时窗口 |
| worker → 调度器（部分结果，可选 0..N 条，v2） | `{"op":"partial","id":"<job id>","data":<任意 JSON>}` |
| worker → 调度器（成功） | `{"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>}` |
| worker → 调度器（业务错误） | `{"op":"result","id":"<job id>","ok":false,"error":"<消息>"}` |
| 调度器 → worker（关闭） | `{"op":"shutdown"}` |

- 所有报文都是**一行** JSON；stdout 只能输出协议行；诊断信息写 stderr（尾部 ≤64KiB）。
- `id` 必须原样回传；`spec` 是 `normalize(job)` 后的字段（可能包含 `kind` 与业务字段；示例 worker 读取 `mode`/`n` 等）。
- `ready` 必须在 `startup_timeout_ms` 内收到；否则启动失败（`native worker 启动失败`/超时类错误）。
- 协议版本协商：`ready` 可带 `protocol`（显式 1 或 2；缺省按 v1）；其他值（含字符串/布尔/高版本）视为启动失败（错误含 `协议版本不支持`）。调度器仅在 v2 worker 的 `run` 中附带 `"protocol":2`；v1 worker 的 `run` 报文与旧版完全一致。
- 每个 `run` 恰好一个 `result`；一个 worker 内 job **串行**处理。
- 可选中间消息：在 `run` 与 `result` 之间可输出 0..N 条 `progress` / `heartbeat` / `partial` 行；`id` 必须匹配当前 job；`progress`/`partial` 的 `data` 必须存在且为合法 JSON，`heartbeat` 的 `data` 可省略（存在时须合法）；每行仍受 `max_output` 行上限约束。`progress`/`partial` 不消耗额外超时；`heartbeat` 续期：每收到一条 heartbeat，当前 job 的 deadline 重置为「现在 + tms」；非法 id/消息丢弃 worker 并报错。`ok:false`/result 之后不应再发旧 job 的中间消息。oneshot worker 仍只输出一行结果，不支持 progress/heartbeat/partial。
- 收到 `shutdown` 应退出 0；调度器关闭时先 graceful shutdown，超时未退再杀进程树。

### 6.2 热池生命周期

- 热池按 `(spawn, env, max_output)` 分组（Go 池和 `PyScheduler._DaemonPool` 各自维护）；空闲 worker 可复用，空闲数量 ≤ `workers`。
- `ok:false` 是业务错误：worker **保持存活**，可继续处理下一个 job。
- 以下情况 worker 被丢弃，下个 job 会启动新 worker：超时、崩溃/退出、坏 JSON/协议错误、响应行超过 `max_output`、启动握手失败。
- 任务取消：取消排队/在途 job；daemon 取消当前 job 后丢弃该 worker（后续 job 重起），结果按失败/`已取消` 处理。
- worker 内一个 job 串行处理；需要批处理/并发由 worker 自身或注册多个 worker 实现。
- daemon 只在调度器上下文可用；直接调用 `run_py_job(..., daemon_pool=None)` 不支持 daemon。

### 6.3 参考 worker

- `hybrid/cpp/cuda_worker.cu`：CUDA C++ 常驻 worker；`sum_sq` 使用 int64 `atomicAdd` GPU kernel；`ready` 前预热 n=4；结果字段 `mode/n/sum/device/backend="cuda-cpp"`；坏 mode 返回 `ok:false` 后仍复用。构建示例：
  ```bash
  nvcc -O2 -std=c++17 -arch=sm_86 -o cuda_worker hybrid/cpp/cuda_worker.cu
  python examples/cuda_worker_demo.py --bin ./cuda_worker
  ```
- `examples/gpu_worker_cupy.py`：`ready` 前用最小 kernel 预热；`sum_sq`，n∈[1, 2_000_000]；结果 `device`/`backend` 视实现而定。
- `examples/gpu_worker_torch.py`：`torch.cuda.is_available()` 检查，`--device cuda|cpu`。
- GPU worker 的显存/并发由 worker 自己或上层管理；taskflow 只注入环境变量（如 `CUDA_VISIBLE_DEVICES`）并按进程数限制并发。

## 7. 失败、重试与取消

对于任何 job（内置或自定义）：

1. 参数/范围错误 → 立即失败（不执行 worker；或 worker 返回 `ok:false`）。
2. 超时、非 0 退出、坏输出、输出超限、worker 崩溃 → 该 job 失败。
3. 失败后 Runner 按 `Step.retries` 重试（指数退避；job 失败重试同样受 `max_workers` 在途约束）；仍失败则调用 `Step.fallback(payload)`（如果设置），否则任务 `failed`。
4. `StepResult.data` 为 worker 成功输出解析后的 JSON；`source` 为 `hybrid:<kind>`（Go 内置）、`python:<kind>`（Python 内置）、`native:<kind>`（自定义 worker）。
5. 超时/取消/失败不会让调度器崩溃；daemon/oneshot 坏 worker 会被丢弃；Go 调度器进程意外退出时，Runner 首次自动回退 PyScheduler 并重提交在途 job（至少一次语义，写 `scheduler_fallback` 事件/trace），回退后再次退出或回退失败才 failed；之后仍可用新 Go 调度器在同 workdir 恢复。

错误消息示例：`primes 超时（40ms）`、`native 超时（150ms）`、`native worker 不存在: ...`、`未知 mode: ...`、`Go 调度器意外退出...`。

## 8. 实现 checklist

编写新的 native/GPU worker 时：

- [ ] oneshot：stdout 只输出一行结果 JSON；成功退出 0；错误写 stderr 并非 0 退出；不通过 shell 执行。
- [ ] daemon：启动后打印 `{"op":"ready"}`（或 v2 的 `{"op":"ready","protocol":2}`）；逐行读取 stdin；原样回传 `id`；`ok:false` 后保持服务；`shutdown` 优雅退出；协议行外内容只写 stderr；可选在 `result` 前输出 `progress`/`heartbeat`/`partial` 行（同样原样回传 `id`）；长任务建议定期 `heartbeat` 以在超时窗口内续期。
- [ ] 结果确定性：不包含耗时、PID、随机数或运行环境变化字段（`device` 名称最好稳定；不要放 GPU 内存剩余等动态值）。
- [ ] 所有输入字段都由 `normalize` 白名单校验；不要信任外部拼接的 argv/spec。
- [ ] 超时要能取消/退出（或由调度器杀进程树）；GPU 初始化放在 `ready` 之前，失败立即退出并写 stderr。
- [ ] 用 `register_job_kind(..., worker=[...], worker_args=("--daemon",), env=..., version=...)` 注册；换二进制/版本会使 `native_identity` 变化，触发重跑/缓存失效。
- [ ] 输出大小受限（`max_output`，默认 1MiB，最大 64MiB）；不要把大二进制塞进 JSON（传文件路径）。
- [ ] 在 `tests/` 或示例中验证：幂等复跑、业务错误后复用、超时/崩溃重起、环境变量注入。

## 9. 安全边界

- worker 可执行文件及其行为（文件访问、GPU、网络）由注册方负责；taskflow 不做 OS 沙箱、降权、文件系统隔离。
- `env` 按注册方提供的键值注入；不要把凭据放进会被日志/错误打印的位置。
- 进程树回收是尽力而为；不保证杀故意 detached 的孙进程。
- 不强制 CPU/内存/磁盘/GPU 显存配额；用容器/cgroup 或 worker 自限。
- `GoScheduler.submit()` / 低层 stdin 可以传任意 argv/spawn，只应对受信调用方开放。
