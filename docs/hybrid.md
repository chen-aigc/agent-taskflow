# 固定内置 + 通用 native worker：Go 原生池 / C++·GPU worker / Python 保底

> 2026-12-31 · 分支 `feat/hybrid-go-cpp`（基于 `feat/parallel-dag` v0.4.1，当前版本 v0.9.0）
>
> v0.9.0 起：**内置算子（`primes`/`hash`/`sleep`）+ 代码级注册的自定义 JobKind / native worker**。行业可以把任意可执行（C++ / CUDA / GPU / Rust…）注册为 job kind，由 Go 并发池或 Python 保底执行（`argv` 直接 exec、不经 shell、硬超时杀进程、stdout/stderr 上限、一行 JSON 输出）；Python 负责编排/状态/审批/缓存，Go 负责并发与调度——**两层与行业无关，计算后端可替换**。
>
> v0.7.0 曾移除 C++ worker 层与外部 worker 接口（只剩 Go 三种内置算子），v0.9.0 按“通用性/GPU 行业”重新引入：**C++ 参考 worker 恢复**（`hybrid/cpp/cpu_worker.cpp`），并升级为通用的 `register_job_kind` 扩展点（不是运行期不受信任插件）。

![taskflow 架构](hybrid_architecture.png)

## 一、分工（行业无关的三层）

```
┌──────────────────────── Python（taskflow Runner）────────────────────────┐
│ DAG 依赖（Step(needs)）· key（step+ctx+needs+job+version）· journal        │
│ state.json · 缓存（含上限淘汰）· WAITING/approve · 重试/退避/降级 · 超时   │
└───────────────┬──────────────────────────────────────────────────────────┘
                │ JSON Lines（stdin/stdout，一行一条；stderr 只留日志）
┌───────────────▼──────────────── Go（go_scheduler 常驻进程）───────────────┐
│ worker 池（-workers N）· 阻塞提交（背压）· 按 id 回 result                │
│ 内置计算（Go 原生）：primes 埃氏筛 / hash FNV-1a 64 / sleep               │
│ 自定义 native worker：argv 直接 exec（不经 shell）· 硬超时杀进程          │
│   stdout ≤ max_output（默认 1MiB，最大 64MiB）· stderr ≤ 64KiB · JSON 校验 │
└───────────────┬──────────────────────────────────────────────────────────┘
                │ argv（C++ / CUDA / GPU / 任意可执行）
┌───────────────▼──────────────── 计算后端（行业扩展点）────────────────────┐
│ cpp/cpu_worker.cpp（参考：primes / hash；g++ 构建）                      │
│ 你的 worker：图像/视频/仿真/数值/加密/…；GPU 用 nvcc 编 CUDA worker      │
│ 约定：argv 入口，stdout 一行 JSON，退出码 0；错误写 stderr + 非 0 退出   │
└───────────────────────────────────────────────────────────────────────────┘
```

没有 Go 时：Python 侧 `PyScheduler`（`src/taskflow/py_scheduler.py`）用纯 Python 执行内置操作（同校验/同输出/同超时；`workers` 个线程 + 协作 deadline 检查；受 GIL 限制、定位保底、不是性能路径），同时**同样支持自定义 native worker**（Python 保底以子进程方式启动 argv，硬超时杀进程、输出上限一致）。所以没有 Go 也能跑 C++/GPU worker。

## 二、目录与构建

```
hybrid/cpp/cpu_worker.cpp         C++ 参考 native worker（argv 入口 + 一行 JSON；g++ 构建；CUDA/GPU 同一契约）
hybrid/go_scheduler/main.go       Go 并发池 + 内置 primes/hash/sleep + native worker 执行
hybrid/go_scheduler/main_test.go  6 个单测 + 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/build.ps1 / build.sh       构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/，不入库）
src/taskflow/jobs.py              内置 job 校验 + JobKind 注册表（自定义 native worker 的 normalize/argv）
src/taskflow/hybrid.py            GoScheduler / open_scheduler / job_to_wire / 协议翻译
src/taskflow/py_scheduler.py      PyScheduler（纯 Python 保底：内置算子 + native worker 子进程）
src/taskflow/runner.py            Step(job/timeout/retry_*/version) + Runner(scheduler) 调度
tests/test_hybrid.py              13 条 Go 并发/缓存/审批/幂等用例
tests/test_hybrid_security.py     9 条安全回归（Windows 上 POSIX 锁边界 1 条 skip）
tests/test_local_extreme.py       6 条本地增强用例（超时/退避/version）
tests/test_py_fallback.py         8 条 Python 保底用例（输出/自动回退/并发/校验/超时/对拍）
tests/test_native_jobs.py         7 条自定义 JobKind / native worker 用例（双引擎/超时/输出上限/C++ worker/并行/幂等缓存）
```

构建（Go 必需；本机实测 Go 1.23.4 + g++ 16.2；没有 g++ 时跳过 C++ 参考 worker）：

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
```

```bash
sh hybrid/build.sh
```

只做 Python 步骤时不需要任何工具链；不构建 Go/C++ 也能用 `job` 步骤（自动 Python 保底；自定义 native worker 只需你的 worker 可执行文件存在）。

## 三、用法

### 1) 内置 job

```python
from taskflow import GoScheduler, Runner, Step, StepResult

def plan(payload):
    return StepResult(data={"n": 5000000})

def merge(payload):
    prior = payload["prior"]
    return StepResult(data={"total": sum(v["count"] for v in prior.values())})

steps = [
    Step("plan", plan, needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 3000000}),
    Step("h1", None, needs=["plan"], job={"kind": "hash", "size": 5000000, "rounds": 4}),
    Step("merge", merge, needs=["p1", "p2", "h1"]),
]

with GoScheduler("hybrid/bin/go_scheduler.exe", workers=4) as sched:
    r = Runner(steps, workdir="runs/go-1", scheduler=sched, max_workers=4)
    print(r.run().status, r.result_of("merge"))
```

- 普通步骤仍是 `Step(name, fn, ...)`；job 步骤是 `Step(name, None, job={...}, needs=[...])`，`fn` 与 `job` 不能同时给。
- 传 `scheduler=GoScheduler(...)` 用 Go 池（`max_workers` 省略时默认取 `scheduler.workers`）；**不传 scheduler 也能跑**：`Runner` 自动用 `PyScheduler` 保底（`workers=max_workers`，默认 1）。
- `open_scheduler(go_bin="hybrid/bin/go_scheduler.exe", workers=4)`：Go 二进制可用就用 Go，缺失/启动失败自动回退 Python（`sched.backend` 为 `"go"`/`"python"`，回退时 `sched.fallback_reason` 说明原因；`python_fallback=False` 则不回退）；也可以直接 `PyScheduler(workers=4)`。
- `GoScheduler`/`PyScheduler` 生命周期由调用方管理（`with` 或 `close()`），Runner 不会关闭外部传入的 scheduler；同一 scheduler 同一时刻只给一个 Runner 用。
- `examples/hybrid_demo.py` 是完整可跑示例（产物在 `runs/hybrid-demo/`，gitignore）。

### 2) 自定义 JobKind / native worker（C++ / CUDA / GPU / 任意行业可执行）

```python
from taskflow import register_job_kind, Step

register_job_kind(
    "gpu_matmul",
    normalize=lambda job: {"m": int(job["m"]), "n": int(job["n"]), "k": int(job["k"]),
                           "data": str(job["data"])},          # 白名单/校验由你负责
    argv=lambda spec: [r"D:\gpu\matmul_worker.exe", str(spec["m"]), str(spec["n"]),
                       str(spec["k"]), spec["data"]],
    max_output=4 << 20,                                    # stdout 上限（默认 1MiB，最大 64MiB）
)
steps = [Step("mm", None, needs=[], timeout=120, retries=2,
              job={"kind": "gpu_matmul", "m": 4096, "n": 4096, "k": 4096, "data": "input.bin"})]
```

- **注册是代码级、受信配置**（与业务代码同级），进程级注册表；不是运行期插件发现/不受信输入。`normalize(job) -> dict` 校验并返回白名单字段（缺 `kind` 自动补；多余字段由你决定丢弃或报错）；`argv(spec) -> list[str]` 生成命令行（`argv[0]` 必须存在，否则分发时报 `native worker 不存在`）。
- **worker 契约**：任意可执行（C++/CUDA/GPU/Rust/…）；stdout 只输出**一行 JSON** 作为 `StepResult.data`（退出码 0）；错误写 stderr 并非 0 退出；**不经 shell**（argv 直接 exec）；硬超时（`Step.timeout` 或调度器 `job_timeout_ms`，默认 10 分钟）到点杀进程；stdout ≤ `max_output`（默认 1MiB，夹到 [1KiB, 64MiB]）、stderr ≤ 64KiB，超限即失败；输出必须确定（不含耗时/随机数，否则破坏幂等 key 与缓存）。
- **CUDA / GPU**：`nvcc -O3 -o gpu_worker gpu_worker.cu`（或调用 TensorRT/cuBLAS/PyTorch 命令行）；GPU 对子进程可见；把可执行文件路径与参数写进 `argv` 即可。GPU 计算本身在 worker 内，Go/Python 只负责调度、超时与结果落盘；同一 GPU worker 可同时被 Go 池（`workers=N`）拉起多个进程（显存/队列由 worker 自己控制）。
- **C++ 参考 worker**：`hybrid/cpp/cpu_worker.cpp` 实现 `primes`/`hash` 两个 CLI 示例，`g++ -O3 -std=c++17` 构建；`examples/native_worker_demo.py` 把它注册成 `cpp_primes`/`cpp_hash`，演示 Go 池与 Python 保底两条路径（同一 workdir 幂等跳过）。
- **双引擎**：`job_to_wire` 对自定义 kind 生成 `(kind, {"argv": [...], "timeout_ms": ..., "max_output": ...})`；Go 池执行 `exec.CommandContext(argv[0], argv[1:]...)`，Python 保底执行 `subprocess.Popen(argv)`；两者都硬超时杀进程、输出上限一致、错误文案一致（`native 超时（Nms）`、`native 退出码 N：…`、`native 输出不是合法 JSON`、`native 输出超过限制（stdout X / stderr Y 字节）`）。
- **source**：内置 Go 为 `hybrid:<kind>`，内置 Python 为 `python:<kind>`；自定义 kind 不分引擎统一为 `native:<kind>`。

## 四、内置 job 规格与校验

| job | 含义 | 范围 / 输出 |
|---|---|---|
| `{"kind": "primes", "n": N}` | 埃氏筛（Go 奇数位图 / Python 奇数位图） | `2 ≤ N ≤ 200,000,000`；`{"mode":"primes","n":N,"count":C,"sum":S}` |
| `{"kind": "hash", "size": S, "rounds": R}` | FNV-1a 64，字节模式 `(i*31+7)&0xff` | `1 ≤ S ≤ 50,000,000`、`1 ≤ R ≤ 100,000`；`{"mode":"hash","size":S,"rounds":R,"hash":"…","bytes":S*R}` |
| `{"kind": "sleep", "ms": M}` | 可取消 sleep（并发/调度测试） | `0 ≤ M ≤ 3,600,000`；`{"mode":"sleep","ms":M}` |

- 内置 job：`normalize_job()` 只保留白名单字段（`bin`/`args`/`cmd`/`shell`/`argv` 等全部丢弃），类型/范围不对初始化即 `ValueError`；`job_to_wire()` 每次分发前重新校验（`Step.job` 是可变 dict）。
- 自定义 kind：`normalize_job()` 调用注册的 `normalize`，分发时再次校验并调用 `argv` 构造器；`argv[0]` 不存在 → `native worker 不存在`；未注册 kind → `ValueError` 并提示 `register_job_kind`。
- 未知 kind 的报错文案（低层 Go/Python 协议）：`不支持的 job kind: "x"（固定内置：primes / hash / sleep）`。

### Python 保底执行（PyScheduler）

- **何时走 Python**：`Runner` 未传 `scheduler`（自动）；显式 `PyScheduler(workers=4)`；`open_scheduler(go_bin=...)` 在 Go 二进制缺失/启动失败时自动回退（`backend="python"`，`fallback_reason` 记录原因）。
- **语义一致**：同一校验/范围/确定性输出 JSON/错误文案；事件形状与 Go 协议相同；`jobs` 队列容量 1024、满时阻塞提交（背压）；`workers` 个 daemon 线程消费。
- **来源与续跑**：key 不含 source/引擎/二进制路径，所以同一 workdir 可在 Go 与 Python 之间互相续跑/命中缓存。
- **超时**：内置 `primes` 在筛法外循环与每 1M 计数检查 deadline；`hash` 每 64KiB 字节块检查；`sleep` 到点取消；native worker 到点 `kill()`。到点返回 `<kind> 超时（Nms）` / `native 超时（Nms）`，随后走 retries → fallback → failed。
- **性能边界**（本机 16 核，单作业）：primes 1M Go 0.084s / Py 0.110s；hash 1M×2 0.087 / 0.237s；primes 40M 0.125 / 1.378s；hash 10M×10 0.164 / 8.137s；4 × hash 10M×10（workers=4）0.163 / 32.913s（GIL 串行化）；200 × sleep(0)（workers=8）0.102 / 0.091s。保底用于可用性，重活请用 Go 内置或 native worker。
- **边界**：PyScheduler 内置算子在进程内执行、没有子进程/协议 IO，所以不存在 Go 被 kill 的 eof 场景；native worker 是子进程；内部错误以 `ok=false` 返回；`close()` 等队列跑完（daemon 线程，超时后收尾）。

## 五、调度语义

| 项 | 行为 |
|---|---|
| 并发上限 | Python 步骤 + job 作业合计 ≤ `max_workers`；Go 池自身容量 `GoScheduler(workers=N)`（默认 CPU 核数） |
| 依赖 | `Step(needs)`：就绪才提交；`needs=[]` 无依赖、`needs=None` 依赖全部前序（仍串行）；依赖计数 + 就绪队列 O(N+E) |
| 有界在途 | 最多 `max_workers` 个在跑；失败/WAITING 后停止提交新步骤，只等在跑任务收尾并记录已完成 |
| 背压 | Go `jobs` channel（容量 1024）满时**阻塞提交**等 worker 腾位，不返回“队列已满”；`Runner.max_workers` 可远大于 Go 池（1300 作业 × 4 workers / `max_workers=1500` 全部完成） |
| key | 与并行模式相同公式；job 步骤把规范化 `job` 规格放进 key（改 N/size/rounds/自定义字段会重跑）；`Step.version` 非 None 时也进 key；同规格幂等复跑直接跳过（零提交） |
| 顺序 ↔ 并行 | `max_workers=1` 与 `>1` 的 job 调度 key 一致，可互相续跑（测试覆盖） |
| 重试 / 退避 / 降级 | 参数错误/超时/坏输出/worker 失败按 `retries` 重新提交；`retry_delay/backoff/max_delay/jitter` 控制退避（job 失败后在 `delayed_go` 等定时器，仍占在途名额，失败/WAITING 后不再提交）；trace retry 记录 `delay`；仍失败走 `fallback(payload)` → 否则 `failed` |
| 每步超时 | `Step(timeout=秒)` → `spec.timeout_ms` 覆盖调度器 `job_timeout_ms`：Go 内置 `primes/hash` 检查 context、`sleep` 到点取消；native worker 由 Context/Popen 超时杀进程。错误如 `primes 超时（40ms）`/`hash 超时（50ms）`/`sleep 超时（60ms）`/`native 超时（150ms）`。Python 步骤是软超时（daemon 线程无法强杀） |
| WAITING / approve | job 作业不返回 WAITING；Python 步骤 WAITING 时批准前不提交依赖它的作业；`approve()` 后已完成跳过、只补跑等待/未跑步骤 |
| 缓存 | `Step(cache=True)` + `Runner(cache_dir=...)`：job 步骤按含 job 规格的 key 跨 workdir 命中；命中 `tokens=0, source="cache"`；fallback 不缓存；key 不含引擎，跨引擎命中 |
| 结果来源 | 成功 job 的 `StepResult.source`：Go 内置 `hybrid:primes|hash|sleep`、Python 内置 `python:primes|hash|sleep`、自定义 native worker `native:<kind>`；`data` 是输出 JSON 解析后的对象 |
| 故障 | Go 进程意外退出/协议坏行：在途 job 记为失败、停止提交，等在跑 Python 步骤收尾后任务 `failed`；新 Go 调度器 + 同 workdir 重跑可恢复；native worker 失败只影响该 job（`ok=false` → retry/fallback/failed），不打崩调度器 |

### key 与顺序模式的差异

只有 job 步骤的 key 多了 `job` 字段；`Step.version` 非 None 时所有步骤 key 多一个 `version` 字段；默认（无 version、纯 Python）的 key 与旧版一致。含 job 步骤的任务可不带 `scheduler`（自动 `PyScheduler` 保底）或带 `GoScheduler`；两者 key 一致，可互相续跑/共享缓存；纯 Python 步骤可在普通并行与 job 执行模式间共享已完成结果。

## 六、协议（JSON Lines）

Python → Go（stdin）：

```json
{"op":"ping"}
{"op":"submit","id":"p1","kind":"primes","spec":{"n":2000000,"timeout_ms":600000}}
{"op":"submit","id":"h1","kind":"hash","spec":{"size":5000000,"rounds":4,"timeout_ms":600000}}
{"op":"submit","id":"s1","kind":"sleep","spec":{"ms":100,"timeout_ms":600000}}
{"op":"submit","id":"g1","kind":"gpu_matmul","spec":{"argv":["D:\\gpu\\matmul_worker.exe","4096","4096","4096","input.bin"],"timeout_ms":120000,"max_output":4194304}}
{"op":"shutdown"}
```

Go → Python（stdout，只有这些 JSON 行）：

```json
{"op":"pong","workers":4}
{"op":"result","id":"p1","ok":true,"kind":"primes","output":"{\"mode\":\"primes\",...}","error":"","exit_code":0,"elapsed_ms":72}
{"op":"result","id":"g1","ok":true,"kind":"gpu_matmul","output":"{\"result\":...}","error":"","exit_code":0,"elapsed_ms":15}
```

- 启动后 Python 先 `ping` 等 `pong`（默认 10s 超时，失败时返回 stderr 尾部）。
- 每个 `submit` 恰好对应一个 `result`（即使失败）；Go worker 完成即写，不保证顺序。
- `submit` 是阻塞背压：`jobs` 队列满时等 worker 腾位再继续读 stdin，不丢作业、不报“队列满”。
- 自定义 kind：`spec` 带 `argv`/`timeout_ms`/`max_output`；Go 对非内置 kind 走 native 执行（`argv` 为空时报 `不支持的 job kind`）；`PyScheduler` 同样执行 `argv`（`subprocess.Popen`）。
- Go 日志只写 stderr；Python 保留最近 200 行用于报错（`stderr_tail()`）；结果 `output` 是一行 JSON 字符串，不是合法 JSON 会按失败处理并走重试/降级。

## 七、安全边界

- **内置算子无执行原语**：Go 内置 `primes/hash/sleep` 不发任何子进程；Python 保底的内置算子也不发子进程。
- **自定义 native worker 是受信扩展**：`register_job_kind(name, normalize, argv)` 是**代码级**配置（与业务代码同级信任），不是运行期不受信插件；`normalize` 必须校验/限制不可信字段，`argv` 只放规范化后的值（不要让用户输入未经校验直接进入 `argv`）。低层 `GoScheduler.submit()`/Go stdin/`PyScheduler.submit()` 可直接传 `argv`，只对可信调用方开放，**不要暴露给不可信输入**。
- **执行方式**：不经 shell（`exec.CommandContext` / `subprocess.Popen(argv)` 参数数组）；`argv` 不得含 NUL；worker 二进制不存在时 Python 侧分发即 `native worker 不存在`；Go 侧启动失败返回 `无法启动 native worker`。
- **资源上限**：native worker stdout ≤ `max_output`（默认 1MiB，可配 ≤64MiB）、stderr ≤64KiB，超限取消进程并失败；硬超时（`Step.timeout`/`job_timeout_ms`）到点杀进程；并发由 Go 池/`max_workers` 限制。不保证杀掉 worker 自己派生的孙进程（worker 自己负责）。
- **分发再校验（保留）**：`job_to_wire` 每次 `normalize_job` 并重新调用 `argv` 构造器，防运行期改写 `Step.job`；非法值 → 步骤失败，不提交。
- **Python 步骤超时是软超时**：线程无法强杀，只用于避免卡死等待；副作用可能继续；硬超时用 job（内置检查 context / native worker 杀进程）。
- **受信边界（不修，文档化）**：workdir 的 `state.json`/journal/cache 无签名 → 有写权限者可伪造 approval/结果/缓存；`steps.jsonl` 预置硬链接会被追加写穿；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 有测试，Windows 无法删除）；`Step.version` 是主动失效；SHA-1 key 不是 MAC。
- **仍可用的健壮性**：内置 job 字段白名单、`normalize` 校验、步骤名换行/引号/NUL/伪 shutdown 不注入协议、畸形 Go 协议只产生合法 JSON 错误、非 JSON 结果/协议错误/Go 提前退出 fail-closed、native worker 非 JSON/非 0 退出/输出超限全部失败而不是崩调度器、坏 UTF-8 行跳过、孤立 Unicode 代理项初始化即拒绝。完整报告见 `docs/security.md`。

## 八、实测（2026-12-31，本机 16 核 Windows / Python 3.12 / Go 1.23.4 / g++ 16.2，`fsync=False`）

**Go 原生内置并发扩展**（`benchmarks/hybrid_bench.py --repeat 2`，中位数）：

| 场景 | 结果 |
|---|---|
| Go hash 10M×10 ×8，workers 1/2/4/8 | 0.813 / 0.448 / 0.260 / **0.184s**（4.4×；hash 全 = `e481fdedff14a325`） |
| Go primes 40M ×4，workers 1/2/4 | 0.312 / 0.194 / **0.131s**（2.38×；count 全 = 2433654） |
| 混合 DAG plan → 4 primes(20M) + 4 hash(10M×5) → join，workers=8 | **0.127s** |
| 幂等复跑 8 个 hash 作业 | **0.070s**，Go 提交 **0** 次 |
| 编排开销：200 Go sleep(0) vs 200 Python 空步骤 | 0.113s（0.57ms/个） vs 0.028s（0.14ms/个） |

**Native worker（C++ 参考 worker 注册为 `cpp_primes`/`cpp_hash`，经 Go 池）**：

| 场景 | Go 内置 | C++ worker | 说明 |
|---|---:|---:|---|
| hash 10M×10 ×8，workers=8 | 0.193s | 0.196s | 每作业起子进程，吞吐基本持平 |
| primes 40M ×4，workers=4 | 0.128s | 0.414s | 参考 worker 用 `vector<bool>` + 每作业进程，约 3.2× |
| `examples/native_worker_demo.py`（3 jobs，primes 2M/3M + hash 5M×4） | — | Go 池 0.106s / Python 保底 0.110s（复跑 0.079/0.072s，提交 0） | 输出一致、来源 `native:*` |

**Python 保底 vs Go（内置算子）**：primes 1M 0.084/0.110s；hash 1M×2 0.087/0.237s；primes 40M 0.125/1.378s；hash 10M×10 0.164/8.137s；4 × hash 10M×10（workers=4）0.163/32.913s（GIL）；200 × sleep(0)（workers=8）0.102/0.091s。

**本地极限**（`benchmarks/local_extreme.py`）：10 万独立步 **4.535s（22,050 步/秒）**、2 万步并行 1.357s、5 千链 0.250s、20×50 DAG 0.123s、100×1MB 0.789s、2 万 Go sleep(0) 2.530s（7,904 jobs/s，Go RSS 6.9→14.0MB）、1,000 Go hash(200k×2) **0.223s（4,475 jobs/s，Go RSS 6.4→10.9MB）**。

**压力**（`benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`）：2000×sleep(0) workers 4–64 均 0.32–0.34s；10000×sleep(0) 64 workers 1.267s（7,893 jobs/s，Go RSS 6.9→14.2MB）；200×hash(5M×5) 8/16/32 workers 0.759/0.577/0.585s（6.6–8.7 GB FNV/s，Go RSS ≤9.3MB）；500 fan-out→join 0.142s（改 1 个规格仅重提 1 个）；超时风暴 24×primes(80M)/40ms 首次 0.129s failed 只提交 8 个、恢复 1.338s done 24；16×hash(50M×10) 1.189s；混合 DAG 407 步 0.141s；复用 100 轮 10000 作业 Go RSS 7.5→12.5MB 后稳定、线程 1→3→1；kill Go 0.256s failed、新调度器恢复 3.31s/64 步；超额提交 1300 作业/4 workers/`max_workers=1500` 0.843s done。

**C++ 参考 worker**：本地 `hybrid_cpp_fuzz.py --bin hybrid\bin\cpu_worker.exe --iterations 60 --seed 20261231` → 96 例（18 rc0 / 78 rc2 / bad=0）；CI 跑 ASan/UBSan 200 例 + GLIBCXX 加固 200 例。

**持续浸泡**（`benchmarks/hybrid_soak.py`）：

| 浸泡 | 周期 / 步 / 提交 | 结果 |
|---|---|---|
| **8 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 1500，fsync-every 20） | 4,878 周期（normal 4,875 / waiting 696 / chaos 3）/ 98,232 步 / 78,060 个 Go 作业 | **0 失败**；kill Go 3/3 恢复；缓存命中 4,874；204.65 步/秒；周期 p50 78.3ms / p95 170.6ms / max 856.6ms / avg 95.8ms；Go RSS 6.3→12.3MB（峰 13.1）；Python 25.2→26.1MB；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 941 周期（normal 910 / waiting 157 / chaos 31）/ 18,729 步 / 15,180 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 909；155.85 步/秒；周期 p50 79.6ms / p95 232.6ms / max 868.6ms / avg 122.8ms；Go RSS 6.3→7.1MB（峰 10.7）；Python 24.3→25.0MB；线程 2–7 |

期望值对拍：`hash_small=4ce4713a407b2125`、`hash_big=58c16223072b1225`、`primes(1M)=78498`；恢复后补跑 12 步（约 0.85s）。结果 JSON：`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。

**Linux CI**：`ubuntu-latest`，`sh hybrid/build.sh`（Go + C++ 参考 worker）、Go vet、Go 单测（`-race`，6 Test + 2 Fuzz）、FuzzHash/FuzzPrimes 各 5s、随机 race 浸泡（3 轮×160 作业）、C++ ASan/UBSan + 参数 fuzz 200 例、GLIBCXX 加固构建 + fuzz 200 例、全量 98 测试（含 `test_py_fallback.py` 8 条、`test_native_jobs.py` 7 条）；失败行输出 annotations（见 `docs/security.md`）。

## 九、复现

```bash
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
python examples\hybrid_demo.py
python examples\native_worker_demo.py
python examples\native_worker_demo.py --no-go
python benchmarks\hybrid_bench.py --repeat 2
python benchmarks\hybrid_stress.py --out docs\hybrid_stress_results.json
python benchmarks\hybrid_security_probe.py --out docs\hybrid_security_results.json
python benchmarks\local_extreme.py --out docs\local_extreme_results.json
python benchmarks\hybrid_cpp_fuzz.py --bin hybrid\bin\cpu_worker.exe --iterations 200 --seed 20261231
python benchmarks\hybrid_soak.py --minutes 8 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 1500 --fsync-every 20 --out docs\hybrid_soak_results.json
python benchmarks\hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs\hybrid_soak_chaos_results.json
python -m pytest tests -q          # Linux 98 passed；Windows 97 passed + 1 skipped（POSIX 锁边界）；缺 go 时需 Go 的用例 skip，保底用例照跑
```

```bash
# Linux 上 race 检查
go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160 --seed 20261231
```

## 十、边界（明确不做）

- 不追求平台能力：无多用户/多租户/RBAC/UI/HTTP/跨机/高可用；Go 池单机、生命周期由调用方管理、同时只服务一个 Runner。
- **计算后端**：内置 `primes/hash/sleep` + 代码级注册的 native worker（C++/CUDA/GPU/任意可执行）；worker 的 `normalize`/`argv` 由注册方负责（受信代码）；不是运行期不受信插件；没有跨机器 GPU 调度/显存配额管理（由 worker 自己或上层负责）。
- **Python 保底**：没有 Go 二进制/工具链时自动/显式 `PyScheduler`，内置算子受 GIL 限制（性能见八）；native worker 在保底里是子进程、可并行；在进程内执行、无跨进程隔离（内置算子）；回退只影响执行引擎与内置 `source` 前缀（`python:*`），不影响 key/结果/恢复语义。
- 超时：Go 内置 job 硬超时（检查 context，无孤儿进程）；native worker 到点杀进程（不保证杀孙进程）；Python 步骤软超时（线程不能强杀）。
- 持久化：默认 `fsync=True` 掉电安全（较慢），`fsync=False` 快速档掉电可能丢尾部；单写者锁（`lock_timeout` 仅重试），POSIX 删除 `.lock` 可绕过；状态/缓存无签名；workdir 必须私有。
- 大结果内联 journal/内存（GB 级请存路径）；默认 `prior` 取全部前序（用 `needs` 限制）；10 万步 RSS 约 162MB（含 trace.rows）；超大步骤名（>8MB）会让 Go scanner 退出（fail-closed）。
- Python 侧仍纯标准库；Go 组件需 Go 1.21+ 构建（本机 1.23.4）；C++ 参考 worker 需 g++（无 g++ 自动跳过）；无 macOS 实测（Linux CI 覆盖）；8 分钟主 + 2 分钟 chaos 的 soak 不放进每次 push 的 CI（本地/夜间跑）；不装 Go 也能用（自动 Python 保底）；GPU 真机未在本机验证（无 nvcc/GPU）——CUDA/GPU worker 走同一 native 契约，需在 GPU 机器上构建后注册。

## 十一、文件清单

```
hybrid/go_scheduler/main.go       Go 并发池 + 内置 primes/hash/sleep + native worker 执行（argv/超时/输出上限）
hybrid/go_scheduler/main_test.go  6 个单测 + 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/go_scheduler/go.mod
hybrid/cpp/cpu_worker.cpp         C++ 参考 native worker（primes/hash；CUDA/GPU 同一契约）
hybrid/build.ps1 / build.sh       构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/，gitignore）
src/taskflow/jobs.py              内置 job 校验 + JobKind 注册表（normalize/argv/job_to_wire）
src/taskflow/hybrid.py            GoScheduler / open_scheduler / 协议翻译（约 303 行）
src/taskflow/py_scheduler.py      PyScheduler（约 361 行；内置算子 + native worker 子进程）
src/taskflow/runner.py            Step(job/timeout/retry_*/version) + 调度（约 1,164 行）
examples/hybrid_demo.py           Go 原生内置 job 演示
examples/native_worker_demo.py    C++ worker 注册成 job kind（Go 池 / Python 保底）
benchmarks/hybrid_bench.py        Go hash/primes 扩展、混合 DAG、幂等、编排开销
benchmarks/hybrid_stress.py       压力（吞吐/CPU/大 DAG/超时风暴/长作业/复用/kill Go/背压）
benchmarks/hybrid_race_check.py   Go -race 随机并发浸泡
benchmarks/hybrid_cpp_fuzz.py     C++ 参考 worker 参数 fuzz（可配 ASan/UBSan）
benchmarks/hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
benchmarks/hybrid_soak.py         持续浸泡（8 分钟主 + 2 分钟 chaos；结果 JSON 见 docs/）
benchmarks/local_extreme.py       本地极限（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
docs/hybrid_stress_results.json   Go 压力结果
docs/hybrid_security_results.json 信任边界探针结果
docs/hybrid_soak_results.json     8 分钟主浸泡结果
docs/hybrid_soak_chaos_results.json 2 分钟高频 chaos 结果
docs/local_extreme_results.json   本地极限结果
docs/security.md                  安全测试报告
docs/performance.md               性能与复现
tests/test_hybrid.py              13 条
tests/test_hybrid_security.py     9 条（Windows skip 1 条）
tests/test_local_extreme.py       6 条
tests/test_py_fallback.py         8 条（Python 保底：输出/自动回退/并发/校验/超时/对拍）
tests/test_native_jobs.py         7 条（JobKind 注册/native worker：双引擎/超时/输出上限/C++ worker/并行/幂等缓存）
```
