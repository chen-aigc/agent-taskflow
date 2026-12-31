# taskflow —— 通用 Agent 运行时（单机版）

> 把「多步任务 + 崩溃恢复 + 重试/退避 + 降级 + 人工确认 + 成本记账 + 轨迹」抽成 **零依赖的公共设施**。
> 约 3,650 行纯 Python（标准库）+ 可选 Go 并发核心 + **可注册的 native worker 计算层（C++ / CUDA / GPU / 任意行业可执行；一次性 + 常驻热池）**；Go 原生内置 `primes/hash/sleep` 为默认示例，**没有 Go 或 g++ 也能自动跑纯 Python 保底**；worker 版本自动进 key、进程树回收、env/GPU 注入；**运行级控制**（任务 deadline/取消、成本预算、事件回调）+ **运维 CLI**；一个目录就是数据库，不依赖 Temporal / LangGraph / Redis / 数据库。

> 📦 独立包名：`agent-taskflow`，导入名：`taskflow`。
> 源自 [manju-pipeline](https://github.com/chen-aigc/manju-pipeline) 的 `core/taskflow`（漫剧管线与狼人杀多 Agent 实验台共用）。

---

## 它解决什么

| 痛点 | 本包的做法 |
|---|---|
| 跑到一半崩了 → 前面几十次调用白花钱 | 每步落盘；`new Runner(...).run()` 从 `state.json` / journal 接着跑 |
| 某步偶发失败 → 整个任务失败 | 按 `retries` 重试（可选指数退避+抖动）；仍失败走 `fallback`；没有降级才 `failed` |
| 出问题查不到 → 只有最终结果 | `state.json` + `events.jsonl` + `trace.jsonl`：每步输入/输出/耗时/成本 |
| 人工要介入 → 只能靠人盯着 | 步骤返回 `WAITING` → 任务暂停落盘 → `approve()` 后继续 |
| 重复跑又扣一遍费 | 输入指纹做幂等 key，已完成步骤自动跳过；`Cache` 缓存贵的调用 |
| 行业重算（图像 / 视频 / 仿真 / 数值 / 加密 / GPU）只能写成 Python | **`register_job_kind(name, normalize, argv)`**：把 C++/CUDA/GPU worker 注册成 job kind，由 Go 池/Python 保底调度（超时、重试、缓存、审批、成本、轨迹全部复用） |

## 系统架构

![agent-taskflow 系统架构](docs/architecture.png)

> 5 层：调用方 → 对外 API → Runner 主循环 → 核心模块 → 落盘；底部是 5 态状态机与行为保证。
> 可编辑源：`docs/architecture.html`；job 执行/自定义 native worker 的分层/协议/安全/基准见 `docs/hybrid.md`。**本地优先、不追求平台能力**（不做多用户/多机/UI/RBAC）。

**执行层分工（行业无关）**：

| 层 | 职责 | 行业相关性 |
|---|---|---|
| Python Runner | DAG / key / 幂等 / journal / 缓存 / 审批 / 重试退避 / 超时 / 成本 / 轨迹 | 无关（通用核心） |
| Go 调度池（固定核心） | worker 池、背压、硬超时取消、事件协议；Python 保底是同接口的纯 Python 实现 | 无关 |
| 计算后端（可替换） | ① Go 原生内置 `primes/hash/sleep`（轻量默认） ② 自定义 native worker（C++ / CUDA / GPU / 任意可执行；一次性或常驻热池） ③ 纯 Python 保底（没有 Go 时） | **行业在这里扩展** |

## 特性

- **纯标准库**：`cache.py / state.py / trace.py / hybrid.py / py_scheduler.py / jobs.py / cli.py / runner.py`，约 3,650 行，无第三方依赖
- **状态机极小**：`pending → running → done / waiting / failed`，没有玄学
- **崩溃安全**：`state.json`（任务级小字段）原子写；每步结果追加进 `steps.jsonl` journal（一行 fsync，只追加不重写）；坏行/尾部半行跳过，坏 `state.json` 当作没有状态
- **幂等 / 实现版本**：同输入重跑已完成步骤直接跳过；输入变了自动重跑；`Step(version="v2")` 主动让幂等与缓存失效（不设则兼容旧 key）
- **重试 / 退避 / 降级**：`Step(..., retries=3, fallback=..., retry_delay=..., retry_backoff=..., retry_max_delay=..., retry_jitter=...)`；第 n 次失败等待 `min(max_delay, delay*backoff^(n-1))`，抖动 `1±j`；Python 步骤、Go 内置 job、native worker 都生效
- **每步超时**：`Step(..., timeout=秒)`；Go 内置 job 硬超时（`primes` 筛法检查 context、`hash` 每 65536 次迭代检查、`sleep` 可取消）；native worker 由 Go/Python 到点**杀整棵进程树**（含 worker 派生的孙进程）；Python 步骤为软超时（daemon 线程 `join`，线程无法强杀）
- **人工确认**：步骤返回 `WAITING`；`approve(note)` 后从该步继续；批准只对当步生效（不传染后续/多关卡各自确认）
- **按需依赖（`Step(needs=[...])`）**：只把指定前序步骤结果放进 `payload["prior"]`；`needs=[]` 无依赖、`needs=None` 兼容旧行为（全部前序）；key 只依赖声明的 needs + context（以及可选的 `Step.version`）
- **单写者锁**：同一 workdir 同时只允许一个 Runner（OS 文件锁，进程崩溃自动释放）；`lock_timeout=0` 并发立即 `RuntimeError`，`>0` 最多等待这么久
- **单机并行 DAG（`max_workers=N`）**：`Step(needs=[...])` 表达依赖，就绪步骤用 `ThreadPoolExecutor` 并行；支持 fan-out / fan-in join；key 与顺序模式一致（可互相续跑）；journal/state 仍由主线程单写者落盘
- **Go 并发池（可选构建）**：`GoScheduler(go_bin, workers=N)` 常驻进程；Python 步骤 + job 作业共享 `max_workers` 有界在途；`jobs` 队列满时阻塞提交（背压）
- **Python 保底**：`Runner` 不传 `scheduler` 时自动用 `PyScheduler`；`open_scheduler(go_bin=...)` 在 Go 缺失/启动失败时自动回退；`source="python:…"`（内置）或 `"native:…"`（自定义）
- **代码级 JobKind / native worker**：`register_job_kind(name, normalize, argv | worker, mode="oneshot"|"daemon", env, version, ...)` 把任意可执行（C++ / CUDA / GPU / Rust…）注册成 job；`normalize` 校验白名单字段；一次性 worker 用 `argv(spec)` 拼命令行、stdout 一行 JSON；常驻 worker（`mode="daemon"`，JSON Lines 协议）只启动一次、热池复用多个 job（模型/显存只初始化一次）；Go 池或 Python 保底都直接 exec（不经 shell）、硬超时杀整棵进程树、stdout/响应 ≤ `max_output`（默认 1MiB，可配到 64MiB）/stderr 64KiB；`env` 注入（含 `CUDA_VISIBLE_DEVICES`）；`version` 或 worker 二进制 sha256 指纹自动进 key
- **成本内建**：`StepResult(tokens=..., cost_si=...)`；任务级 `total_tokens() / total_cost_si()`；金额用整数（1 元 = 100 万微元），避免浮点误差；**预算**：`Runner(token_budget=..., cost_budget_si=...)` 累计超限即 failed 并停止提交新步骤
- **运行级控制**：`Runner(task_timeout=秒)` / `r.run(timeout=秒)` 任务级 deadline：到点停止提交新步骤并**取消在途 job**（Go/Python 内置算子协作检查、native 杀进程树、daemon 丢弃重起；错误 `任务超时（Ns）`）；`on_event(name, fields)` 实时事件回调（异常只记 trace，不影响任务）
- **运维 CLI**：`python -m taskflow inspect <workdir> [--json]`（只读查看状态/步骤/成本）、`approve <workdir> --note`（持单写者锁批准 WAITING）、`events <workdir> [--tail N] [--follow]`、`trim-events <workdir> --keep N`、`compact <workdir>`；安装后也可直接 `taskflow ...`（console script）
- **故障恢复强化**：`state.json` 损坏/被删除时**从 `steps.jsonl` 重放出已完成步骤**（按 key 跳过已完成、只补未完成步骤；tokens/cost 从步骤汇总）——不会因 state 丢失整任务重跑/重复扣费；journal 坏行/半行/非法 UTF-8 只跳过坏行；写失败（如 journal 只读）fail-fast 抛 `OSError`、不静默写坏，权限恢复后续跑只补未完成步骤；worker 崩溃风暴经 `retries`→`fallback` 不污染后续 kind；Go 被杀后新调度器同 workdir 可续跑（含 native daemon 作业）
- **缓存**：`Step(..., cache=True)` + `Runner(cache_dir=...)` 按 key 跨 workdir 命中（命中 `tokens=0, source="cache"`；默认关闭；fallback 不缓存）；`cache_max_entries=N` FIFO 淘汰 + 墓碑 + 自动/手动 `Cache.compact()`
- **轨迹**：`Trace` 写 JSONL；`RunStore.events()` 读事件流（`trim_events(keep_last=N)` 手动裁剪）
- **长链路线性写入**：增量指纹链 + 追加式 journal + 单次序列化 + 句柄复用 + DONE 自动 compact；1600 步 ×1KB 默认约 5s / `fsync=False` 快速档约 0.3s（旧版 39s）；800 步幂等复跑约 0.04s；旧任务（无 `key_scheme`）保持兼容

## 安装与构建

```bash
pip install -e .            # 仅 Python ≥ 3.9 标准库；开发/测试需 pytest
```

可选组件（只有用 `job` 步骤/想要 Go 性能时才需要构建）：

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # Go 调度器 + C++ 参考 worker（产物 hybrid/bin/，gitignore）
```

```bash
sh hybrid/build.sh                                          # Linux / macOS / MSYS
```

- 构建需要 **Go**（Go 1.21+，本机 1.23.4）；**C++ 参考 worker**（`hybrid/cpp/cpu_worker.cpp`）需要 `g++`，没有 `g++` 会自动跳过（Go 调度器照常构建）。
- **不构建也能跑**：job 步骤自动走纯 Python 保底；自定义 native worker 只需要你自己的 worker 可执行文件（C++/CUDA/…），Go 池缺失时由 Python 保底拉起。

## 快速开始

```python
from taskflow import Runner, Step, StepResult, WAITING

def plan(payload):
    return StepResult(data={"shots": 4})

def draft(payload):
    plan_data = (payload.get("prior") or {}).get("plan") or {}
    if not plan_data:
        raise RuntimeError("没有计划不能写")           # 会被重试
    return StepResult(data={"text": "草稿"}, tokens=1200, source="llm")

def review(payload):
    if not payload.get("approved"):
        return WAITING                           # 暂停等人工
    return StepResult(data={"ok": True}, source="manual")

steps = [
    Step("plan", plan),
    Step("draft", draft, retries=3, cache=True),
    Step("review", review),
]
r = Runner(steps, workdir="runs/task-1", cache_dir="runs/task-1/cache")
r.run()                # → waiting
r.approve("内容可以")   # 人工确认
r.run()                # → done
```

完整可跑示例：`python examples/demo.py`（重试 → 暂停 → 人工确认 → 新 Runner 从磁盘恢复 → 再跑零调用）。

## 内置 job（Go 原生 + Python 保底）

```python
from taskflow import GoScheduler, Runner, Step, StepResult

steps = [
    Step("plan", lambda p: StepResult(data={"n": 5000000}), needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 3000000}),
    Step("h1", None, needs=["plan"], job={"kind": "hash", "size": 5000000, "rounds": 4}),
    Step("merge", lambda p: StepResult(data={"n": len(p["prior"])}), needs=["p1", "p2", "h1"]),
]

with GoScheduler("hybrid/bin/go_scheduler.exe", workers=4) as sched:
    r = Runner(steps, workdir="runs/go-1", scheduler=sched, max_workers=4)
    print(r.run().status, r.result_of("merge"))
```

**内置操作**（白名单 + 整数范围校验，多余字段丢弃）：

| job 规格 | 含义 | 范围 / 结果 |
|---|---|---|
| `{"kind": "primes", "n": N}` | 埃氏筛（Go 原生 / Python 保底），`<= N` 的素数个数/总和 | `2 ≤ N ≤ 200,000,000`；`{"mode":"primes","n":N,"count":C,"sum":S}` |
| `{"kind": "hash", "size": S, "rounds": R}` | FNV-1a 64（字节模式 `(i*31+7)&0xff`） | `1 ≤ S ≤ 50,000,000`、`1 ≤ R ≤ 100,000`；`{"mode":"hash","size":S,"rounds":R,"hash":"…","bytes":S*R}` |
| `{"kind": "sleep", "ms": M}` | 等待（并发/调度测试） | `0 ≤ M ≤ 3,600,000`；`{"mode":"sleep","ms":M}` |

- 并发上限：Python 步骤 + job 作业合计 ≤ `max_workers`；Go 池大小 `GoScheduler(workers=...)`；`GoScheduler`/`PyScheduler` 生命周期由调用方管理、同一时刻只服务一个 Runner。
- key：job 步骤额外包含规范化后的 `job` 规格；改 N/size/rounds 会重跑；同规格幂等复跑零提交；`Step(version=...)` 也进 key。key 不含执行引擎/二进制路径，可在 Go 与 Python 保底之间互相续跑/共享缓存。
- 失败/超时：参数错误、超时（`primes/hash/sleep 超时（Nms）`）、坏输出 → 按 `retries`/退避重试 → `fallback` → `failed`；有界在途下失败后不再提交排队作业。
- 背压：Go `jobs` channel 满时阻塞提交，不丢作业/不报“队列满”；`max_workers` 可远大于 Go 池。
- Python 步骤 WAITING 前不提交依赖它的 job；`approve()` 后已完成跳过，只补跑剩余。

**Python 保底（没有 Go 也能跑 job 步骤）**：

- **自动保底**：`Runner(steps, workdir)` 不传 `scheduler` 时，遇到 job 步骤自动创建 `PyScheduler`（`workers = max_workers`，默认 1）；`source` 为 `python:primes|hash|sleep`（内置）或 `native:<kind>`（自定义）。
- **显式选择**：`PyScheduler(workers=4)` 直接走 Python；`open_scheduler(go_bin="hybrid/bin/go_scheduler.exe", workers=4)`：Go 二进制可用就用 Go，缺失/启动失败自动退回 Python（`sched.backend` 为 `"go"`/`"python"`，回退时 `sched.fallback_reason` 给出原因；`python_fallback=False` 则直接抛错）。
- **性能边界**：Python 内置算子受 GIL 限制，只适合保底与小作业；自定义 native worker 在 Python 保底里是独立子进程（可并行），重活在 worker 里。内置算子实测单作业 `hash 10M×10`：Go 0.164s vs Python 8.14s（约 49×）；4 个并行：Go 0.163s vs Python 32.9s（约 202×）；`primes 40M`：0.125s vs 1.38s（约 11×）；小作业差距 1–3 倍。
- **超时**：内置 `primes`/`hash` 在循环里协作检查 deadline，`sleep` 到点取消；native worker 到点杀进程。错误文案 `primes 超时（Nms）` / `native 超时（Nms）`，随后走重试/降级/failed。

## 行业扩展：注册自定义 job kind（C++ / CUDA / GPU worker；一次性 / 常驻热池）

计算后端可替换：任何行业都可以把自己的可执行文件注册成 job kind，编排/幂等/缓存/审批/重试/超时/成本/轨迹全部复用，Python 编排层不用改。两种 worker 模式：

- **oneshot（一次性）**：每个 job 启动一个进程，stdout 输出一行 JSON。
- **daemon（常驻热池）**：worker 只启动一次（模型/显存初始化只做一次），通过 stdin JSON Lines 顺序复用多个 job；Go 池与 Python 保底都维护热池（空闲复用、超时/崩溃即丢并重起）。适合 GPU/模型推理这类启动成本高的行业。

```python
import sys
from taskflow import register_job_kind, Step

# 1) 一次性 worker：argv(spec) 拼命令行；worker= 可选（用于自动二进制指纹，也可传 version="v3"）
register_job_kind(
    "cpp_hash",
    normalize=lambda job: {"size": int(job["size"]), "rounds": int(job["rounds"])},
    argv=lambda spec: [r"D:\cpp\hash_worker.exe", str(spec["size"]), str(spec["rounds"])],
    worker=r"D:\cpp\hash_worker.exe",
    max_output=4 << 20,
)

# 2) 常驻 worker（GPU/模型类）：worker 只起一次，JSON Lines 热池复用
register_job_kind(
    "gpu_sum_sq",
    normalize=lambda job: {"mode": "sum_sq", "n": int(job["n"])},
    worker=[sys.executable, "gpu_worker_cupy.py", "--device", "cuda"],  # CuPy 后端（无需 nvcc）；也可用 gpu_worker_torch.py（需 CUDA 版 torch）
    worker_args=("--daemon",),
    mode="daemon",
    env={"CUDA_VISIBLE_DEVICES": "0"},     # 注入 worker 进程环境（多卡分配/线程数等）
    startup_timeout_ms=20000,              # ready 握手超时（模型加载）
)

steps = [Step("mm", None, needs=[], timeout=120, retries=2,
              job={"kind": "gpu_sum_sq", "n": 1000000})]
```

**worker 契约**：

| 项 | 约定 |
|---|---|
| 启动 | 常驻：进程启动后打印 `{"op":"ready"}`（≤ `startup_timeout_ms`，默认 30s）；一次性：直接执行 `argv` |
| 请求/响应 | 常驻：每 job 一行 `{"op":"run","id":"<job id>","spec":{规范化字段}}` → 回 `{"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>}` 或 `{"ok":false,"error":"..."}`；一次性：stdout 一行 JSON 作为 `data`；`{"op":"shutdown"}` 优雅退出 |
| 输出/错误 | 退出码 0；错误写 stderr 并非 0 退出（常驻用 `ok:false`）；**不走 shell**（直接 exec 命令数组，argv 不得含 NUL） |
| 超时 | `Step.timeout` 或调度器 `job_timeout_ms`（默认 10 分钟）到点杀**整棵进程树**（Windows `taskkill /T /F`；POSIX 杀进程组）——worker 派生的孙进程也会被回收 |
| 有界输出 | 一次性 stdout / 常驻响应行 ≤ `max_output`（默认 1MiB，可配到 64MiB），stderr 保留尾部 ≤ 64KiB；超限即失败 |
| 确定性 | 结果必须确定（不含耗时/随机数/可变 PID），否则破坏幂等 key 与缓存 |
| 失败语义 | 非 JSON / 非 0 退出 / 超时 / 输出超限 / ready 握手失败 / 崩溃 → `retries` → `fallback` → `failed`；不会打崩调度器；坏 worker 被丢弃、后续 job 自动重起新 worker |
| 热池行为 | 同 (spawn, env, max_output) 的空闲 worker 复用（同 PID）；`ok:false` 业务错误后仍复用；4 并发各占一个 worker；超时/坏响应/崩溃/洪泛后丢弃重起（新 PID） |

**GPU / CUDA**：

- `env={"CUDA_VISIBLE_DEVICES": "0"}` 注入（可把不同 kind 绑到不同卡，或按行业约定在 worker 内选择设备）；GPU 显存/并发配额仍由 worker 自身或上层管理（本包只做进程级并发 `workers`、超时、输出上限）。
- 模板：`examples/gpu_worker_cupy.py`（CuPy，不需要 nvcc；`--device cuda`）与 `examples/gpu_worker_torch.py`（PyTorch；`--device cuda|cpu`），以及 `examples/gpu_worker_demo.py`（`--backend auto|torch|cupy`；幂等复跑零提交）。**本机 RTX 3060 实测（v0.14.0）**：CuPy 后端 `--backend cupy` → `状态=done`，Go 池 0.794s / Python 保底 0.742s；PyTorch CUDA 后端（`torch 2.9.1+cu126`）`--backend torch` → Go 池 2.259s / Python 保底 2.238s；二者 `g1=333332833333500000`、`g2=333333833333500000`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:gpu_sum_sq`，幂等复跑提交 0；6 个 CuPy job（workers=2）0.698s 全对；`pytest tests/test_gpu_worker.py` **5 passed**。环境：驱动 616.56（CUDA UMD 13.4）、CuPy 14.3.0（+ nvidia nvrtc/runtime/cublas wheels）、torch 2.9.1+cu126（CUDA 12.6）；主环境 torch 仍为 CPU 版。复现与边界见 [docs/gpu_verification.md](docs/gpu_verification.md)，全量验证见 [docs/verification.md](docs/verification.md)；`--device cpu --backend torch` 可做无 GPU 协议 smoke。
- CUDA C++ 参考 worker：`hybrid/cpp/cuda_worker.cu`（常驻 daemon 协议、int64 GPU kernel、`ready` 前预热）→ `nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid/bin/cuda_worker hybrid/cpp/cuda_worker.cu`；`examples/cuda_worker_demo.py --bin ...` 把它注册为 `cuda_sum_sq`。**真机验证（Docker Desktop Linux 容器，nvcc 12.4.131 + g++-13，RTX 3060 通过 `--gpus all` 透传）**：直接协议两个 sum 正确、坏 mode 后 worker 可复用；经 **PyScheduler 0.546s / Go 池 0.492s**，`g1=333332833333500000`、`g2=333333833333500000`、`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:cuda_sum_sq`，幂等复跑提交 0。Windows 原生 nvcc/MSVC 仍未安装，CUDA C++ 在 Docker Linux 中编译验证；详见 [docs/gpu_verification.md](docs/gpu_verification.md)。
- 参考 C++ worker：`hybrid/cpp/cpu_worker.cpp` 同时支持 `primes/hash/sleep` 一次性 CLI 与 `--daemon` 常驻协议；`examples/native_worker_demo.py` 演示注册成 `cpp_primes`/`cpp_hash` 由 Go 池或 Python 保底执行。

**worker 版本自动进 key**：注册时给了 `version="v3"` → key 带 `native_identity="version:v3"`；未给 version 但给了 `worker`（可执行文件/命令前缀中的文件）→ 自动计算 `sha256:<16位>` 二进制指纹进 key。换 worker 二进制/模型权重但 job 字段不变 → key 变化 → 重新执行/缓存失效；身份未变的复跑仍幂等跳过。`Step.version` 仍可叠加使用（两者都进 key）。

**性能（常驻热池 vs 一次性，200 × primes(1000)，经 Go 池）**：w=1 时一次性 2.969s → 常驻 **0.160s（18.6×）**；w=4 时 1.047s → **0.127s（8.3×）**——进程启动开销主导的小 job 提升最大；GPU 行业「加载一次模型、复用很多次」的价值同理。

**安全边界**：`register_job_kind` 是**代码级、受信**配置（与业务代码同级），不是运行期不受信插件；`normalize` 必须校验/限制字段，不要让不可信输入直接进入 `argv`（或常驻的 `request`）；低层 `GoScheduler.submit()`/Go stdin 可传任意 `argv`/`spawn`，只对可信调用方开放。`env` 只注入你给的键值；进程树回收是尽力而为（不保证覆盖 worker 用 detached/新会话方式故意脱离的进程）；不强制 CPU/内存/磁盘配额（用容器/cgroup 或 worker 自限）。

## 行为保证（都有测试钉死，121 条函数；主环境 115 passed + 6 skipped（POSIX 锁 + 5 条 GPU 用例各自 skip）；GPU venv 全量 120 passed + 1 skipped，含 5 条 GPU 真机测试）

| 场景 | 行为 |
|---|---|
| 同输入重跑 | 已完成步骤跳过（幂等），不重复扣费；`Step(version)` 变化则重跑 |
| 输入变了 | 自动重跑（不复用过期结果） |
| 步骤抛异常 / 超时 | 按 `retries` 重试（可选退避/抖动）→ `fallback` → `failed`；trace 的 retry 记录 `delay` |
| 每步超时 | Go 内置 job：`primes`/`hash`/`sleep` 检查 context；native worker 到点杀进程；Python 步骤软超时（不能强杀线程）；均进入重试/降级/failed |
| 返回 `WAITING` | 状态落盘并退出；`approve()` 后从该步继续；多关卡各自确认、不传染 |
| 进程被杀 | 下次 `new Runner(...).run()` 从 state/journal 恢复（在途步骤最多重跑一次） |
| 状态损坏 / 类型不对 / 坏编码 | 坏 `state.json` 当无状态；类型错误字段拒绝；journal/events/cache 中非法 UTF-8 行只跳过该行；孤立 Unicode 代理项初始化即 `ValueError` |
| 重名步骤 / 非法 needs / 非法参数 | 初始化直接 `ValueError`（needs 只能引用前面的步骤；timeout/retry/version 校验） |
| 缓存 | 同输入跨 workdir 命中（`tokens=0, source="cache"`）；fallback 不缓存；`cache_max_entries` FIFO 淘汰/墓碑/compact |
| `Step(needs=[...])` | 只把指定前序结果放进 prior；`needs=[]` 不取、`needs=None` 全部；key 只依赖 needs+context(+version) |
| 并行 DAG（`max_workers>1`） | 有界在途（≤ max_workers，其余留在就绪队列）；失败/WAITING 后停止提交未开始步骤；join 等齐依赖；键与顺序模式一致可互相续跑 |
| job 步骤 | 传 `scheduler=GoScheduler(...)` 用 Go 池（内置 `source="hybrid:primes|hash|sleep"`，自定义 `"native:<kind>"`）；不传 scheduler 自动 `PyScheduler` 保底（内置 `python:*`，自定义仍是 `native:<kind>`）；`data` 为输出 JSON |
| Python 保底 | 内置算子输出/key 与 Go 一致（有对拍测试）；`open_scheduler` 在 Go 缺失/启动失败时回退并记录 `fallback_reason`；未传 scheduler 时默认 `max_workers=1` |
| 自定义 JobKind | `register_job_kind` 校验（mode/worker/worker_args/env/version/startup_timeout_ms）；多余字段被 `normalize` 拒绝/丢弃；`job_to_wire` 分发时重新校验；未知 kind 报错并提示注册；`unregister` 后失效；缺 worker 二进制时报 `native worker 不存在` |
| native worker（Go/Python 双引擎） | 同一 `argv` 契约；输出一致；硬超时（`native 超时（Nms）`）并**杀进程树**；非 0 退出（退出码+stderr 尾部）；非 JSON 输出失败；stdout 超限失败（1MiB 默认/可配）；不因 worker 失败打崩调度器 |
| native worker 常驻热池（daemon） | worker 只启动一次（ready 握手，默认 30s 超时），顺序复用多个 job（同 PID）；4 并发各占一个 worker；`ok=false` 响应后复用；超时/坏 JSON/崩溃/输出超限 → 丢弃并重起（新 PID）；启动超时/ready 非法 → 失败 |
| worker 身份进 key | 显式 `version` 或 `worker` 二进制 sha256 前 16 位自动进 key（`native_identity`）；换 worker 二进制/version → key 变 → 重新执行；身份未变 → 幂等跳过；daemon 与 oneshot 都生效 |
| 进程树回收 | 超时杀 worker 派生的孙进程（Windows `taskkill /T /F`、POSIX 杀进程组）；测试用「子进程持续写心跳文件」验证超时后心跳停止 |
| env 注入 | `env={"CUDA_VISIBLE_DEVICES": "0", ...}` 注入一次性/常驻 worker；测试验证 worker 读到注入值且其他环境保留 |
| 任务级超时 | `task_timeout` / `run(timeout=)`：到点停止提交新步骤；job 通过协议 `cancel` 取消（内置/oneshot/daemon 均快速返回 `已取消`，daemon 被丢弃重起）；并行/混血在跑 Python 线程软放弃；顺序模式在步骤间检查；状态 failed、error=`任务超时（Ns）`；取消后同一调度器仍可复用 |
| 成本预算 | `token_budget` / `cost_budget_si`：步骤落盘后累计超限 → failed（`成本超预算：tokens X > Y` / `cost_si X > Y`），不再提交新步骤；未超预算正常 done；负数/bool/非整数初始化即 ValueError |
| 事件回调 | `on_event(name, fields)` 收到 run_start/step_ok/wait/done 等；回调抛异常被吞掉并写 trace（event_callback_error），不影响任务 |
| 运维 CLI | `inspect`（只读，JSON/文本）、`approve --note`（持锁写批准；不在 waiting 返回 1）、`events --tail/--follow`、`trim-events --keep`、`compact`；错误目录返回码 2；`python -m taskflow --help` |
| state.json 损坏/删除 | `RunStore.load()` 从 `steps.jsonl` 重放已完成步骤（key_scheme=2、status=pending；tokens/cost_si 从步骤汇总；task_id 由 Runner 补回）；Runner 重扫按 key 跳过已完成、只补未完成；无 journal 时仍当无状态；`state.json` 类型错误不崩溃 |
| journal 坏行 | 尾部半行、非法 UTF-8、坏 JSON、结构不对的行只跳过该行；已完成步骤不重跑；DONE 自动 compact 清掉坏行 |
| 写失败 | journal 只读时 Runner 立即抛 `OSError`（fail-fast，不静默写坏、不卡死）；恢复权限后重跑只补未完成步骤、不重跑已完成 |
| worker 崩溃风暴 | 每次 attempt 重起 worker 都崩（启动失败）→ `retries` 重试 → `fallback`；`attempts=3`、`source=fallback`、trace 记 2 次 retry；同进程后续其它 kind 正常 |
| Go 被杀（native daemon 作业） | 在途 daemon 作业随 Go 退出而失败（`Go 调度器意外退出`），任务 `failed`；新 GoScheduler + 同 workdir 重跑 → 重新执行并 `done`（`source=native:slow_d`） |
| native worker 并行/幂等/缓存 | Go 池与 Python 保底都能并行启动多个 worker；同一 workdir 复跑零执行；`cache=True` 跨引擎跨 workdir 命中 |
| Go 失败/退避/降级 | 参数错误/超时/坏输出/worker 失败 → `retries`（指数退避 + 封顶 + 抖动；退避期间仍占在途名额，失败/WAITING 后不再提交）→ `fallback` → `failed` |
| Go 背压 | Go `jobs` 队列满时阻塞提交；Go 池 1 worker、`max_workers=1500`、1200/1300 个作业全部完成 |
| Go 安全（输入） | 内置 job 字段白名单（多余 `bin/args/cmd/shell` 丢弃）；自定义 kind 必须由 `normalize` 校验；`argv` 分发时重新构造；步骤名含换行/引号/NUL/伪协议不生效 |
| Go 安全（输出/故障） | 非 JSON 结果/协议错误/Go 提前退出 → `failed`；未知 id 结果被忽略；畸形 Go stdin（坏 JSON/非法 UTF-8/未知 op/缺 id/非法参数）只产生合法 JSON 错误，不崩溃；native worker 输出有上限、超时即杀 |
| 坏日志/坏编码 | journal/events/cache 非法 UTF-8 行跳过；好行可用 |
| POSIX 锁边界（Linux CI） | 删除 `.lock` 后第二个 Runner 可并发进入（flock 跟随 inode）；Windows 打开中的 `.lock` 无法删除；锁不是跨用户安全边界，靠 workdir ACL |
| workdir 并发 / 锁等待 | OS 独占锁；第二个 Runner 默认立即 `RuntimeError`；`lock_timeout>0` 每 50ms 重试，等锁成功后重新读盘不重跑已完成步骤 |
| events 裁剪 / journal 压缩 | `trim_events(keep_last=N)` 手动裁剪；DONE 自动 compact（无重复行跳过重写） |
| 旧任务格式（无 `key_scheme`） | 按 scheme=1 处理（旧 key + 内联 state），升级不强制重跑 |

```bash
python -m pytest tests -q      # 无 GPU 的 CI：Linux 116 passed + 5 skipped；Windows 115 passed + 6 skipped（POSIX 锁 + 5 条 GPU 用例）；GPU venv 全量 120 passed + 1 skipped（含 5 条 GPU 真机测试）；缺 go/g++ 时需 Go/C++ 的用例 skip
```

## 性能

**Python 运行时（历史实测，v0.2.x 优化后；1600 步等）**：同一份 `benchmarks/bench.py`，基线 `6b26899` → 默认（`fsync=True`）/ 快速档（`fsync=False`）：

| 负载 | 优化前 | 默认 | 快速档 |
|---|---:|---:|---:|
| 200 步 × 1KB | 1.28s | 0.60s | **0.027s** |
| 800 步 × 1KB | 11.26s | 2.40s | **0.10s** |
| 1600 步 × 1KB | 39.00s | 4.96s | **0.29s** |
| 200 步 × 100KB | 18.55s | 0.76s | **0.14s** |
| 800 步幂等复跑 | 17.17s | 0.038s | **0.029s** |
| 单步 50MB 结果（run / 复跑） | 0.60s / 0.76s | 0.44s / 0.31s | 0.42s / **0.29s** |
| 200 个串行 WAITING gate | 5.70s | 4.07s | **1.33s** |

**Go 原生内置基准（2026-12-31，本机 16 核，`benchmarks/hybrid_bench.py --repeat 2`）**：

| 场景 | 结果 |
|---|---|
| Go hash 10M×10 ×8，workers 1/2/4/8 | 0.813 / 0.448 / 0.260 / **0.184s**（8 workers vs 1 = 4.4×；hash 全部 `e481fdedff14a325`） |
| Go primes 40M ×4，workers 1/2/4 | 0.312 / 0.194 / **0.131s**（4 workers vs 1 = 2.38×；count 全部 2433654） |
| 混合 DAG：plan → 4 primes(20M) + 4 hash(10M×5) → join，workers=8 | **0.127s**；join jobs=8、primes=4、hash_bytes=200,000,000 |
| 幂等复跑 8 个 hash 作业 | **0.070s**；Go 提交 **0** 次 |
| 编排开销：200 个 Go sleep(0) vs 200 个 Python 空步骤 | 0.113s（**0.57ms/个**） vs 0.028s（0.14ms/个） |

**Python 保底执行器 vs Go（2026-12-31，本机 16 核，`fsync=False`；`PyScheduler` 同接口）**：

| 场景 | Go | Python 保底 | 差距 |
|---|---:|---:|---:|
| 单作业 primes 1M | 0.084s | 0.110s | 1.3× |
| 单作业 hash 1M×2 | 0.087s | 0.237s | 2.7× |
| 单作业 primes 40M | 0.125s | 1.378s | 11× |
| 单作业 hash 10M×10 | 0.164s | 8.137s | 49.5× |
| 4 × hash 10M×10，workers=4 | 0.163s | 32.913s | 202×（GIL 串行化） |
| 8 作业混合（4 primes 1M + 4 hash 1M×2），workers=8 | 0.071s | 0.843s | 11.9× |
| 200 × sleep(0)，workers=8 | 0.102s | 0.091s | 固定开销相近 |

**Native worker（C++ 参考 worker，经 Go 池，`fsync=False`）**：

| 场景 | Go 内置 | C++ native worker | 说明 |
|---|---:|---:|---|
| hash 10M×10 ×8，workers=8 | 0.193s | 0.196s | 每作业起进程，吞吐基本持平 |
| primes 40M ×4，workers=4 | 0.128s | 0.414s | C++ 示例为 `vector<bool>` + 每作业进程，约 3.2× |
| C++ 参数 fuzz（`hybrid_cpp_fuzz.py`，修复后） | — | 96 例边界+随机：bad=0（本地）；CI：ASan/UBSan 200 例 + GLIBCXX 加固 200 例 | 见 `docs/security.md` |

**常驻热池 vs 一次性（C++ worker，200 × primes(1000)，经 Go 池，`fsync=False`）**：

| 场景 | 一次性（每 job 起进程） | 常驻 daemon（热池复用） | 提升 |
|---|---:|---:|---:|
| workers=1 | 2.969s | **0.160s** | **18.6×** |
| workers=4 | 1.047s | **0.127s** | **8.3×** |

> 小 job 的进程启动开销被热池消掉；GPU/模型类 worker 的「加载一次、复用多次」收益更大。

> 保底定位：小作业/等待型作业够用，CPU 重活明显更慢（Go 内置受 GIL 限制；native worker 在 Python 保底里是子进程，可并行）。结果、key、协议事件与 Go 完全一致（8 条 `tests/test_py_fallback.py` + 7 条 `tests/test_native_jobs.py` + 8 条 `tests/test_daemon_native.py` 覆盖，含逐项对拍、热池与进程树回收）。

**本地极限基准（`benchmarks/local_extreme.py`，`fsync=False`，7 场景 0 失败）**：

| 场景 | 结果 |
|---|---|
| 100,000 独立步骤（max_workers=1） | **4.535s（22,050 步/秒）**；journal 100,000 行；Python RSS 75.3→162.2MB |
| 20,000 独立步骤（max_workers=32） | 1.357s（14,743 步/秒） |
| 5,000 步依赖链 `needs=[prev]` | 0.250s（19,976 步/秒） |
| 20 层×50 全连接 DAG + join（1001 步，workers=32） | 0.123s；join prior 50 项 |
| 100 步×1MB 结果（约 100MB journal） | 0.789s |
| 20,000 个 Go sleep(0) 作业（workers=64） | 2.530s（7,904 jobs/s）；Go RSS 6.9→14.0MB |
| 1,000 个 Go hash(200k×2) 作业（workers=32） | **0.223s（4,475 jobs/s）**；hash 全对 `4ce4713a407b2125`；Go RSS 6.4→10.9MB |

**Go 压力测试（`benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`）**：
- 2000 × sleep(0) workers 4/8/16/32/64：0.338/0.319/0.325/0.336/0.318s（约 5.9k–6.3k jobs/s）；10000 × sleep(0) workers=64：**1.267s（7,893 jobs/s）**，Go RSS 6.9→14.2MB。
- 200 × Go hash(5M×5) workers 8/16/32：0.759/0.577/0.585s（约 6.6/8.7/8.5 GB FNV/s）；Go RSS ≤9.3MB。
- 500 fan-out → join：0.142s 提交 500；改 1 个规格后 0.085s 仅重提 1 个；join 重算 2 次。
- 超时风暴 24 × primes(80M) / 40ms / workers=8：首次 0.129s failed，只提交 8 个；恢复 1.338s done（24 步、24 提交）。
- 长作业 16 × Go hash(50M×10) / workers=8：1.189s，hash 全部 `71ec72cd48b2b325`。
- 混合 DAG 6 Python + 300 Go sleep + 100 Go hash → join：0.141s，407 步，join 100 个 hash 全对。
- 同一 GoScheduler 复用 100 轮 ×100 sleep(0)：提交 10000，每轮中位 91.35ms；Go RSS 约 7.5→12.5MB（约 1 万作业后稳定），线程 1→3（2 个 Go 读线程）→关闭后 1，q=0/pump=0。
- kill Go（16 workers，64 × hash(50M×10)）：0.256s 返回 `failed`；新调度器恢复 3.31s done、64 步。
- 超额提交：Go 4 workers × `max_workers=1500` × 1300 sleep(2ms)：0.843s done，提交/journal 1300。

**持续浸泡（`benchmarks/hybrid_soak.py`，每次 soak 独立运行）**：

| 浸泡 | 周期 / 步 / 提交 | 结果 |
|---|---|---|
| **8 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 1500，fsync-every 20） | 4,878 周期（normal 4,875 / waiting 696 / chaos 3）/ 98,232 步 / 78,060 个 Go 作业 | **0 失败**；kill Go 3/3 恢复（每次约 0.85s、恢复补跑 12 步）；缓存命中 4,874；204.65 步/秒；周期 p50 78.3ms / p95 170.6ms / max 856.6ms / avg 95.8ms；Go RSS 6.3→12.3MB（峰 13.1）；Python 25.2→26.1MB；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 941 周期（normal 910 / waiting 157 / chaos 31）/ 18,729 步 / 15,180 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**（每次约 0.85s、恢复补跑 12 步）；缓存命中 909；155.85 步/秒；周期 p50 79.6ms / p95 232.6ms / max 868.6ms / avg 122.8ms；Go RSS 6.3→7.1MB（峰 10.7）；Python 24.3→25.0MB；线程 2–7 |

> 期望值对拍：`hash_small=4ce4713a407b2125`、`hash_big=58c16223072b1225`、`primes(1M)=78498`；每次恢复后 `recovered_chaos` 都等于 `chaos_cycles`。
>
> **长稳补充（v0.12.0，2026-12-31）**：12 分钟主浸泡 **7,393 周期 / 148,892 步 / 118,300 作业 / 0 失败**（1,056 个 WAITING+approve、7,389 次缓存命中、3/3 次 kill Go 恢复；206.78 步/秒；周期 p50 78.0ms / p95 170.6ms / max 858.9ms；Go RSS 6.4→12.1MB 峰 13.2；Py 25.9→26.1MB；线程 4–7）；2 分钟 chaos 专项 **933 周期 / 18,567 步 / 15,052 作业 / 0 失败、31/31 次 kill Go 恢复**（154.68 步/秒；Go RSS 6.3→10.8MB）。结果在 `docs/hybrid_soak_long_results.json`、`docs/hybrid_soak_long_chaos_results.json`。

> 说明：以上 Go/soak/极限数字是 `fsync=False`、单机 Windows（16 核、Python 3.12）的快速档结果；`fsync=True` 默认档仍以每步落盘为主。Python 步骤 `timeout` 是软超时；Go 内置 job / native worker 才是硬超时。完整分析/边界见 `docs/performance.md`、`docs/security.md`。CI 矩阵（Linux / Windows / macOS）：**Linux**（116 passed + 5 skipped（5 条 GPU 用例无卡各自 skip）；Go `-race` 7 Test + 2 Fuzz + FuzzHash/FuzzPrimes 各 5s + 随机 race 浸泡 480 作业 + C++ ASan/UBSan 与 GLIBCXX 加固构建各 200 例参数 fuzz + CLI smoke）、**Windows**（115 passed + 6 skipped；Go 单测 + pytest + CLI smoke）、**macOS**（116 passed + 5 skipped；同 Windows）均通过（v0.15.0 run `CI_RUN_ID_V0150`；v0.14.0 run `52941540924`；v0.13.0 run `52934114429`；v0.11.0 起三平台矩阵）；本机全量结果见 `docs/verification.md`。

## 状态机

```
pending ──run()──> running ──全部步骤完成──> done
                     │  ├─步骤失败且无降级──> failed ──run()──> 重试该步
                     │  └─步骤返回 WAITING──> waiting ──approve()──> running
                     └─done 之后再 run()：从 0 重扫，已完成的靠指纹跳过
```

## 核心概念

| 概念 | 作用 | 一句话 |
|---|---|---|
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → 结果 + 成本；支持 `timeout`、`retry_delay/backoff/max_delay/jitter`、`version`；或 `fn=None, job={...}` 交给执行层（内置 `primes/hash/sleep` 或已注册自定义 kind） |
| `Runner` | 顺序/并行/job 执行 DAG + 容错 + 持久化 | 负责重试/退避/降级/跳过/暂停/并行/job 调度；无 scheduler 时自动 Python 保底 |
| `RunStore` | `state.json`（原子写）+ `steps.jsonl` journal + `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |
| `GoScheduler` | Go 并发 worker 池 | 内置 `primes/hash/sleep`（Go 原生）+ 自定义 native worker（argv + JSON，硬超时/输出上限） |
| `PyScheduler` | 纯 Python 保底执行器 | 没有 Go 时同接口执行内置算子与 native worker；内置算子受 GIL 限制 |
| `JobKind` / `register_job_kind` | 代码级自定义 job kind | 行业原生 worker（C++ / CUDA / GPU / 任意可执行）接入点：`normalize` 校验 + oneshot `argv` 或 daemon `worker/worker_args`；`env`/`version`/`startup_timeout_ms` |
| `python -m taskflow` / `taskflow` CLI | 运维命令 | inspect（只读）/ approve / events / trim-events / compact：只读写 workdir 文件，不执行步骤；继续执行用你的脚本再 `run()` |

`Runner(steps, workdir, task_id="task", cache_dir=None, trace_path=None, context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0, max_workers=None, scheduler=None, on_event=None, cost_budget_si=None, token_budget=None, task_timeout=None)`；`r.run(timeout=None)`；`r.approve(note="")`；`r.result_of(name)`；`r.cost_summary()`。
`Step(name, fn=None, retries=1, fallback=None, description="", cache=False, needs=None, job=None, timeout=None, retry_delay=0.0, retry_backoff=2.0, retry_max_delay=30.0, retry_jitter=0.0, version=None)`；`GoScheduler(go_bin, workers=None, job_timeout_ms=600000)`；`PyScheduler(workers=None, job_timeout_ms=600000)`；`open_scheduler(go_bin=None, workers=None, python_fallback=True)`；`register_job_kind(name, normalize, argv=None, max_output=1MiB, *, worker=None, worker_args=(), mode=None, env=None, version=None, startup_timeout_ms=30000)` / `unregister_job_kind(name)` / `list_job_kinds()`。

## 为什么不直接用 Temporal / LangGraph

| 维度 | Temporal | LangGraph | 本包 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化 + Go 并发 + 可注册 native worker（C++/CUDA/GPU）** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录；Go/C++ 可选组件需一次构建） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state + journal） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 3,650 行 + 可选 Go/C++） |

**判断标准**：单机、一个人维护、成本敏感 → 本包够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已隔离在 `Runner` 后面。

## 边界（明确不做）

- 本地单机、不追求平台：**不做**多用户/多租户/RBAC/SSO/UI/HTTP 服务/跨机调度/高可用；Go 池在单机内，不做分布式队列。
- 执行层是 **Python 编排 + 可替换计算后端**：内置 `primes/hash/sleep`（Go 原生/Python 保底）+ 代码级注册的自定义 native worker（C++ / CUDA / GPU / 任意可执行）；Go 池由调用方创建/关闭，同一时刻只服务一个 Runner；`max_workers>1` 的 job 任务只支持 scheme=2 新任务。
- **native worker 是受信扩展**：`register_job_kind` 的 `normalize`/`argv`/`worker` 属于业务代码同级信任；**不要**把不可信输入未经校验直接拼进 `argv`/常驻 `request`；低层 `GoScheduler.submit()`/Go stdin 可传任意 `argv`/`spawn`，只对可信调用方开放、不要暴露给不可信输入。超时杀进程树是尽力而为（不保证覆盖 worker 故意用新会话/detached 脱离的进程）；**不强制** CPU/内存/磁盘配额（用容器/cgroup 或 worker 自限）；stdout/响应/stderr 有上限、不走 shell；CuPy、PyTorch CUDA 与 CUDA C++ 三个 GPU worker 后端均已在本机验证（RTX 3060；见 `docs/gpu_verification.md`）；Windows 原生 nvcc/MSVC 未安装。
- **Python 保底不是性能路径**：内置算子受 GIL 限制（实测 hash 10M×10 单作业 Go 0.164s vs Python 8.14s，4 并行 Go 0.163s vs Python 32.9s）；未传 scheduler 时默认 `max_workers=1`；native worker 在 Python 保底里是独立子进程可并行。
- **每步超时**：Go 内置 job 是硬超时（`primes`/`hash`/`sleep` 检查 context）；native worker 到点杀进程；Python 步骤是软超时（daemon 线程无法强杀，后台线程可能跑完并继续产生副作用）。
- **任务级超时/取消（最佳努力）**：`task_timeout`/`run(timeout=)` 到点停止调度新步骤并取消在途 job（Go 内置/oneshot/daemon：协作检查/杀进程树；Python 保底：协作检查/杀进程树；daemon 被取消即丢弃重起）；并行/混血中在跑的 Python 线程无法强杀，只是不再等待（软放弃，后台可能继续跑完）；顺序模式的 Python 步骤只在步骤之间检查（正在跑的步骤不被打断）；预算（tokens/cost_si）在步骤落盘后检查，超限即 failed 并停止提交新步骤（在途 job 不追溯取消）。
- **缓存/幂等 key** 默认只含输入指纹（步骤名 + context + needs + 可选的 job/version），不含代码版本/执行引擎/二进制路径；改实现而输入不变时请用 `Step(version="v2")` 主动失效（顺序/并行/job 执行 key 一致）。
- **持久化**：单写者锁是 fail-fast（`lock_timeout` 仅重试等待，不排队）；POSIX 上删除 `.lock` 重建可绕过（Linux CI 实测），锁不是跨用户安全边界，靠 workdir ACL。`state.json`/journal/cache 没有签名/加密：有 workdir 写权限者可伪造 approval/结果/缓存，也可预置硬链接写穿 journal；不要把 workdir 放在共享/不可信目录。
- **`fsync=False`**：进程被杀仍可恢复，掉电/OS 崩溃可能丢尾部或需重跑；要掉电安全保持默认 `fsync=True`。`events.jsonl` 不自动裁剪（手动 `trim_events`）；`cache` 默认无上限（设 `cache_max_entries` 才淘汰）。
- **大结果**：步骤数据内联 journal（100×1MB 约 0.8s，内存/磁盘均随之增长；GB 级数据请只存路径/URL）；Python 优先拿全部前序结果（大 prior 用 `needs` 限制）；10 万步实测进程 RSS 约 162MB（含 trace.rows 保留的轨迹）。
- **Go 进程被杀**：在途 job 失败（`failed`），重启 Go 后同 workdir 重跑可恢复；native worker 独立子进程，Go 被杀时不保证一并清理（worker 自己有超时上限）。超大的步骤名（>8MB）会让 Go scanner 退出（fail-closed，0.1s 内 failed；步骤名由代码定义，不应来自不可信输入）。
- **安全边界**：SHA-1 key 只用于幂等/缓存，不是安全 MAC；`GoScheduler.submit()`/Go stdin 是受信低层提交原语；native worker 的 `argv` 白名单/转义由注册方 `normalize` 负责。

## 已被谁用过

- **漫剧生产管线**（manju）：九段产线——步骤注册、状态持久化、幂等跳过、重试/降级/人工确认；同种子重放模型调用 28 → 0、结果逐字节一致。
- **狼人杀多 Agent 实验台**：`game/runtime.py` 是兼容层；`--cache-dir` 同一局重放零调用、结果一致。

## 目录

```
taskflow/
├─ src/taskflow/            # 约 3,650 行（纯标准库，10 个文件）
│  ├─ __init__.py           导出 Cache / GoScheduler / PyScheduler / open_scheduler / JobKind 注册 / Runner / RunStore / Step / StepResult / TaskState / Trace / WAITING
│  ├─ runner.py  1,312 行   Step / StepResult / Runner / WAITING / 顺序·并行·job 调度 / deadline·预算·on_event
│  ├─ state.py    453 行    TaskState / RunStore / 原子写 / journal / events / journal 兜底恢复
│  ├─ cache.py    163 行    指纹 / Cache（上限/淘汰/compact）
│  ├─ trace.py     59 行    Trace（JSONL）
│  ├─ jobs.py     300 行    内置 job 校验 + JobKind 注册表（oneshot/daemon、env、version 指纹、key 身份）
│  ├─ hybrid.py   312 行    GoScheduler（submit/cancel/get_event）/ open_scheduler / 协议翻译
│  ├─ py_scheduler.py 720 行 PyScheduler（纯 Python 保底：内置算子 + native oneshot/daemon 热池 + 进程树回收 + 取消 + 协作超时）
│  ├─ cli.py      274 行    inspect / approve / events / trim-events / compact 运维 CLI
│  └─ __main__.py   8 行    `python -m taskflow` 入口（pyproject console script: `taskflow`）
├─ hybrid/
│  ├─ cpp/cpu_worker.cpp        C++ 参考 native worker（一次性 CLI + --daemon 常驻协议；g++ 构建）
│  ├─ cpp/cuda_worker.cu        CUDA C++ 参考 worker（daemon；nvcc 12.4 编译；int64 GPU kernel sum_sq；ready 前预热）
│  ├─ go_scheduler/main.go      Go 并发池 + 内置 primes/hash/sleep + native worker 执行（argv + 输出上限 + 硬超时）
│  ├─ go_scheduler/{main.go, daemon.go, proc_windows.go, proc_unix.go} Go 并发池 + 内置算子 + native oneshot/daemon 热池（argv/超时/进程树/输出上限）
│  ├─ go_scheduler/main_test.go Go 单测（7 个）+ Fuzz（2 个：FuzzHash/FuzzPrimes）
│  ├─ build.ps1 / build.sh      构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/，gitignore）
├─ tests/                   # 121 条函数（含 5 条 GPU 真机测试；无 CuPy / CUDA torch 时各用例自动 skip）
│  ├─ test_runtime.py       55 条（核心/并行/锁/needs/缓存/…）
│  ├─ test_hybrid.py        13 条（Go 并发/缓存/审批/退避/超时/幂等）
│  ├─ test_hybrid_security.py 9 条（注入/协议/坏编码/代理项/POSIX 锁；Windows skip 1 条）
│  ├─ test_local_extreme.py 6 条（超时/退避/version）
│  ├─ test_py_fallback.py   8 条（Python 保底：输出/自动回退/并发/校验/超时/对拍）
│  ├─ test_native_jobs.py   7 条（JobKind 注册/native worker：双引擎/超时/输出上限/C++ worker/并行/幂等缓存）
│  ├─ test_daemon_native.py 8 条（常驻热池/复用/并行/失败重起/启动超时/身份进 key/进程树回收/C++ daemon）
│  ├─ test_control_cli.py  5 条（on_event 回调/成本预算/任务超时与取消（含 job 取消）/运维 CLI）
│  ├─ test_fault_injection.py 5 条（state 损坏/删除恢复、journal 坏行、写失败 fail-fast、worker 崩溃风暴、kill Go 续跑 native daemon）
│  └─ test_gpu_worker.py    5 条（CuPy worker 协议/上限/错误后复用 + CuPy 与 PyTorch CUDA 各自的 Python 保底、Go 池端到端；缺 CuPy / CUDA torch 时各自 skip）
├─ examples/demo.py         4 步演示
├─ examples/hybrid_demo.py  Go 原生内置 job 演示
├─ examples/native_worker_demo.py  C++ worker 注册成 job kind（Go 池 / Python 保底都可跑）
├─ examples/gpu_worker_cupy.py    GPU 常驻 worker（CuPy，无需 nvcc；本机 RTX 3060 已验证）
├─ examples/gpu_worker_torch.py   GPU 常驻 worker 模板（PyTorch，--device cuda|cpu，JSON Lines 协议）
├─ examples/gpu_worker_demo.py    注册 gpu_sum_sq 并跑（--backend cupy|torch|auto；幂等复跑零提交）
├─ examples/cuda_worker_demo.py   注册 CUDA C++ cuda_sum_sq 并跑（--bin cuda_worker；Go 池 / Python 保底）
├─ benchmarks/
│  ├─ bench.py              核心运行时基准（基线 vs 优化）
│  ├─ hybrid_bench.py       Go 内置 hash/primes 扩缩容、混合 DAG、幂等复跑、编排开销
│  ├─ hybrid_stress.py      Go 压力（吞吐/CPU 饱和/大 DAG/超时风暴/长作业/复用/kill Go/背压）
│  ├─ hybrid_race_check.py  Go -race 随机并发浸泡
│  ├─ hybrid_cpp_fuzz.py    C++ 参考 worker 参数 fuzz（可配 ASan/UBSan）
│  ├─ hybrid_soak.py        持续浸泡（混合 DAG/重试/审批/缓存/chaos/资源采样）
│  ├─ hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
│  └─ local_extreme.py      本地极限（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
├─ docs/
│  ├─ design.md / performance.md / hybrid.md / security.md / gpu_verification.md / verification.md
│  ├─ architecture.html/.png · hybrid_architecture.html/.png
│  ├─ hybrid_stress_results.json · hybrid_security_results.json
│  ├─ hybrid_soak_results.json · hybrid_soak_chaos_results.json
│  ├─ hybrid_soak_long_results.json · hybrid_soak_long_chaos_results.json
│  └─ local_extreme_results.json
├─ .github/workflows/ci.yml  # CI 矩阵 Linux/Windows/macOS：Linux 含 Go vet/单测(race)/fuzz/race soak + C++ ASan/UBSan+加固 fuzz + pytest（116 passed + 5 skipped）；Windows/macOS 跑 Go 单测 + pytest + CLI smoke；无 GPU，5 条 GPU 用例自动 skip
├─ pyproject.toml · LICENSE (MIT) · README.md
```

## 备注

- 包名 `agent-taskflow`（PyPI 上 `taskflow` 是 OpenStack 的旧包名，发布前需确认）；导入名 `taskflow`；安装后提供 `taskflow` console script（也支持 `python -m taskflow`）。
- 发布验证（v0.15.0）：`pip wheel .` 构建 `agent_taskflow-0.15.0-py3-none-any.whl`（73,173 字节）→ 全新 venv 里 `pip install --no-index --no-deps` 安装 → `taskflow --help` / `python -m taskflow --help` / 运行 2 步任务 / `taskflow inspect --json` 均通过；CI 矩阵 Linux/Windows/macOS 全绿；CuPy/PyTorch CUDA/CUDA C++ 三个 GPU 后端与 ASan/UBSan 结果见 [docs/gpu_verification.md](docs/gpu_verification.md) 与 [docs/verification.md](docs/verification.md)；更新记录见 [CHANGELOG.md](CHANGELOG.md)。
- 与 manju 仓库里的 `src/manju/core/taskflow/` 是同一份代码；后续如果改动，两边同步或让 manju 依赖本包。
- 状态格式（v0.15.0）：`state.json` 只放任务级字段（`key_scheme: 2`）；步骤结果在 `steps.jsonl` 追加 journal，DONE 自动 compact；`state.json` 损坏/删除时从 journal 重放已完成步骤（按 key 跳过、不重复执行）；旧任务（无 `key_scheme`）保持兼容；Step 支持 `needs/job/timeout/retry_*/version`；job 执行 = Go 内置（`primes/hash/sleep`）+ 代码级注册的 native worker（C++/CUDA/GPU 等；一次性 argv → 一行 JSON 或常驻 daemon JSON Lines 热池；`env`/`version`/二进制指纹进 key；超时杀进程树）+ Python 保底；运行控制：`task_timeout`/`run(timeout)` + 协议 `cancel`、`token_budget`/`cost_budget_si`、`on_event`；运维 CLI：`python -m taskflow inspect/approve/events/trim-events/compact`；Linux CI 含 Go 单测(race)/fuzz/race soak、C++ ASan/UBSan+加固 fuzz 与 pytest（Linux 116 passed + 5 skipped）；CuPy 与 PyTorch CUDA 两个 GPU worker 后端均已在 RTX 3060 真机验证（`docs/gpu_verification.md`）；CUDA C++ worker 已通过 Docker Linux nvcc 12.4 真机验证，ASan/UBSan 用 Docker Linux g++ 14.2 补验证；全量验证见 `docs/verification.md`。
- 许可：MIT。
