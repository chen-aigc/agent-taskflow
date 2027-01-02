# 通用并发执行：Go 池 + native worker（一次性 / 常驻热池）+ Python 保底

> 2026-12-31 · 基于旧特性分支 `feat/hybrid-go-cpp`（已并入 `main` 并清理；当前版本 v0.16.1）
>
> 分层：**Python 编排（行业无关）→ Go 并发池 / Python 保底（行业无关）→ 计算后端（可替换）**。
> 计算后端 = 内置 `primes/hash/sleep`（Go 原生，轻量默认）+ 代码级注册的 native worker（C++ / CUDA / GPU / 任意可执行；一次性 argv 或常驻 daemon 热池）。
>
> - v0.7.0 曾移除 C++ worker 层与外部 worker 接口，结果把通用运行时收窄成三种固定算子；
> - v0.9.0 恢复 C++ 参考 worker，并升级为 `register_job_kind` 通用扩展点（不是运行期不受信插件）；
> - **v0.10.0**：常驻 native worker 热池（`mode="daemon"`：ready 握手、JSON Lines 复用、崩溃/超时/洪泛丢弃重起）、**进程树回收**（Windows `taskkill /T /F`；POSIX 进程组）、**worker 身份自动进 key**（`version` 或二进制 sha256 指纹）、**env 注入**（如 `CUDA_VISIBLE_DEVICES`）、GPU worker 模板（PyTorch）与本机限制说明。
> - **v0.11.0**：运行级控制——`Runner(task_timeout=秒)` / `run(timeout=秒)` + Go 协议 `cancel`（内置/oneshot/daemon 尽快收尾，daemon 被取消即丢弃重起）、`token_budget`/`cost_budget_si`、`on_event` 事件回调、`python -m taskflow` 运维 CLI（inspect/approve/cancel/list/events/trim-events/compact）。
> - **v0.15.0**：CUDA C++ worker 真机验证——新增 `hybrid/cpp/cuda_worker.cu` 与 `examples/cuda_worker_demo.py`；Docker Linux 容器（nvcc 12.4.131 + g++-13，RTX 3060 透传）编译运行，PyScheduler 0.546s / Go 池 0.492s，结果正确、幂等复跑 0 提交；ASan/UBSan 用 Docker Linux g++ 14.2 补验证（236 例 bad=0）。
> - **v0.14.0**：PyTorch CUDA 后端真机验证——独立 GPU venv 的 `torch 2.9.1+cu126` 在 RTX 3060 上跑通 `--backend torch`（Go 池 2.259s / Python 保底 2.238s，幂等复跑 0 提交）；GPU 测试扩到 5 条并按依赖各自 skip（无 GPU 的 CI Linux `116 passed + 5 skipped`）；新增 `docs/verification.md` 全量验证报告。
> - **v0.13.0**：GPU 真机验证——新增 CuPy daemon worker（无需 nvcc；pip 安装 CuPy + nvidia-cuda-nvrtc/runtime/cublas wheel）；本机 RTX 3060 用 Go 池/Python 保底真跑 `sum_sq`（0.723s / 0.704s、幂等复跑 0 提交、6 job×2 workers 0.698s）；新增 `tests/test_gpu_worker.py` 3 条（无 GPU 自动 skip）与 `docs/gpu_verification.md`。
> - **v0.12.0**：故障注入与恢复——`state.json` 损坏/删除时从 `steps.jsonl` 重放已完成步骤（按 key 跳过、不重复扣费）；写失败 fail-fast；worker 崩溃风暴/Go 被杀续跑（含 native daemon）测试；长稳浸泡补充（12 分钟主 + 2 分钟 chaos）。

![taskflow 架构](hybrid_architecture.png)

## 一、分工（行业无关的三层）

```
┌──────────────────────── Python（taskflow Runner）────────────────────────┐
│ DAG 依赖（Step(needs)）· key（step+ctx+needs+job+version+native_identity）│
│ journal/state · 缓存/审批 · 重试/退避/降级 · 超时 · 成本/轨迹              │
└───────────────┬──────────────────────────────────────────────────────────┘
                │ JSON Lines（stdin/stdout，一行一条；stderr 只留日志）
┌───────────────▼──────────────── Go（go_scheduler 常驻进程）───────────────┐
│ worker 池（-workers N）· 阻塞提交（背压）· 按 id 回 result                │
│ 内置计算（Go 原生）：primes 埃氏筛 / hash FNV-1a 64 / sleep               │
│ native 一次性：exec argv（不经 shell）· 硬超时杀进程树 · 输出上限          │
│ native 常驻热池：按 (spawn, env, max_output) 复用 worker；ready 握手；     │
│   超时/崩溃/坏响应/洪泛 → 丢弃并重起；env（CUDA_VISIBLE_DEVICES 等）注入   │
└───────────────┬──────────────────────────────────────────────────────────┘
                │ spawn argv（C++ / CUDA / GPU / 任意可执行）
┌───────────────▼──────────────── 计算后端（行业扩展点）────────────────────┐
│ cpp/cpu_worker.cpp（参考：一次性 primes/hash/sleep + --daemon 常驻）      │
│ 自定义 worker：图像/视频/仿真/数值/加密/…；GPU 用 nvcc 编 CUDA worker      │
│ 契约：oneshot stdout 一行 JSON；daemon：ready → run/result → shutdown     │
└───────────────────────────────────────────────────────────────────────────┘
```

没有 Go 时：`PyScheduler`（`src/taskflow/py_scheduler.py`）用纯 Python 执行内置算子（同校验/输出/超时；受 GIL 限制、定位保底），**同样支持 native worker**（oneshot 子进程 + daemon 热池；硬超时杀进程树、输出上限、env 注入一致）。没有 Go 也能跑 C++/GPU worker。

## 二、目录与构建

```
hybrid/cpp/cpu_worker.cpp         C++ 参考 native worker（一次性 CLI + --daemon 常驻协议；g++ 构建；CUDA/GPU 同一契约）
hybrid/go_scheduler/main.go       Go 并发池 + 内置 primes/hash/sleep + native oneshot 执行（argv/进程树/输出上限/env）
hybrid/go_scheduler/daemon.go     native daemon 热池（ready 握手/spawn/复用/超时丢弃/关闭）
hybrid/go_scheduler/proc_windows.go / proc_unix.go   进程树回收（taskkill /T /F 或 POSIX 进程组）
hybrid/go_scheduler/main_test.go  7 个单测（含 TestRunJobDaemon）+ 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/build.ps1 / build.sh       构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/，不入库）
src/taskflow/jobs.py              内置 job 校验 + JobKind 注册表（oneshot argv / daemon worker / env / version 指纹 / key 身份）
src/taskflow/hybrid.py            GoScheduler / open_scheduler / job_to_wire / 协议翻译
src/taskflow/py_scheduler.py      PyScheduler（纯 Python 保底：内置算子 + native oneshot + daemon 热池 + 进程树回收）
src/taskflow/runner.py            Step(job/timeout/retry_*/version) + Runner(scheduler) 调度 + native_identity 进 key
tests/test_hybrid.py              13 条 Go 并发/缓存/审批/幂等用例
tests/test_hybrid_security.py     9 条安全回归（Windows 上 POSIX 锁边界 1 条 skip）
tests/test_local_extreme.py       6 条本地增强用例（超时/退避/version）
tests/test_py_fallback.py         8 条 Python 保底用例（输出/自动回退/并发/校验/超时/对拍）
tests/test_native_jobs.py         7 条自定义 JobKind / native worker 用例（双引擎/超时/输出上限/C++ worker/并行/幂等缓存）
tests/test_daemon_native.py       8 条常驻热池用例（复用/并行/失败重起/启动超时/身份进 key/进程树回收/C++ daemon）
```

构建（Go 必需；本机实测 Go 1.23.4 + g++ 16.2；没有 g++ 时跳过 C++ 参考 worker）：

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
```

```bash
sh hybrid/build.sh
```

只做 Python 步骤时不需要任何工具链；不构建 Go/C++ 也能用 `job` 步骤（自动 Python 保底；自定义 native worker 只需 worker 本身存在）。

## 三、用法

### 1) 内置 job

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

- 普通步骤 `Step(name, fn, ...)`；job 步骤 `Step(name, None, job={...}, needs=[...])`（`fn` 与 `job` 不能同时给）。
- 传 `scheduler=GoScheduler(...)` 用 Go 池（`max_workers` 省略时默认取 `scheduler.workers`）；不传 scheduler 自动 `PyScheduler` 保底（`workers=max_workers`，默认 1）。
- 空闲回收：`GoScheduler(..., daemon_idle_ms=N)` / `PyScheduler(..., daemon_idle_ms=N)` / `open_scheduler(..., daemon_idle_ms=N)`（默认 0=关闭）；常驻 worker 空闲超时后自动 shutdown，下次 job 新起（Go 侧通过 `-daemon-idle-ms` 启动参数）。Runner 自动创建的 PyScheduler 使用默认 0；需要空闲回收时显式传 scheduler。
- `open_scheduler(go_bin="hybrid/bin/go_scheduler.exe", workers=4)`：Go 二进制可用就用 Go，缺失/启动失败自动回退 Python（`backend`、`fallback_reason`；`python_fallback=False` 则不回退）。
- 运行期回退：外部 `GoScheduler` 进程意外退出（EOF）时，`Runner` 首次自动切换为内部 `PyScheduler`（`workers=max_workers`）：重启事件泵、重提交在途 job（至少一次语义）、写 `scheduler_fallback` 事件/trace；之后再次退出才 failed；回退调度器随 Runner 收尾关闭。
- 生命周期：`GoScheduler`/`PyScheduler` 由调用方 `with`/`close()` 管理；Runner 不关闭外部传入的 scheduler；同一 scheduler 同一时刻只给一个 Runner 用。
- 示例：`examples/hybrid_demo.py`（Go 内置）、`examples/native_worker_demo.py`（C++ oneshot 注册）、`examples/gpu_worker_demo.py`（GPU daemon 模板）。

### 2) 自定义 JobKind：一次性（oneshot）或常驻（daemon 热池）

```python
import sys
from taskflow import register_job_kind, Step

# A. oneshot：argv(spec) → 命令行；每个 job 启动一次，stdout 一行 JSON
register_job_kind(
    "cpp_hash",
    normalize=lambda job: {"size": int(job["size"]), "rounds": int(job["rounds"])},
    argv=lambda spec: [r"D:\cpp\hash_worker.exe", str(spec["size"]), str(spec["rounds"])],
    worker=r"D:\cpp\hash_worker.exe",     # 可选：自动二进制指纹（也可传 version="v3"）
    max_output=4 << 20,
)

# B. daemon：worker 只启动一次；JSON Lines 热池顺序复用；模型/显存初始化只做一次
register_job_kind(
    "gpu_sum_sq",
    normalize=lambda job: {"mode": "sum_sq", "n": int(job["n"])},
    worker=[sys.executable, "gpu_worker_torch.py", "--device", "cuda"],  # 命令前缀：exe 或 解释器+脚本
    worker_args=("--daemon",),
    mode="daemon",
    env={"CUDA_VISIBLE_DEVICES": "0"},     # 注入 worker 进程环境（多卡/线程数）
    startup_timeout_ms=20000,              # ready 握手超时（模型加载）
)

steps = [Step("g", None, needs=[], timeout=120, retries=2,
              job={"kind": "gpu_sum_sq", "n": 1000000})]
```

- **注册是代码级、受信配置**（与业务代码同级），进程级注册表；不是运行期插件发现/不受信输入。`normalize(job) -> dict` 校验并返回白名单字段（缺 `kind` 自动补）；`argv` 仅 oneshot 使用；`worker`（可执行文件路径或命令前缀列表）+ `worker_args` 用于 daemon；`env` 为 `{str: str}`；`version` 显式身份；`max_output`、`startup_timeout_ms` 校验范围。
- **一次性契约**：可执行文件收 `argv`，stdout 一行 JSON 作为 `StepResult.data`（退出码 0）；错误写 stderr 并非 0 退出；不经 shell；硬超时杀进程树；stdout ≤ `max_output`、stderr 尾部 ≤ 64KiB；结果必须确定。
- **动态扩缩容**：`GoScheduler.resize(n)` / `PyScheduler.resize(n)`（1..1024 整数）：增加立即启动新 worker；减少向队列/retire 通道投放令牌让空闲 worker 退出；`workers` 属性与 `pong` 同步更新；在途/排队 job 不受影响。
- **常驻契约（daemon）**：worker 启动后打印 `{"op":"ready"}`（v1）或 `{"op":"ready","protocol":2}`（v2；protocol 仅接受 1/2，缺省 1）；≤ `startup_timeout_ms`（默认 30s）→ 每个 job 收一行 `{"op":"run","id":"<job id>","spec":{规范化字段}}`（v2 worker 额外带 `"protocol":2`）→ 可在 result 前输出 0..N 条 `{"op":"progress","id":"<job id>","data":<任意 JSON>}`、`{"op":"heartbeat","id":"<job id>","data":<任意 JSON，可省略>}`（续期超时窗口）或 `{"op":"partial","id":"<job id>","data":<任意 JSON>}` → 回 `{"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>}` 或 `{"ok":false,"error":"..."}` → `{"op":"shutdown"}` 退出。同一 worker 顺序处理多个 job（同 PID 复用）；并发靠多个 worker（Go `-workers` / Python `workers`）。
- **progress 转发**（Go 与 Python 一致）：调度器把 daemon worker 的 progress/heartbeat/partial 行转发为同 op 的 `{"op":"...","id","kind","data"}` 事件（get_event 可读）；Runner 收到后写 `step_progress`/`step_heartbeat`/`step_partial` 事件 + trace（带 step/data）；progress/partial 不替代 result、不重置超时；heartbeat 续期当前 job 超时窗口（每次续满 tms）；id 不匹配/非法 data → 丢弃 worker 并报错；oneshot 不支持这些中间消息。
- **热池语义**（Go 与 Python 一致）：按 `(spawn, env, max_output)` 分池；空闲 worker 复用；`ok:false` 业务错误后仍复用；超时 / 坏 JSON / 崩溃 / 输出超限 → 杀进程树并丢弃，后续 job 自动重起；启动超时/ready 非法 → 该 job 失败（不会空转）；可选 `daemon_idle_ms>0` 时，空闲超过阈值自动 graceful shutdown（先 shutdown 等 1s 再杀进程树；Go 用 AfterFunc + 池锁判定仍空闲才回收，Python 用 daemon Timer 同样判定），下次 job 自动重起。
- **worker 版本进 key**：`version` 非空 → `native_identity="version:vN"`；否则若给了 `worker` → `sha256:<16 位>`（对命令前缀中的现存文件内容 + 路径一起 hash；如 [python.exe, worker.py] 会覆盖脚本内容）。`native_identity` 与 `Step.version` 都进 key：换 worker 二进制/模型权重但 job 字段不变 → 重新执行/缓存失效；身份未变的复跑幂等跳过。内置 `primes/hash/sleep` 与未设身份的旧式自定义 kind 的 key 不变（兼容）。
- **env 注入**：一次性/常驻 worker 启动时合并 `os.environ` + 注册的 `env`（同名覆盖），如 `CUDA_VISIBLE_DEVICES=0`、`OMP_NUM_THREADS=4`；测试验证 worker 能读到注入值且保留其他环境变量。
- **进程树回收**：超时/输出超限/丢弃 worker 时杀整棵进程树——Windows 用 `taskkill /PID <pid> /T /F`（worker 启动带 `CREATE_NEW_PROCESS_GROUP`），POSIX 用 `Setpgid`/`start_new_session` + `kill(-pid, SIGKILL)`。测试用「worker 派生子进程持续写心跳文件」验证超时后心跳停止（Go 与 Python 引擎都验证）。
- **错误文案**：`native 超时（Nms）`、`native 输出超过限制（stdout X / stderr Y 字节）`、`native worker 响应不是合法 JSON`、`native worker 响应格式或 id 不匹配`、`native worker 启动超时（ready 未在 Nms 内返回）`、`native worker 启动失败：…`、`native worker 退出：…`、`无法启动 native worker: …`；业务错误（`ok:false`）用 worker 自己返回的 `error`。
- **source**：内置 Go `hybrid:<kind>`；内置 Python `python:<kind>`；自定义 kind 不分引擎统一 `native:<kind>`。

### 3) GPU / CUDA 行业指引

- **CuPy GPU worker（本机真机已验证）**：`examples/gpu_worker_cupy.py` 是常驻 daemon worker（同一 JSON Lines 协议；`ready` 前用最小 kernel 预热，保证 GPU/NVRTC 真可用；`sum_sq` 用 int64 GPU kernel；`ok:false` 后仍复用）。**不需要 CUDA Toolkit / nvcc**：`pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12` 即可（CuPy 用 NVRTC 运行时编译 kernel）。
- **PyTorch GPU worker 模板**：`examples/gpu_worker_torch.py` 是同样契约的 daemon worker（启动时检查 CUDA、做初始化，再 ready；`--device cuda|cpu`）。`examples/gpu_worker_demo.py` 支持 `--backend auto|torch|cupy`（默认 auto：能导入 CuPy 且用 cuda 时选 CuPy，否则 PyTorch），注册为 `gpu_sum_sq` 后跑 2 个 job + 幂等复跑。本机主环境 PyTorch 仍是 `2.9.1+cpu`，但独立 GPU venv 已装 `torch 2.9.1+cu126`，**`--device cuda --backend torch` 已在 RTX 3060 上验证**（Go 池 2.259s / Python 保底 2.238s、幂等复跑提交 0，见 [gpu_verification.md](gpu_verification.md)）。
- **本机真机结果（v0.14.0，RTX 3060 Laptop / 驱动 616.56 / CUDA UMD 13.4 / CuPy 14.3.0 / torch 2.9.1+cu126，Python 3.12.10）**：CuPy `--backend cupy` → **Go 池 0.794s、Python 保底 0.742s**；PyTorch CUDA `--backend torch` → **Go 池 2.259s、Python 保底 2.238s**；均 `状态=done`，`g1=333332833333500000`、`g2=333333833333500000`，`device=NVIDIA GeForce RTX 3060 Laptop GPU`，`source=native:gpu_sum_sq`；幂等复跑提交 0。6 个 CuPy job、workers=2、max_workers=4 → `done` 0.698s，6/6 结果一致；`pytest tests/test_gpu_worker.py` → **5 passed**（GPU venv 全量 120 passed + 1 skipped）。完整记录：[gpu_verification.md](gpu_verification.md)、全量验证：[verification.md](verification.md)。
- **CUDA C++ 参考 worker（已真机验证）**：`hybrid/cpp/cuda_worker.cu` 是常驻 daemon（CUDA int64 `atomicAdd` kernel；`ready` 前预热；只支持 `sum_sq`，n∈[1, 2000000]）。在 Docker Desktop Linux 容器（Debian nvcc 12.4.131 + g++-13）与 Windows 原生 nvcc 12.8.93 + MSVC 14.44 双工具链上编译运行（2027-01-02 原生复验：Go 池 0.323s / Python 保底 0.187s）；直接协议结果正确、坏 mode 后 worker 可复用；Docker Linux 基线 `examples/cuda_worker_demo.py` 经 **PyScheduler 0.546s / Go 池 0.492s**，`g1=333332833333500000`、`g2=333333833333500000`、`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:cuda_sum_sq`，幂等复跑提交 0。Windows 原生 nvcc/MSVC 已于 2027-01-02 补验成功（`docs/gpu_verification.md` §3.4）；源码改为纯 ASCII 以便 Windows nvcc 按任意代码页编译。自研 CUDA 算子可沿用此契约（或用 CMake/TensorRT/cuBLAS），「模型/显存初始化」放在 ready 之前；多卡可用多个 kind 或 worker 内选卡；**显存/GPU 配额与排队仍由 worker/上层管理**（本包只做进程级并发、超时、输出上限与热池复用）。
- **参考 C++ worker** `hybrid/cpp/cpu_worker.cpp`：一次性 CLI（`primes N`、`hash size rounds`）+ `--daemon` 常驻协议（`primes`/`hash`/`sleep`，含轻量 JSON 解析器、ready、错误响应、shutdown）。`tests/test_daemon_native.py::test_cpp_worker_daemon_mode` 用 Go 与 Python 双引擎验证复用/业务错误/超时重起。

## 四、内置 job 规格与校验

| job | 含义 | 范围 / 输出 |
|---|---|---|
| `{"kind": "primes", "n": N}` | 埃氏筛（Go 奇数位图 / Python 奇数位图） | `2 ≤ N ≤ 200,000,000`；`{"mode":"primes","n":N,"count":C,"sum":S}` |
| `{"kind": "hash", "size": S, "rounds": R}` | FNV-1a 64，字节模式 `(i*31+7)&0xff` | `1 ≤ S ≤ 50,000,000`、`1 ≤ R ≤ 100,000`；`{"mode":"hash","size":S,"rounds":R,"hash":"…","bytes":S*R}` |
| `{"kind": "sleep", "ms": M}` | 可取消 sleep（并发/调度测试） | `0 ≤ M ≤ 3,600,000`；`{"mode":"sleep","ms":M}` |

- 内置 job：`normalize_job()` 只保留白名单字段（`bin/args/cmd/shell/argv` 等全部丢弃），类型/范围不对初始化即 `ValueError`；`job_to_wire()` 每次分发前重新校验。
- 自定义 kind：`normalize_job()` 调用注册的 `normalize`，分发时再次校验并调用 `argv`/构造 daemon wire；`argv[0]`/`worker[0]` 不存在 → `native worker 不存在`；未注册 kind → `ValueError` 并提示 `register_job_kind`。
- 未知 kind 的报错文案（低层 Go/Python 协议）：`不支持的 job kind: "x"（固定内置：primes / hash / sleep）`。

### Python 保底执行（PyScheduler）

- **何时走 Python**：`Runner` 未传 `scheduler`（自动）；显式 `PyScheduler(workers=4)`；`open_scheduler(go_bin=...)` 在 Go 二进制缺失/启动失败时自动回退。
- **语义一致**：同一校验/范围/确定性输出 JSON/错误文案；事件形状与 Go 协议相同；`jobs` 队列容量 1024、满时阻塞提交（背压）；`workers` 个 daemon 线程消费；native oneshot 与 daemon 热池都有（`_DaemonPool`：按 spawn/env/max_output 分池，ready 握手、复用、超时/崩溃丢弃、`close_all` 关闭）。
- **来源与续跑**：key 不含 source/引擎，可在 Go 与 Python 之间互相续跑/命中缓存（含 `native_identity`）。
- **超时**：内置 `primes` 外循环/每 1M 计数检查 deadline；`hash` 每 64KiB 块检查；`sleep` 到点取消；native 到点杀进程树；随后走 retries → fallback → failed。
- **性能边界**（本机 16 核，单作业）：primes 1M Go 0.084s / Py 0.110s；hash 1M×2 0.087 / 0.237s；primes 40M 0.125 / 1.378s；hash 10M×10 0.164 / 8.137s；4 × hash 10M×10（workers=4）0.163 / 32.913s（GIL 串行化）；200 × sleep(0)（workers=8）0.102 / 0.091s。native worker 在保底里是子进程/热池，可并行。
- **边界**：`close()` 等队列跑完（daemon 线程，超时后收尾）；`close_all` 先 shutdown 1s 未退再杀进程树；native daemon 需要调度器上下文（`run_py_job(..., daemon_pool=None)` 直接调用不支持 daemon）；`daemon_idle_ms` 默认 0（不主动回收，空闲 worker 会保留到调度器关闭）。

## 五、调度语义

| 项 | 行为 |
|---|---|
| 并发上限 | Python 步骤 + job 作业合计 ≤ `max_workers`；Go 池自身容量 `GoScheduler(workers=N)`；daemon 热池最多 `workers` 个常驻 worker 同时干活 |
| 依赖 | `Step(needs)`：就绪才提交；`needs=[]` 无依赖、`needs=None` 依赖全部前序（仍串行）；依赖计数 + 就绪队列 O(N+E) |
| 有界在途 | 最多 `max_workers` 个在跑；失败/WAITING 后停止提交新步骤，只等在跑任务收尾并记录已完成 |
| 背压 | Go `jobs` channel（容量 1024）满时阻塞提交等 worker 腾位；`Runner.max_workers` 可远大于 Go 池（1300 作业 × 4 workers / `max_workers=1500` 全部完成） |
| key | 并行模式同公式；job 步骤把规范化 `job` 放进 key；自定义 kind 有身份时再加 `native_identity`（`version:` 或 `sha256:` 指纹）；`Step.version` 非 None 时也进 key；同规格+同身份幂等复跑直接跳过（零提交） |
| 顺序 ↔ 并行 | `max_workers=1` 与 `>1` 的 job 调度 key 一致，可互相续跑 |
| 重试 / 退避 / 降级 | 参数错误/超时/坏输出/worker 失败（一次性或 daemon）按 `retries` 重新提交；`retry_delay/backoff/max_delay/jitter` 控制退避（job 失败后在 `delayed_go` 等定时器，仍占在途名额，失败/WAITING 后不再提交）；trace retry 记录 `delay`；仍失败走 `fallback(payload)` → 否则 `failed` |
| 每步超时 | `Step(timeout=秒)` → `spec.timeout_ms` 覆盖调度器 `job_timeout_ms`：内置 `primes/hash` 检查 context、`sleep` 到点取消；native 到点杀进程树；错误如 `primes 超时（40ms）`/`native 超时（150ms）`。Python 步骤默认软超时（daemon 线程无法强杀）；`Step(process=True)` 为子进程硬超时/杀进程树 |
| 任务级超时/取消 | `Runner(task_timeout=秒)` / `r.run(timeout=秒)`：到点停止提交新步骤 + 调 `scheduler.cancel(job_id)`（Go 协议 `cancel` / PyScheduler 取消事件）：内置算子协作检查、oneshot 杀进程树、daemon 取消当前 job 并丢弃 worker（后续重起）；结果 `已取消`；并行/混血在跑 Python 线程软放弃（`ThreadPoolExecutor.shutdown(wait=False, cancel_futures=True)`）；顺序模式在步骤间检查；任务 `failed`，error=`任务超时（Ns）`；同一调度器之后仍可用 |
| 等待超时 | `Runner(wait_timeout=秒)`：waiting 超过上限后，下一次 run()/approve() 收尾 failed（错误 `等待人工确认超时（Ns）`）；基于进入 waiting 的 state.updated；非后台定时器 |
| 成本预算 | `Runner(token_budget=..., cost_budget_si=...)` 与 `Step(token_budget=..., cost_budget_si=...)`：run 开始前与步骤落盘后累计/单步超限 → `failed`（`成本超预算：tokens X > Y` / `cost_si X > Y` 或 `步骤 <name> 超预算：...`），不再提交新步骤；并行/混血软放弃在跑 Python 线程并取消在途 job，尽快收尾（Python 线程不可强杀）；预算失败粘性，同预算重跑仍 failed，提高预算后新建 Runner 可恢复；未超限正常 done |
| 指标/通知 | `Runner.metrics()/metrics_prometheus()`；CLI `metrics <workdir> [--format json|prometheus] [--out FILE]`；`Runner(notify_url=..., notify_timeout=5.0, notify_events=...)` 默认在 wait/approve/rejected POST JSON webhook，失败只写 trace notify_error |
| 事件回调 | `Runner(on_event=fn)`：`fn(name, fields)` 收到 run_start/step_ok/wait/done/failed 等（与 events.jsonl 同名字段）；默认同步，`on_event_async=True` 在 run() 内后台线程按序派发并在结束前排空；回调抛异常被吞并写 trace（`event_callback_error`），不影响任务；`events_max` 自动裁剪事件、`trace_max_rows` 限制内存轨迹 |
| 运维 CLI | `python -m taskflow inspect [--json] / approve --note --by / reject --note --by / cancel --note / pause --note / resume / list / cache-stats / cache-prune / gc / events --tail --follow / trim-events --keep / compact`；只读写 workdir 文件，不执行步骤；approve/trim/compact 持单写者锁（占用时退出码 3）；cancel 对运行中写 .cancel、waiting 直接 failed、非运行/等待返回 1；非 waiting 的 approve 退出码 1，错误目录退出码 2 |
| 条件跳过 | `Step(..., when=cond)`：`cond(payload)` 为假时不执行/不提交 job，记录 `ok=True`/`skipped=True`/`source="skipped"`/`data=None` 的已完成条目（下游 prior 取 None）；条件异常按 job 失败走 retry/fallback；不参与 key；幂等复跑按 key 跳过不再求值 |
| 动态 fan-out | `Step(..., fanout=items_fn, fanout_workers=N)`：运行时按 payload 展开 items 并发 map（Python 步骤，payload 附 `item`/`index`/`total`），按序聚合 data 列表（`source="fanout"`，tokens/cost 求和）；整批是单个幂等/缓存单元；job 步骤暂不支持 fanout |
| 子工作流 | `Step(subflow=Step 列表或 spec(payload)->list[Step])`：父步骤内运行嵌套 Runner（`<workdir>/subflows/wf-<sha1(name)[:12]>/` 独立状态/trace/cache）；子步骤可用 `q["context"]["prior"]` 读父依赖结果；结果 `{子步骤名: data}`、成本累加、`source="subflow"`；子 WAITING 向上传播、父 approve 转发 note/by；子 job 步骤由子 Runner 自动 PyScheduler 运行（不复用父 scheduler） |
| WAITING / approve / reject | job 作业不返回 WAITING；Python 步骤 WAITING 时批准前不提交依赖它的作业；`approve(note, by)` 后已完成跳过、只补跑等待/未跑步骤；`reject(note, by)` 置 failed 并清空审批字段，之后重新 run() 可再次进入等待 |
| 缓存 | `Step(cache=True)` + `Runner(cache_dir=...)`：按 key 跨 workdir 命中；命中 `tokens=0, source="cache"`；fallback 不缓存；key 含 `native_identity`（换 worker 版本缓存失效）；治理：`cache_max_entries`+`cache_policy`（FIFO/LRU）、`cache_ttl_seconds`、`cache_max_entry_bytes`、`cache-prune` CLI |
| 结果来源 | 内置 Go `hybrid:primes|hash|sleep`；内置 Python `python:primes|hash|sleep`；自定义 native worker `native:<kind>` |
| 故障 | Go 进程意外退出：首次自动回退 PyScheduler 并重提交在途 job（`scheduler_fallback` 事件/trace，至少一次语义），任务可继续完成；回退后再次退出或回退失败才 failed；协议坏行仍 fail-closed；新 Go 调度器 + 同 workdir 重跑可恢复；native worker 失败只影响该 job（`ok=false` → retry/fallback/failed），不打崩调度器 |

### key 与顺序模式的差异

只有 job 步骤的 key 多了 `job` 字段（自定义 kind 有身份时再多个 `native_identity`）；`Step.version` 非 None 时所有步骤 key 多一个 `version` 字段；默认（无 version、纯 Python、无身份的自定义 kind）的 key 与旧版一致。含 job 步骤的任务可不带 `scheduler`（自动 `PyScheduler` 保底）或带 `GoScheduler`；两者 key 一致，可互相续跑/共享缓存。

## 六、协议（JSON Lines）

Python → Go（stdin）：

```json
{"op":"ping"}
{"op":"submit","id":"p1","kind":"primes","spec":{"n":2000000,"timeout_ms":600000}}
{"op":"submit","id":"h1","kind":"hash","spec":{"size":5000000,"rounds":4,"timeout_ms":600000}}
{"op":"submit","id":"n1","kind":"gpu_matmul","spec":{"mode":"oneshot","argv":["D:\\gpu\\worker.exe","--n","1024"],"env":{"CUDA_VISIBLE_DEVICES":"0"},"timeout_ms":120000,"max_output":1048576}}
{"op":"submit","id":"n2","kind":"gpu_sum_sq","spec":{"mode":"daemon","spawn":["python.exe","gpu_worker_torch.py","--device","cuda","--daemon"],"request":{"kind":"gpu_sum_sq","mode":"sum_sq","n":1000000},"env":{"CUDA_VISIBLE_DEVICES":"0"},"startup_timeout_ms":20000,"timeout_ms":120000,"max_output":1048576}}
{"op":"shutdown"}
```

任务级超时/取消时额外发送（无响应；取消排队/在途 job，结果回 `{"ok":false,"error":"已取消"}`）：

```json
{"op":"cancel","id":"p1"}
```

Go → Python（stdout，只有这些 JSON 行）：

```json
{"op":"pong","workers":4}
{"op":"result","id":"p1","ok":true,"kind":"primes","output":"{\"mode\":\"primes\",...}","error":"","exit_code":0,"elapsed_ms":72}
{"op":"result","id":"n2","ok":true,"kind":"gpu_sum_sq","output":"{\"mode\":\"sum_sq\",\"n\":1000000,\"sum\":333332833333500000,\"device\":\"cuda:0\"}","error":"","exit_code":0,"elapsed_ms":15}
```

- 启动后 Python 先 `ping` 等 `pong`（默认 10s 超时、失败带 stderr 尾部）；每个 `submit` 恰好一个 `result`；`submit` 是阻塞背压（jobs 队列 1024）。
- 自定义 kind：`spec.mode=="daemon"` 走常驻热池（`spawn`/`request`/`env`/`startup_timeout_ms`/`timeout_ms`/`max_output`）；否则 `argv` 走一次性。低层 `submit` 可直接构造这两种 spec（受信原语）。
- **常驻 worker 协议**（worker ↔ Go/Python 调度器）：worker 启动后 stdout 打印 `{"op":"ready"}`；每个 job：调度器写 `{"op":"run","id":"<job id>","spec":{...}}`；worker 回一行 `{"op":"result","id":"<job id>","ok":true,"data":<任意 JSON>}` 或 `{"op":"result","id":"<job id>","ok":false,"error":"..."}`；`{"op":"shutdown"}` 优雅退出。worker 的 stderr 收集尾部 ≤64KiB；stdout 行长度上限 `max_output`（超限按输出超限失败并丢弃 worker）。
- Go 日志只写 stderr；Python 保留最近 200 行用于报错（`stderr_tail()`）；结果 `output` 是一行 JSON 字符串，不是合法 JSON 会按失败处理并走重试/降级。

## 七、安全边界

- **内置算子**：Go/Python 内置 `primes/hash/sleep` 不发任何子进程。
- **自定义 native worker 是受信扩展**：`register_job_kind(name, normalize, argv|worker, ...)` 是**代码级**配置（与业务代码同级信任），不是运行期不受信插件；`normalize` 必须校验/限制不可信字段，`argv`/常驻 `request` 只放规范化后的值；低层 `GoScheduler.submit()`/Go stdin/`PyScheduler.submit()` 可直接传 `argv`/`spawn`/`env`，只对可信调用方开放，**不要暴露给不可信输入**。
- **执行方式**：不经 shell（`exec.Command` / `subprocess.Popen(argv)` 参数数组）；`argv`/`spawn` 不得含 NUL；不能含空的 argv 元素（Python 侧校验）；缺失二进制时失败。
- **资源上限**：墙钟超时（`Step.timeout`/`job_timeout_ms`）到点**杀进程树**（Windows `taskkill /T /F`、POSIX `kill(-pgid, SIGKILL)`）；stdout/常驻响应 ≤ `max_output`（默认 1MiB、≤64MiB）、stderr ≤64KiB；daemon 空闲 worker 数 ≤ `daemonMaxIdle = workers`；**不强制** CPU/内存/磁盘配额（用容器/cgroup 或 worker 自限；Windows 无 cgroup 场景需 worker 自己限制显存/内存）。
- **进程树回收是尽力而为**：若 worker 故意用 detached/新会话方式脱离进程组，或 Windows 上 taskkill 失败，孙进程可能残留；worker 自己的超时/清理仍需实现。
- **分发再校验**：`job_to_wire` 每次 `normalize_job` 并重新构造 argv/spawn/request，防运行期改写 `Step.job`。
- **Python 步骤默认超时是软超时**：线程无法强杀；需要硬超时/硬取消用 `Step(process=True)`（子进程隔离，`fn` 须可 pickle）或 job。
- **受信边界（不修，文档化）**：workdir 的 state/journal/cache 无签名（有写权限者可伪造 approval/结果/缓存、硬链接写穿 journal）；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 实测，Windows 无法删除）；`Step.version`/`native_identity` 是主动失效/身份约定，不是安全 MAC；SHA-1 key 不是 MAC。
- **健壮性**：内置 job 字段白名单、`normalize` 校验、步骤名协议转义、畸形 Go 协议只产生合法 JSON 错误、非 JSON 结果/协议错误/Go 提前退出 fail-closed、native 非 JSON/非 0 退出/输出超限/坏 ready/启动超时/崩溃全部失败而不是崩调度器、坏 UTF-8 行跳过、孤立 Unicode 代理项初始化即拒绝。完整报告见 `docs/security.md`。

## 八、实测（2026-12-31，本机 16 核 Windows / Python 3.12 / Go 1.23.4 / g++ 16.2，`fsync=False`）

**Go 原生内置并发扩展**（`benchmarks/hybrid_bench.py --repeat 2`，中位数）：

| 场景 | 结果 |
|---|---|
| Go hash 10M×10 ×8，workers 1/2/4/8 | 0.813 / 0.448 / 0.260 / **0.184s**（4.4×；hash 全 = `e481fdedff14a325`） |
| Go primes 40M ×4，workers 1/2/4 | 0.312 / 0.194 / **0.131s**（2.38×；count 全 = 2433654） |
| 混合 DAG plan → 4 primes(20M) + 4 hash(10M×5) → join，workers=8 | **0.127s** |
| 幂等复跑 8 个 hash 作业 | **0.070s**，Go 提交 **0** 次 |
| 编排开销：200 Go sleep(0) vs 200 Python 空步骤 | 0.113s（0.57ms/个） vs 0.028s（0.14ms/个） |

**Native worker（C++ 参考 worker，经 Go 池）**：

| 场景 | Go 内置 | C++ worker | 说明 |
|---|---:|---:|---|
| hash 10M×10 ×8，workers=8 | 0.193s | 0.196s | 每作业起子进程，吞吐基本持平 |
| primes 40M ×4，workers=4 | 0.128s | 0.414s | 参考 worker 用 `vector<bool>` + 每作业进程，约 3.2× |
| 200 × primes(1000) 一次性 w=1 / w=4 | — | 2.969s / 1.047s | 每 job 起进程 |
| 200 × primes(1000) 常驻 daemon w=1 / w=4 | — | **0.160s / 0.127s** | 热池复用：**18.6× / 8.3×** |
| `examples/gpu_worker_demo.py --device cuda --backend cupy`（CuPy，2 jobs） | — | **Go 池 0.794s / Python 保底 0.742s**；幂等复跑提交 0 | **本机 RTX 3060 真机验证**（结果与 CPU 公式一致；含 CuPy 导入/启动/NVRTC 首次编译） |
| `examples/gpu_worker_demo.py --device cuda --backend torch`（PyTorch CUDA，2 jobs） | — | **Go 池 2.259s / Python 保底 2.238s**；幂等复跑提交 0 | **本机 RTX 3060 真机验证**（torch 2.9.1+cu126；结果与 CPU 公式一致） |
| `examples/cuda_worker_demo.py`（CUDA C++，2 jobs，Docker Linux + RTX 3060） | — | **Python 保底 0.546s / Go 池 0.492s**；幂等复跑提交 0 | **本机 RTX 3060 真机验证**（nvcc 12.4.131；`backend=cuda-cpp`；结果与 CPU 公式一致） |
| `examples/gpu_worker_demo.py --device cpu`（PyTorch CPU 版，2 jobs） | — | Go 池 3.226s（含 torch 导入/worker 启动）；幂等复跑提交 0 | 无 GPU 协议 smoke；PyTorch CUDA 路径已在 GPU venv 验证 |

**Python 保底 vs Go（内置算子）**：primes 1M 0.084/0.110s；hash 1M×2 0.087/0.237s；primes 40M 0.125/1.378s；hash 10M×10 0.164/8.137s；4 × hash 10M×10（workers=4）0.163/32.913s（GIL）；200 × sleep(0)（workers=8）0.102/0.091s。

**本地极限**（`benchmarks/local_extreme.py`）：10 万独立步 **4.535s（22,050 步/秒）**、2 万步并行 1.357s、5 千链 0.250s、20×50 DAG 0.123s、100×1MB 0.789s、2 万 Go sleep(0) 2.530s（7,904 jobs/s，Go RSS 6.9→14.0MB）、1,000 Go hash(200k×2) **0.223s（4,475 jobs/s，Go RSS 6.4→10.9MB）**。

**压力**（`benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`）：2000×sleep(0) workers 4–64 均 0.32–0.34s；10000×sleep(0) 64 workers 1.267s（7,893 jobs/s，Go RSS 6.9→14.2MB）；200×hash(5M×5) 8/16/32 workers 0.759/0.577/0.585s（6.6–8.7 GB FNV/s，Go RSS ≤9.3MB）；500 fan-out→join 0.142s（改 1 个规格仅重提 1 个）；超时风暴 24×primes(80M)/40ms 首次 0.129s failed 只提交 8 个、恢复 1.338s done 24；16×hash(50M×10) 1.189s；混合 DAG 407 步 0.141s；复用 100 轮 10000 作业 Go RSS 7.5→12.5MB 后稳定、线程 1→3→1；kill Go 0.256s failed、新调度器恢复 3.31s/64 步；超额提交 1300 作业/4 workers/`max_workers=1500` 0.843s done。

**C++ 参考 worker**：本地 `hybrid_cpp_fuzz.py --bin hybrid\bin\cpu_worker.exe --iterations 60 --seed 20261231` → 96 例（18 rc0 / 78 rc2 / bad=0）；CI 跑 ASan/UBSan 200 例 + GLIBCXX 加固 200 例；--daemon 协议由 `test_cpp_worker_daemon_mode` 覆盖。

**持续浸泡**（`benchmarks/hybrid_soak.py`；v0.9.0 时实测，内置算子路径未变）：

| 浸泡 | 周期 / 步 / 提交 | 结果 |
|---|---|---|
| **8 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 1500，fsync-every 20） | 4,878 周期（normal 4,875 / waiting 696 / chaos 3）/ 98,232 步 / 78,060 个 Go 作业 | **0 失败**；kill Go 3/3 恢复；缓存命中 4,874；204.65 步/秒；周期 p50 78.3ms / p95 170.6ms / max 856.6ms / avg 95.8ms；Go RSS 6.3→12.3MB（峰 13.1）；Python 25.2→26.1MB；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 941 周期（normal 910 / waiting 157 / chaos 31）/ 18,729 步 / 15,180 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 909；155.85 步/秒；周期 p50 79.6ms / p95 232.6ms / max 868.6ms / avg 122.8ms；Go RSS 6.3→7.1MB（峰 10.7）；Python 24.3→25.0MB；线程 2–7 |

期望值对拍：`hash_small=4ce4713a407b2125`、`hash_big=58c16223072b1225`、`primes(1M)=78498`；恢复后补跑 12 步（约 0.85s）。结果 JSON：`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。

**长稳补充（v0.12.0）**：12 分钟主浸泡 7,393 周期 / 148,892 步 / 118,300 Go 作业 / 0 失败（1,056 个 WAITING+approve、7,389 缓存命中、3/3 kill Go 恢复；206.78 步/秒；周期 p50 78.0ms / p95 170.6ms / max 858.9ms；Go RSS 6.4→12.1MB 峰 13.2；Py 25.9→26.1MB）；2 分钟 chaos 933 周期 / 18,567 步 / 0 失败、31/31 恢复（Go RSS 6.3→10.8MB）。结果：`docs/hybrid_soak_long_results.json`、`docs/hybrid_soak_long_chaos_results.json`。

**Linux CI**：`ubuntu-latest`，`sh hybrid/build.sh`（Go + C++ 参考 worker）、Go vet、Go 单测（`-race`，7 Test + 2 Fuzz，含 TestRunJobDaemon 与取消用例）、FuzzHash/FuzzPrimes 各 5s、随机 race 浸泡（3 轮×160 作业）、C++ ASan/UBSan + 参数 fuzz 200 例、GLIBCXX 加固构建 + fuzz 200 例、pytest **116 passed + 5 skipped**（5 条 GPU 用例无 CuPy/CUDA torch 各自 skip；含 `test_py_fallback.py` 8 条、`test_native_jobs.py` 7 条、`test_daemon_native.py` 8 条、`test_control_cli.py` 5 条、`test_fault_injection.py` 5 条）；失败行输出 annotations（见 `docs/security.md`）。

## 九、复现

```bash
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
python examples\hybrid_demo.py
python examples\native_worker_demo.py
python examples\native_worker_demo.py --no-go
python examples\gpu_worker_demo.py --device cuda --backend cupy   # 本机 RTX 3060 已实测（需 cupy + nvidia-* 运行库）
python examples\gpu_worker_demo.py --device cuda --backend torch  # 本机 GPU venv 已实测（需 CUDA 版 torch，如 2.9.1+cu126）
python examples\gpu_worker_demo.py --device cuda --backend torch  # 本机 GPU venv 已实测（需 CUDA 版 torch，如 2.9.1+cu126）
python examples\gpu_worker_demo.py --device cpu --backend torch   # 无 GPU 时的协议 smoke
# CUDA C++ 参考 worker（需 nvcc + GPU；容器/验证方式见 docs/gpu_verification.md）
nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid/bin/cuda_worker hybrid/cpp/cuda_worker.cu
python examples\cuda_worker_demo.py --bin hybrid/bin/cuda_worker
python benchmarks\hybrid_bench.py --repeat 2
python benchmarks\hybrid_stress.py --out docs\hybrid_stress_results.json
python benchmarks\hybrid_security_probe.py --out docs\hybrid_security_results.json
python benchmarks\local_extreme.py --out docs\local_extreme_results.json
python benchmarks\hybrid_cpp_fuzz.py --bin hybrid\bin\cpu_worker.exe --iterations 200 --seed 20261231
python benchmarks\hybrid_soak.py --minutes 8 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 1500 --fsync-every 20 --out docs\hybrid_soak_results.json
python benchmarks\hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs\hybrid_soak_chaos_results.json
python -m taskflow inspect runs\go-1 --json
python -m taskflow approve runs\task-1 --note "可以"
python -m taskflow events runs\task-1 --tail 20 --follow
python -m taskflow trim-events runs\task-1 --keep 1000
python -m taskflow compact runs\task-1
python -m pytest tests -q          # Linux 116 passed + 5 skipped；Windows 115 passed + 6 skipped（POSIX 锁 + 5 条 GPU 用例）；GPU venv 全量 120 passed + 1 skipped（含 5 条 GPU 真机测试）
```

```bash
# Linux 上 race 检查
go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160 --seed 20261231
```

## 十、边界（明确不做）

- 不追求平台能力：无多用户/多租户/RBAC/UI/HTTP/跨机/高可用；Go 池单机、生命周期由调用方管理、同时只服务一个 Runner。
- **计算后端**：内置 `primes/hash/sleep` + 代码级注册的 native worker（C++/CUDA/GPU/任意可执行；一次性或常驻热池）；worker 的 `normalize`/`argv`/`worker`/`env` 由注册方负责（受信代码）；不是运行期不受信插件；**不做** GPU 显存/多卡配额调度（env 注入 + worker/上层自管）、不做分布式/跨机器 GPU 调度。
- **常驻 worker 边界**：worker 内一个 job 串行处理（批处理由 worker 自己做）；热池按 (spawn, env, max_output) 分组、不跨 env 复用；`ok:false` 复用、超时/崩溃/坏响应/洪泛丢弃重起；空闲 worker 数 ≤ `workers`；不保证杀故意 detached 的孙进程；**不强制** CPU/内存/磁盘配额；**CuPy、PyTorch CUDA 与 CUDA C++ 三个 GPU 后端均已在本机真机验证**（RTX 3060；见 [gpu_verification.md](gpu_verification.md) 与 [verification.md](verification.md)），**ASan/UBSan 已用 Docker Linux g++ 14.2 验证**；Windows 原生 nvcc/MSVC 已于 2027-01-02 补验（见 gpu_verification.md §3.4）；`--device cpu` smoke 仍通过。
- **Python 保底**：内置算子受 GIL 限制（性能见八）；native worker 在保底里是子进程/热池，可并行；在进程内执行内置算子、无跨进程隔离；回退只影响执行引擎与内置 `source` 前缀（`python:*`），不影响 key/结果/恢复语义。
- 超时：Go 内置 job 硬超时（检查 context，无孤儿进程）；native 到点杀进程树（尽力而为，见七）；Python 步骤默认软超时（线程不能强杀；`Step(process=True)` 可硬超时/取消）。**任务级** `task_timeout`/`run(timeout=)`：并行/混血在跑 Python 线程软放弃；顺序模式只在步骤间检查；job 取消后结果 `已取消`；预算超限会软放弃在跑 Python 线程并取消在途 job（Python 线程不可强杀）；on_event 回调同步执行（耗时会拖慢调度，异常被吞只写 trace）；CLI approve 无鉴权（与 Runner.approve 同信任边界）。
- 持久化：默认 `fsync=True` 掉电安全（较慢），`fsync=False` 快速档掉电可能丢尾部；单写者锁（`lock_timeout` 仅重试），POSIX 删除 `.lock` 可绕过；状态/缓存无签名；workdir 必须私有；`state.json` 损坏/删除时优先从 `state.json.bak` 恢复任务级字段并叠加 `steps.jsonl` 重放已完成步骤（按 key 跳过）；备份也不可用时才退回 journal-only（任务级字段依赖 Runner 参数）；无有效 journal 行时只能重跑；写失败（只读/磁盘满/权限）fail-fast 抛 `OSError`，恢复后只补未完成步骤。
- 大结果内联 journal/内存（GB 级请存路径）；默认 `prior` 取全部前序（用 `needs` 限制）；10 万步 RSS 约 162MB（含 trace.rows）；超大步骤名（>8MB）会让 Go scanner 退出（fail-closed）。
- Python 侧仍纯标准库；Go 组件需 Go 1.21+ 构建（本机 1.23.4）；C++ 参考 worker 需 g++（无 g++ 自动跳过）；macOS 由 CI 覆盖（无本地实测）；12 分钟主 + 2 分钟 chaos 的 soak 不放进每次 push 的 CI（本地/夜间跑）；不装 Go 也能用（自动 Python 保底）。

## 十一、文件清单

```
hybrid/go_scheduler/main.go       Go 并发池 + 内置 primes/hash/sleep + native oneshot 执行（argv/进程树/输出上限/env）
hybrid/go_scheduler/daemon.go     native daemon 热池（ready 握手/spawn/复用/超时丢弃/关闭）
hybrid/go_scheduler/proc_windows.go / proc_unix.go   进程树回收（taskkill /T /F / POSIX 进程组）
hybrid/go_scheduler/main_test.go  7 个单测（含 TestRunJobDaemon）+ 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/go_scheduler/go.mod
hybrid/cpp/cpu_worker.cpp         C++ 参考 native worker（一次性 primes/hash/sleep + --daemon 常驻协议；CUDA/GPU 同一契约）
hybrid/cpp/cuda_worker.cu         CUDA C++ 参考 worker（daemon；纯 ASCII 源；nvcc 12.8 Windows 原生 / nvcc 12.4 Linux 均编译；int64 GPU kernel sum_sq；ready 前预热）
hybrid/build.ps1 / build.sh       构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/，gitignore）
src/taskflow/jobs.py              内置 job 校验 + JobKind 注册表（normalize/argv/worker/env/version/job_to_wire）（约 305 行）
src/taskflow/hybrid.py            GoScheduler（submit/cancel/resize/get_event）/ open_scheduler / 协议翻译（约 335 行）
src/taskflow/py_scheduler.py      PyScheduler（约 871 行；内置算子 + native oneshot + daemon 热池 + 进程树回收 + 取消 + resize）
src/taskflow/runner.py            Step(job/timeout/retry_*/version/process) + 调度 + native_identity + deadline/预算/on_event + Step.when + 审批人工覆盖 + 动态 fan-out + 子工作流 + 协议 v2 事件 + Go 崩溃回退 + 指标/通知（约 2,290 行）
src/taskflow/state.py             状态/journal + journal 兜底恢复 + state.json.bak（约 567 行）
src/taskflow/cli.py               运维 CLI（约 829 行；inspect/metrics/approve（--data/--data-file/--notify-url）/reject（--notify-url）/cancel/pause/resume/list/cache-stats/cache-prune/gc/events/trim-events/compact）
src/taskflow/__main__.py          `python -m taskflow` 入口（8 行）
examples/hybrid_demo.py           Go 原生内置 job 演示
examples/native_worker_demo.py    C++ worker 注册成 job kind（Go 池 / Python 保底）
examples/gpu_worker_cupy.py       GPU 常驻 worker（CuPy，无需 nvcc；本机 RTX 3060 真机验证；JSON Lines 协议）
examples/gpu_worker_torch.py      GPU 常驻 worker 模板（PyTorch，--device cuda|cpu，JSON Lines 协议）
examples/cuda_worker_demo.py      CUDA C++ worker 演示（--bin cuda_worker；Go 池 / Python 保底；幂等复跑）
examples/gpu_worker_demo.py       gpu_sum_sq 注册 + 运行 + 幂等复跑（--backend cupy|torch|auto）
tests/test_gpu_worker.py          5 条 GPU 真机测试（CuPy + PyTorch CUDA；缺依赖/GPU 时各自 skip）
docs/verification.md              全量验证报告（本地 pytest/Go/C++/示例/基准/压力/浸泡/GPU）
benchmarks/hybrid_bench.py        Go hash/primes 扩展、混合 DAG、幂等、编排开销
benchmarks/hybrid_stress.py       压力（吞吐/CPU/大 DAG/超时风暴/长作业/复用/kill Go/背压）
benchmarks/hybrid_race_check.py   Go -race 随机并发浸泡
benchmarks/hybrid_cpp_fuzz.py     C++ 参考 worker 参数 fuzz（可配 ASan/UBSan）
benchmarks/hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
benchmarks/hybrid_soak.py         可配置时长持续浸泡（12+2 分钟长稳结果见 docs/hybrid_soak_long_results.json）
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
tests/test_py_fallback.py         8 条（Python 保底）
tests/test_native_jobs.py         7 条（JobKind 注册/native worker）
tests/test_daemon_native.py       8 条（常驻热池/复用/并行/失败重起/启动超时/身份进 key/进程树回收/C++ daemon）
tests/test_control_cli.py         5 条（on_event/成本预算/任务超时与取消/运维 CLI）
tests/test_fault_injection.py     5 条（state 损坏/删除恢复、journal 坏行、写失败、worker 崩溃风暴、kill Go 续跑 native daemon）
```
