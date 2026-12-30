# 混血架构：Python 编排 + Go 并发执行池 + C++ CPU worker

> 2026-12-31 · 分支 `feat/hybrid-go-cpp`（基于 `feat/parallel-dag` v0.4.1，当前版本 v0.6.0）

![taskflow 混血架构](hybrid_architecture.png)

> 可编辑源：`docs/hybrid_architecture.html`；主架构图见 `docs/architecture.png`。

## 一、为什么混血

三种语言各做自己最合适的部分：

```
┌──────────────────────────── Python（taskflow Runner）────────────────────────────┐
│  DAG 依赖（Step(needs)） · 输入指纹 key（含 job 规格） · steps.jsonl journal       │
│  state.json · 缓存（含上限淘汰）· WAITING/approve · 重试/降级/成本 · 有界在途调度   │
└───────────────┬──────────────────────────────────────────────────────────────────┘
                │ JSON Lines（stdin/stdout，一行一条；stderr 只留日志）
┌───────────────▼──────────────── Go（go_scheduler 常驻进程）───────────────────────┐
│  worker 池（-workers N）· 并发读取 submit · 按 id 回 result                        │
│  · kind=cpp：exec.CommandContext 并发拉起 C++ 子进程（超时可杀，不走 shell）        │
│  · kind=go ：Go 原生 CPU 计算（FNV-1a 64）                                         │
│  · kind=sleep：Go 侧 sleep（并发/调度测试）                                       │
└───────────────┬──────────────────────────────────────────────────────────────────┘
                │ 每个 cpp 作业一个 C++ 子进程（绝对路径 + 白名单参数）
┌───────────────▼──────────────── C++（cpu_worker）─────────────────────────────────┐
│  primes <N>           埃氏筛：<= N 的素数个数与总和（确定性 JSON）                 │
│  hash <size> <rounds> FNV-1a 64（确定性 JSON）                                    │
└───────────────────────────────────────────────────────────────────────────────────┘
```

- **Python**：任务编排、状态、幂等、审批、缓存、失败语义——这些是 taskflow 的强项，全部复用现有 Runner。
- **Go**：常驻进程里的 goroutine worker 池，并发调度外部 CPU 重活，省掉 Python 侧的线程池/进程管理；也能直接做原生计算。
- **C++**：真正 CPU 密集的重活（素数筛、哈希迭代），编译成独立 worker，结果确定、可校验。

## 二、目录与构建

```
taskflow/
├─ hybrid/
│  ├─ go_scheduler/main.go   Go 并发执行池（标准库）
│  ├─ go_scheduler/go.mod
│  ├─ cpp/cpu_worker.cpp     C++ CPU worker（C++17）
│  ├─ build.ps1 / build.sh   构建脚本（产物在 hybrid/bin/，不入库）
├─ src/taskflow/hybrid.py    GoScheduler 客户端 + job 规格校验/翻译
├─ examples/hybrid_demo.py   端到端演示
├─ benchmarks/hybrid_bench.py 三种跑法对比/Go 扩展/幂等复跑/编排开销
├─ tests/test_hybrid.py      13 条混血用例（缺工具链自动 skip）
└─ tests/test_hybrid_security.py 11 条安全回归（注入/协议/输出上限/异常结果/坏编码/代理项/POSIX 锁边界）
```

构建（需要 `g++` 与 `go` 在 PATH，本机实测 g++ 16.2.0 / Go 1.23.4）：

```powershell
# Windows PowerShell（脚本内部用相对路径，兼容含中文的仓库路径）
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
```

```bash
# Linux / macOS / MSYS
sh hybrid/build.sh
```

构建产物：`hybrid/bin/cpu_worker`（`.exe`）与 `hybrid/bin/go_scheduler`（`.exe`），已被 `.gitignore` 忽略。
只做 Python 步骤时不需要 Go/C++；`hybrid/` 是可选组件，不安装也能用 taskflow 其余功能。

## 三、用法

```python
from taskflow import GoScheduler, Runner, Step, StepResult

def plan(payload):
    return StepResult(data={"n": 5000000})

def merge(payload):
    prior = payload["prior"]
    return StepResult(data={"total": sum(v["count"] for v in prior.values())})

steps = [
    Step("plan", plan, needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 3000000}),
    Step("h1", None, needs=["plan"], job={"kind": "go", "op": "hash", "size": 5000000, "rounds": 4}),
    Step("merge", merge, needs=["p1", "p2", "h1"]),
]

with GoScheduler("hybrid/bin/go_scheduler.exe",
                 cpp_bin="hybrid/bin/cpu_worker.exe", workers=4) as sched:
    r = Runner(steps, workdir="runs/hybrid-1", scheduler=sched, max_workers=4)
    st = r.run()
    print(st.status, r.result_of("merge"))
```

- 普通步骤仍是 `Step(name, fn, ...)`；混血步骤是 `Step(name, None, job={...}, needs=[...])`，`fn` 与 `job` 不能同时给。
- 存在 job 步骤时必须传 `scheduler=GoScheduler(...)`；`max_workers` 省略时默认取 `scheduler.workers`。
- `GoScheduler` 生命周期由调用方管理（`with` 或 `close()`），Runner 不会关闭它；同一 scheduler 同一时刻只给一个 Runner 用。
- 运行演示：`python examples/hybrid_demo.py`（产物在 `runs/hybrid-demo/`，是 gitignore 的）。

### job 规格（全部字段白名单 + 整数范围校验）

| job | 含义 | 参数范围 |
|---|---|---|
| `{"kind": "cpp", "mode": "primes", "n": N}` | C++ 素数筛，统计 `<= N` 的素数个数/总和 | `2 ≤ N ≤ 200,000,000` |
| `{"kind": "cpp", "mode": "hash", "size": S, "rounds": R}` | C++ FNV-1a 64，字节模式 `(i*31+7)&0xff` | `1 ≤ S ≤ 50,000,000`；`1 ≤ R ≤ 100,000` |
| `{"kind": "go", "op": "hash", "size": S, "rounds": R}` | Go 原生同款 FNV-1a 64（与 C++ 结果逐位一致） | 同上 |
| `{"kind": "sleep", "ms": M}` | Go 侧 sleep（并发/调度测试） | `0 ≤ M ≤ 3,600,000` |

`normalize_job()` 会丢弃白名单以外的字段（例如 `argv`/`cmd` 不会进入协议）；不支持的 kind/mode 初始化即 `ValueError`。
C++ / Go 输出都是**确定性 JSON**（不含耗时/随机数）；耗时只在协议信封的 `elapsed_ms` 里，不进 `StepResult.data`，避免破坏幂等 key 和缓存。

## 四、调度语义

| 项 | 行为 |
|---|---|
| 并发上限 | Python 步骤 + Go 作业合计 ≤ `max_workers`；Go 池自身容量为 `GoScheduler(workers=N)`（默认 CPU 核数） |
| 依赖 | 复用 `Step(needs)`：就绪才提交；`needs=[]` 无依赖、`needs=None` 依赖全部前序（仍串行）；依赖计数 + 就绪队列 O(N+E) |
| 有界在途 | 最多 `max_workers` 个在跑；失败/WAITING 后停止提交新步骤，只等在跑任务收尾并记录已完成 |
| 背压 | Go `jobs` channel（容量 1024）满时**阻塞提交**等 worker 腾位，不返回“队列已满”错误；`Runner.max_workers` 可以远大于 Go 池（压力测试：1300 作业 × Go 4 workers / `max_workers=1500` 全部完成） |
| key | 与并行模式相同公式；job 步骤额外把规范化 `job` 规格放进 key——改 N/size/rounds 会重跑；同规格幂等复跑直接跳过（Go/C++ 零调用；实测 8 步复跑 0 次提交） |
| 顺序 ↔ 并行 | 同为混血调度时 `max_workers=1` 与 `>1` 的 key 一致，可互相续跑（测试覆盖） |
| 重试 / 降级 / 退避（v0.6.0） | Go 返回 `ok=false`（C++ 非零退出、超时、参数错误等）按 `retries` 重新提交；`retry_delay/backoff/max_delay/jitter` 控制退避：job 失败后在 `delayed_go` 里等定时器（仍占在途名额，失败/WAITING 后不再提交），trace 的 retry 记录 `delay`；仍失败走 `fallback(payload)`；没有则 `failed`。`attempts` 记录总尝试次数；fallback 的 `source="fallback"` |
| 每步超时（v0.6.0） | `Step(timeout=秒)`：`cpp` 按 `spec.timeout_ms` 由 Go 杀子进程；`go` hash 通过 `context` 每 65536 次迭代检查中断；`sleep` 到点取消；覆盖调度器默认 `job_timeout_ms`。Python 步骤为软超时（daemon 线程无法强杀）。超时按 retries → fallback → failed 处理 |
| version（v0.6.0） | `Step(version=...)` 非 None 时进入 key（job 步骤同时含 job 规格）；改 version 让幂等与缓存失效；默认 None 保持旧 key |
| WAITING / approve | job 作业本身不返回 WAITING（结果是确定性数据）；Python 步骤的 WAITING 语义不变：批准前不提交依赖它的作业，`approve()` 后已完成步骤跳过、只补跑等待/未跑步骤 |
| 缓存 | `Step(..., cache=True)` + `Runner(cache_dir=...)`：job 步骤按含 job 规格的 key 跨 workdir 命中；命中 `tokens=0, source="cache"`；fallback 不缓存 |
| 结果来源 | 成功 job 的 `StepResult.source = "hybrid:cpp" / "hybrid:go" / "hybrid:sleep"`；`data` 是 C++/Go 输出 JSON 解析后的对象 |
| 失败事件 | C++ 非零退出：Go 把 stderr 尾部放进 `error`，`exit_code` 为退出码；超时（`Step.timeout` 优先，否则调度器 `job_timeout_ms`，默认 10 分钟）：`cpp` 杀子进程、`go` 计算中断、`sleep` 取消，均返回失败 |
| 故障 | Go 进程意外退出/协议坏行：在途 job 记为失败、停止提交，等在跑 Python 步骤收尾后任务 `failed`；错误信息带 Go stderr 尾部 |

### key 与顺序模式的差异说明

只有 **job 步骤**的 key 多了 `job` 字段（v0.6.0 起 `Step.version` 非 None 时所有步骤 key 都多一个 `version` 字段）；默认（无 version、纯 Python）的 key 与旧版完全一致。因此纯 Python 步骤可以在普通并行模式与混血模式之间共享已完成结果；含 job 步骤的任务需带 `scheduler` 运行（否则 Runner 初始化直接报错），不支持“无 scheduler 的顺序模式”续跑 job 步骤。

## 五、协议（JSON Lines）

Python → Go（stdin）：

```json
{"op":"ping"}
{"op":"submit","id":"p1","kind":"cpp","spec":{"bin":"D:\\...\\cpu_worker.exe","args":["primes","2000000"],"timeout_ms":600000}}
{"op":"submit","id":"h1","kind":"go","spec":{"op":"hash","size":5000000,"rounds":4}}
{"op":"submit","id":"s1","kind":"sleep","spec":{"ms":100}}
{"op":"shutdown"}
```

Go → Python（stdout，只有这些 JSON 行）：

```json
{"op":"pong","workers":4}
{"op":"result","id":"p1","ok":true,"kind":"cpp","output":"{\"mode\":\"primes\",...}","error":"","exit_code":0,"elapsed_ms":72}
{"op":"result","id":"h1","ok":true,"kind":"go","output":"{\"op\":\"hash\",...}","error":"","exit_code":0,"elapsed_ms":33}
```

- 启动后 Python 先 `ping` 等 `pong`（默认 10s 超时，失败时返回 stderr 尾部）。
- 每个 `submit` 恰好对应一个 `result`（即使失败）；Go worker 完成即写，不保证顺序。
- `submit` 在 Go 侧是阻塞背压：`jobs` 队列（容量 1024）满时，读 stdin 的 goroutine 等 worker 腾出位置再继续；不会丢作业、不会报“队列已满”。Python 侧由 pump 线程持续读 stdout，因此不会死锁。
- Go 自己的日志只写 stderr；Python 侧保留最近 200 行用于报错（`stderr_tail()`）。
- 结果里的 `output` 是 C++/Go worker 打印的一行 JSON 字符串；Python 解析后作为 `StepResult.data`；不是合法 JSON 会按失败处理并走重试/降级。

## 六、安全边界

- **不接受任意命令**：job 规格是白名单结构，C++ 的可执行文件由 `GoScheduler(cpp_bin=...)` 显式指定；`args` 由 Python 用已校验整数拼出（`primes <N>` / `hash <size> <rounds>`），不接受调用方传 argv。
- **不走 shell**：Go 用 `exec.CommandContext` 直接执行绝对路径文件，Windows/POSIX 都不经过 `cmd/sh`；避免命令注入和通配符展开。
- **超时杀进程**：`exec.CommandContext` 带 `job_timeout_ms`（默认 600000ms）；超时会杀掉 C++ 子进程并返回失败。
- **worker 输出上限（v0.5.2）**：C++ stdout 最多缓冲 **1MiB**、stderr **64KiB**；超出时仍读走丢弃（避免子进程阻塞）并返回 `ok=false`。旧实现无上限：64MiB stdout 洪泛使 Go 峰值 RSS 达 457.6MB / Python 152.2MB；新实现 0.17s 拦截、Go 峰值 11.4MB。
- **分发时重新校验（v0.5.2）**：`Step.job` 是可变 dict，`job_to_wire` 每次提交前重新 `normalize_job`，多余字段丢弃、非法值拒绝；不信任“构造时已校验”。
- **坏编码容错（v0.5.3）**：journal/events/cache 逐行二进制读取后单行 UTF-8 decode，非法行只跳过该行（不会整份状态丢失或抛 `UnicodeDecodeError`）；步骤名/needs/task_id/context 含未配对代理项在 Runner 初始化即 `ValueError`。
- **POSIX 锁边界（v0.5.4 实测）**：`flock` 跟随 inode，删除 `.lock` 再新建可绕过单写者锁（Linux CI 有测试验证）；Windows 打开中的 `.lock` 无法删除。锁只防误并发，不是跨用户安全边界，依赖 workdir ACL。
- **仅本机单客户端**：stdin/stdout 管道，不监听端口；不暴露给网络。
- 注意：`GoScheduler` 会信任你给的 `cpp_bin`（它是程序路径，不是用户输入）；不要把 job 规格直接暴露给不可信用户。
- **明确信任边界**：`workdir` 的状态/审批/journal/缓存没有签名/MAC——有目录写权限者可伪造 `approve()` 或预置硬链接让 journal 追加写穿其他文件；`GoScheduler.submit()`/Go stdin 是低层执行原语（任意绝对路径 bin + args），白名单只在 `Step(job=...)` 路径生效；worker 以当前用户权限运行、继承环境变量、无 OS 沙箱。完整威胁模型、PoC 与建议见 `docs/security.md`。

## 七、实测（2026-12-31，Windows，16 核，g++ 16.2.0 -O3，Go 1.23.4）

`python benchmarks/hybrid_bench.py --repeat 3`（中位数，产物已构建）：

| 场景 | 纯 Python 顺序调 C++ | Python 线程池调 C++ | 混血（Go workers=N） | 混血 vs 顺序 |
|---|---:|---:|---:|---:|
| C++ primes 40M × 4 | 0.647s | 0.334s | **0.423s**（4 workers） | **1.53×** |
| C++ hash 10M×10 × 8 | 0.852s | 0.124s | **0.203s**（8 workers） | **4.20×** |
| Go 原生 hash 10M×10 × 8 | —（C++ 单跑 0.105s/个） | — | workers 1/2/4/8 = 0.817 / 0.447 / 0.258 / **0.167s** | Go 池自身 4.9×（8 worker vs 1） |
| 混合 DAG：plan → 4 C++ primes(20M) + 4 Go hash → join | — | — | **0.196s** | — |
| 幂等复跑（8 步已完成任务） | — | — | **0.072s**，Go 提交 **0** 次 | 零执行 |
| 编排开销：200 个 Go sleep(0) vs 200 个 Python 空步骤 | — | — | 0.101s（**0.50ms/个**） vs 0.029s（0.14ms/个） | 协议+调度约 0.36ms/个额外开销 |
| `examples/hybrid_demo.py` 端到端 | — | — | 0.136s，`total_primes=997408`，C++/Go hash 都是 `f64cb7694993ff25` | 复跑 0.058s / 0 提交 |

**诚实结论**：

1. **C++ 的 CPU 并行确实提速**：primes 的 4 并发约 1.5×（素数筛更吃内存带宽/缓存，扩展一般）；hash 的 8 并发约 4.2×（更接近线性）。
2. **Go 原生计算在池内扩展良好**：8 个 hash 作业从 1 worker 到 8 workers 0.817 → 0.167s（4.9×），结果与 C++ 版逐位一致。
3. **纯“Python 调 C++ 子进程”场景，混血没有比 Python 线程池更快**：Python 线程池 0.124s vs 混血 0.203s（hash 8 作业）——Go 进程启动（约 40–60ms）+ 多一跳管道/协议带来额外开销。混血的价值在于 **统一并发池 + Go 原生计算 + C++ 重活 + Python 状态/幂等/审批** 的分工，而不是替代 Python 线程调子进程。
4. **幂等/恢复仍是 taskflow 的强项**：已完成任务的复跑只读状态、不调 Go/C++（0.07s，0 提交）；失败/重试/降级/WAITING/缓存都有测试覆盖。

崩溃/恢复实测（同一台机器）：

| 场景 | 结果 |
|---|---|
| 任务跑到 0.55s 时 kill Python 进程（12 个 Go sleep(0.25s) 作业，workers=4） | 磁盘已有 4 步结果（state=running）；重新运行后 `done`、12 步齐全，只提交剩余 8 个作业（4 个已完成跳过） |
| 跑到一半 kill Go 调度器进程（8 个 sleep(0.5s) 作业，workers=4） | `Runner.run()` 0.20s 内返回 `failed`（`error="Go 调度器意外退出：进程已退出（returncode=…）"`），不挂起；在跑 Python 步骤仍会收尾 |

复现：

```bash
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
python examples\hybrid_demo.py
python benchmarks\hybrid_bench.py --repeat 3
python benchmarks\hybrid_stress.py --out docs\hybrid_stress_results.json
python benchmarks\hybrid_security_probe.py --out docs\hybrid_security_results.json
python -m pytest tests -q          # Linux 85 passed；Windows 84 passed + 1 skipped（POSIX 锁边界）；缺 g++/go 时混血/安全 skip
```

Linux CI（`ubuntu-latest`）已验证（run `52812398021`，commit `4144da4`）：Go 单测（`-race`，6 个 Test + 2 Fuzz）+ 两个 fuzz target（各 5s）、随机 race 浸泡（480 作业，0 DATA RACE）、C++ ASan/UBSan 236 例参数 fuzz、全量 85 测试、GLIBCXX 加固构建 236 例 fuzz + 23 测试；详见 `docs/security.md` 第 9/10 节。

持续浸泡（v0.5.6，本地 16 核，`benchmarks/hybrid_soak.py`）：20 分钟主浸泡 **10,502 周期 / 211,508 步 / 168,048 外部作业 / 0 失败**（1,500 个 WAITING+approve、10,497 次缓存命中、4/4 次 kill Go 恢复；Go RSS 6.3→峰值 19.8→末 18.1MB、Py 24.1→25.6MB、线程 4–7）；3 分钟 chaos 专项 **32/32 次 kill Go 恢复**、0 失败。详见 `docs/security.md` 第 11 节、`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。20 分钟长跑不放进每次 push 的 CI（CI 保留短 race 浸泡做快速回归）。

本地极限基准（v0.6.0，`benchmarks/local_extreme.py`，`fsync=False`）：10 万独立步 4.685s（21,347 steps/s）、2 万步并行 1.364s、5 千链 0.232s、20×50 DAG 0.118s、100×1MB 结果 0.807s、2 万 Go sleep(0) 作业 2.452s（8,156 jobs/s，Go RSS 6.9→12.4MB）、1,000 C++ hash 作业 2.828s（353.6 jobs/s，Go RSS 6.6→22.3MB）；详见 `docs/performance.md` 五·十、`docs/local_extreme_results.json`。

## 八、压力测试（2026-12-31，v0.5.1）

命令：`python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`（结果 JSON 已入库；每轮场景自建临时 workdir 并清理，Windows 16 核，已构建 `hybrid/bin/`）。每项都断言：状态、步骤数、提交数、journal 行数、哈希正确、pump 线程/事件队列归零、无残留子进程。

| 场景 | 结果 |
|---|---|
| 吞吐：2000 × Go sleep(0)，workers 4/8/16/32/64 | 0.308 / 0.312 / 0.291 / 0.324 / 0.306s（6.2k–6.9k jobs/s）；journal 均 2000 行，q=0、pump=0，Go RSS 6.3→8.4~9.2MB |
| 吞吐：10000 × Go sleep(0)，workers=64 | **1.263s（7,916 jobs/s）**；journal 10000 行；Go RSS 6.9→12.7MB |
| CPU 饱和：200 × C++ hash(5M×5)，workers 8/16/32 | 1.288 / 1.143 / 1.016s（155 / 175 / 197 jobs/s；3.9 / 4.4 / 4.9 GB FNV/s）；200 个 hash 全部 = `746ea2f6011bf625`；Go RSS ≤17MB。短作业受子进程启动开销限制（每个仅约 25M 字节运算） |
| 长作业：16 × C++ hash(50M×10)，workers=8 | **1.098s**；16 个 hash 全部 = `71ec72cd48b2b325`；Go RSS 6.3→11.7MB（同样 8 worker，长作业更接近线性） |
| 大 DAG：plan → 500 × Go sleep(2ms) → join，workers=32 | 首次 **0.171s**，提交 500；只改 1 个作业规格后重跑 **0.081s**，仅重新提交 **1** 个、join 重算第 2 次；journal 502 行 |
| 混合 DAG：6 Python(50ms) + 300 Go sleep(2ms) + 100 C++ hash(0.5M×5) → join，workers=32 | **0.418s**；407 步、提交 400；join 的 prior 406 项、100 个 hash 全对且等于 `746ea2f6011bf625`；journal 407 行 |
| 超时风暴：24 × C++ primes(80M)，`job_timeout_ms=40`，workers=8，retries=0 | 首次 0.152s 返回 `failed`，只提交 8 个（有界），error=`p00: cpp 超时（40ms）`；0.4s 后残留 cpu_worker = **0**。换正常超时恢复：4.325s、`done`、重新提交 24 个、24 步齐全、journal 24 行 |
| 调度器复用：同一 GoScheduler 跑 100 轮 × 100 个 sleep(0)，workers=16 | 提交 10000；每轮中位 90.86ms（首 85.38 / 末 79.71）；Go RSS 7.0→12.1MB（约 1 万作业后稳定在 12MB 左右；另测 200 轮/2 万作业 11.9–12.4MB，无泄漏）；线程：基线 1 → 运行中 3（2 个 Go 读线程）→ close 后 1；每轮 q=0、pump=0 |
| kill Go 中途：16 workers + 64 个 C++ hash(50M×10) 长作业 | Runner 0.28s 内返回 `failed`（`Go 调度器意外退出：进程已退出`），不挂起；强杀时在跑的 **16** 个 C++ 子进程成为孤儿但自然跑完，1.5s 后残留 0。已知边界：强杀 Go 不会自动回收在跑的 C++ 子进程 |
| 超额提交 / 背压：Go workers=4，Runner `max_workers=1500`，1300 × sleep(2ms) | **0.834s**、`done`、1300 步全在、提交 1300、journal 1300；q=0、pump=0 |

**压力测试发现并修掉的问题（v0.5.1）**：

- 旧实现：Go 的 `jobs` channel（容量 1024）满时，`submit` 立刻返回 `ok=false, error="提交队列已满"`，TaskFlow 会把它当成作业失败。当 `Runner.max_workers` 远大于 Go 池时（例如 `max_workers=1500`、Go `workers=4`、连续 1300 个作业），会稳定触发。
- A/B 实测（同一台机器、同一批作业）：旧 Go 二进制 `1300 × sleep(1ms) / workers=1 / max_workers=1500` 在约 `b1035` 处 `failed`（`提交队列已满`），`1300 × sleep(2ms) / workers=4 / max_workers=1500` 在约 `b1056` 处 `failed`；新实现（阻塞背压）两场景分别在 1.85s / 0.83s 全部 `done`。
- 新增回归测试 `test_hybrid_backpressure_when_max_workers_exceeds_pool`（1200 作业、Go 1 worker、`max_workers=1500`），测试总数 67 → **68**。
- 其余压力场景未发现新缺陷；仍保留的边界是“强杀 Go 时在跑 C++ 子进程会自然跑完（孤儿，不会自动回收）”。

## 九、边界（明确没做 / 仍限制）

- **单机**：不做多机/分布式，不监听端口；Go 池与 Python Runner 在同一台机器。
- **生命周期**：`GoScheduler` 是你创建/关闭的（常驻到 `close()`）；Runner 不会帮你启动 Go 或管理它；一个 scheduler 同时只服务一个 Runner；任务之间的 Go 进程复用目前靠调用方自己保持 `with` 块。
- **Python 步骤仍是 Python**：CPU 密集的 Python 步骤受 GIL 限制；要并行 CPU 重活就用 `job` 步骤交给 C++/Go（或自己起子进程）。
- **job 规格受限**：只支持 primes/hash/sleep 三种内置类型；需要别的 C++ 计算时在 `cpu_worker.cpp` 加模式并在 `normalize_job`/`job_to_wire` 加白名单，不是通用“任意命令/任意程序”执行器。
- **结果大小**：C++/Go 输出走管道整行传输并进 journal；大产物仍应只回传路径/ID，不要把 GB 级数据塞进 `StepResult.data`。
- **超时**：只约束 Go 侧的 C++ 子进程（`job_timeout_ms`）；Python 步骤自身仍不做单步超时（交给 fn 内部/外部 client）。
- **强制杀 Go 进程**：正常 `shutdown` 会等在跑作业结束；若 Go 被外部强杀，正在执行的 C++ 子进程可能继续跑到自然结束（变成孤儿进程），不会自动回收；Python 侧会按“Go 调度器意外退出”把在途作业记为失败，由下次 `run()` 重试。
- **C++ 平台**：本机用 MSYS2 ucrt64 g++ 构建验证；产物不入库；其它平台需自行用 `hybrid/build.sh` 构建（Linux/macOS 预期可用，未在本机验证）。
- **协议稳定性**：JSON Lines 是内部协议，没有版本协商；Python 与 Go 二进制应一起更新。
- **依赖**：Python 侧仍纯标准库；但使用混血功能需要本机有 Go 与 C++ 工具链来构建组件（只在构建时需要，运行只需要二进制）。

## 十、文件清单

```
hybrid/go_scheduler/main.go   Go 并发执行池（-workers；ping/submit/shutdown；cpp/go/sleep）
hybrid/go_scheduler/go.mod
hybrid/cpp/cpu_worker.cpp     C++ CPU worker（primes / hash；stdout 一行确定性 JSON）
hybrid/build.ps1 / build.sh   构建脚本（产物 hybrid/bin/，gitignore）
src/taskflow/hybrid.py        GoScheduler / normalize_job / job_to_wire（约 333 行；v0.5.2 分发时重新 normalize；v0.5.4 解析 cpp_bin 绝对路径；v0.6.0 支持每步 timeout_ms）
src/taskflow/runner.py        Step(job=...) + Runner(scheduler=...)：_run_hybrid_locked 调度（约 1,156 行）
examples/hybrid_demo.py       端到端演示
benchmarks/hybrid_bench.py    对比基准
benchmarks/hybrid_stress.py   压力测试（吞吐/CPU 饱和/大 DAG/超时风暴/长作业/复用泄漏/kill Go/背压）
docs/hybrid_stress_results.json  最近一次压力测试结果（可复现）
benchmarks/hybrid_security_probe.py 安全探针（输出洪泛内存 + 信任边界 PoC）
benchmarks/hybrid_race_check.py     Go race detector 并发检查（140 作业）
benchmarks/hybrid_cpp_fuzz.py       C++ 参数 fuzz（36 边界 + 200 随机；可配合 ASan/UBSan）
hybrid/go_scheduler/main_test.go    Go 单测（6 个）+ Fuzz（2 个）
benchmarks/hybrid_soak.py           持续浸泡（混合 DAG/重试/审批/缓存/chaos/资源采样）
benchmarks/local_extreme.py         本地极限基准（10 万步/深链/宽 DAG/大结果/混血高吞吐）
docs/local_extreme_results.json     本地极限基准结果
docs/hybrid_soak_results.json       20 分钟主浸泡结果
docs/hybrid_soak_chaos_results.json 3 分钟高频 chaos 专项结果
docs/hybrid_security_results.json   最近一次安全探针结果
docs/security.md              安全测试报告（威胁模型/测试矩阵/已修/残余风险）
tests/test_hybrid.py          13 条混血用例
tests/test_hybrid_security.py 11 条安全回归
tests/test_local_extreme.py   6 条本地增强用例（超时/退避/version）
```
