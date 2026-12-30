# 固定内置并发执行：Go 原生池 + Python 保底（primes/hash/sleep）

> 2026-12-31 · 分支 `feat/hybrid-go-cpp`（基于 `feat/parallel-dag` v0.4.1，当前版本 v0.8.0）
>
> v0.7.0 起：**不做插件式扩展、不用 C++ 子进程/外部 worker**；CPU 计算全部在 Go 内固定实现（`primes` 埃氏筛、`hash` FNV-1a 64、`sleep`）。Python 负责编排/状态/审批/缓存，Go 负责并发与计算，只有两层。没有 Go 二进制/工具链时：固定内置计算改由纯 Python `PyScheduler` 执行（同 kind/校验/输出/超时；受 GIL 限制，慢）；`Runner` 未传 scheduler 时自动使用它，`open_scheduler()` 在 Go 缺失/启动失败时自动回退。

![taskflow 架构](hybrid_architecture.png)

## 一、分工

```
┌──────────────────────── Python（taskflow Runner）────────────────────────┐
│ DAG 依赖（Step(needs)）· key（step+ctx+needs+job+version）· journal        │
│ state.json · 缓存（含上限淘汰）· WAITING/approve · 重试/退避/降级 · 超时   │
└───────────────┬──────────────────────────────────────────────────────────┘
                │ JSON Lines（stdin/stdout，一行一条；stderr 只留日志）
┌───────────────▼──────────────── Go（go_scheduler 常驻进程）───────────────┐
│ worker 池（-workers N）· 阻塞提交（背压）· 按 id 回 result                │
│ 固定内置计算（无插件/无 exec/无 C++）：                                   │
│   primes：埃氏筛（奇数位图），context 可取消                               │
│   hash  ：FNV-1a 64（字节模式 (i*31+7)&0xff），每 65536 次迭代检查 context │
│   sleep ：可取消的定时等待                                                │
└───────────────────────────────────────────────────────────────────────────┘
```

没有 Go 时：Python 侧 `PyScheduler`（`src/taskflow/py_scheduler.py`）用纯 Python 执行同样三种固定内置操作（同校验/同输出/同超时；`workers` 个线程 + 协作 deadline 检查；受 GIL 限制，定位保底、不是性能路径）。

## 二、目录与构建

```
hybrid/go_scheduler/main.go       Go 并发池 + 固定内置 primes/hash/sleep
hybrid/go_scheduler/main_test.go  5 个单测 + 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/build.ps1 / build.sh       只构建 Go（产物 hybrid/bin/，不入库）
src/taskflow/hybrid.py            GoScheduler / open_scheduler / normalize_job / job_to_wire
src/taskflow/py_scheduler.py      PyScheduler（纯 Python 保底：primes/hash/sleep + 线程池 + 协作超时）
src/taskflow/runner.py            Step(job/timeout/retry_*/version) + Runner(scheduler) 调度
tests/test_hybrid.py              13 条 Go 并发/缓存/审批/幂等用例
tests/test_hybrid_security.py     9 条安全回归（Windows 上 POSIX 锁边界 1 条 skip）
tests/test_local_extreme.py       6 条本地增强用例（超时/退避/version）
tests/test_py_fallback.py         8 条 Python 保底用例（输出/自动回退/并发/校验/超时/对拍）
```

构建（只需要 Go；本机实测 Go 1.23.4）：

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
```

```bash
sh hybrid/build.sh
```

只做 Python 步骤时不需要 Go；没有 `g++` 依赖，也没有任何外部可执行文件配置。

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
    Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 3000000}),
    Step("h1", None, needs=["plan"], job={"kind": "hash", "size": 5000000, "rounds": 4}),
    Step("merge", merge, needs=["p1", "p2", "h1"]),
]

with GoScheduler("hybrid/bin/go_scheduler.exe", workers=4) as sched:
    r = Runner(steps, workdir="runs/go-1", scheduler=sched, max_workers=4)
    st = r.run()
    print(st.status, r.result_of("merge"))
```

- 普通步骤仍是 `Step(name, fn, ...)`；Go 步骤是 `Step(name, None, job={...}, needs=[...])`，`fn` 与 `job` 不能同时给。
- 传 `scheduler=GoScheduler(...)` 用 Go 池（`max_workers` 省略时默认取 `scheduler.workers`）；**不传 scheduler 也能跑**：`Runner` 自动用 `PyScheduler` 保底（`workers=max_workers`，默认 1）。
- `open_scheduler(go_bin="hybrid/bin/go_scheduler.exe", workers=4)`：Go 二进制可用就用 Go，缺失/启动失败自动回退 Python（`sched.backend` 为 `"go"`/`"python"`，回退时 `sched.fallback_reason` 说明原因；`python_fallback=False` 则不回退）；也可以直接 `PyScheduler(workers=4)`。
- `GoScheduler`/`PyScheduler` 生命周期由调用方管理（`with` 或 `close()`），Runner 不会关闭外部传入的 scheduler；同一 scheduler 同一时刻只给一个 Runner 用。
- `examples/hybrid_demo.py` 是完整可跑示例（产物在 `runs/hybrid-demo/`，gitignore）。

### 固定内置 job 规格（白名单 + 整数范围校验）

| job | 含义 | 范围 / 输出 |
|---|---|---|
| `{"kind": "primes", "n": N}` | Go 埃氏筛（只存奇数位图；2 单独计数） | `2 ≤ N ≤ 200,000,000`；`{"mode":"primes","n":N,"count":C,"sum":S}` |
| `{"kind": "hash", "size": S, "rounds": R}` | Go FNV-1a 64，字节模式 `(i*31+7)&0xff` | `1 ≤ S ≤ 50,000,000`、`1 ≤ R ≤ 100,000`；`{"mode":"hash","size":S,"rounds":R,"hash":"…","bytes":S*R}` |
| `{"kind": "sleep", "ms": M}` | Go 侧可取消 sleep（并发/调度测试） | `0 ≤ M ≤ 3,600,000`；`{"mode":"sleep","ms":M}` |

`normalize_job()` 只保留白名单字段（例如 `bin`/`args`/`cmd`/`shell`/`argv` 全部丢弃），不支持的 kind 初始化即 `ValueError`；`job_to_wire()` 在每次分发前**重新校验**（`Step.job` 是可变 dict，不信任“构造时已校验”）。没有插件/外部 worker 接口：需要别的算法就改 Go 源码并重新构建，不存在“传任意命令/二进制”的入口。

### Python 保底执行（PyScheduler）

- **何时走 Python**：`Runner` 未传 `scheduler`（自动）；显式 `PyScheduler(workers=4)`；`open_scheduler(go_bin=...)` 在 Go 二进制缺失/启动失败时自动回退（`backend="python"`，`fallback_reason` 记录原因）。
- **语义一致**：同一 `normalize_job` 校验/范围/确定性输出 JSON/错误文案（`primes 参数越界…`、`hash 超时（Nms）` 等）；事件形状与 Go 协议相同；`jobs` 队列容量 1024、满时阻塞提交（背压）；`workers` 个 daemon 线程消费。
- **来源与续跑**：成功 job 的 `source=` Go 为 `hybrid:<kind>`、Python 保底为 `python:<kind>`；key 不含 source，所以同一 workdir 可在 Go 与 Python 之间互相续跑/命中缓存。
- **超时**：`primes` 在筛法外循环与每 1M 计数检查 deadline；`hash` 每 64KiB 字节块检查；`sleep` 到点取消；到点返回 `<kind> 超时（Nms）`，随后走 retries → fallback → failed。
- **性能边界**（本机 16 核，单作业）：primes 1M Go 0.084s / Py 0.110s；hash 1M×2 0.087 / 0.237s；primes 40M 0.125 / 1.378s；hash 10M×10 0.164 / 8.137s；4 × hash 10M×10（workers=4）0.163 / 32.913s（GIL 串行化）；200 × sleep(0)（workers=8）0.102 / 0.091s。保底用于可用性，重活请用 Go 池。
- **边界**：PyScheduler 在进程内执行、没有子进程/协议 IO，所以没有 Go 被 kill 的 eof 场景；内部错误以 `ok=false` 返回；`close()` 等队列跑完（daemon 线程，超时后收尾）。

## 四、调度语义

| 项 | 行为 |
|---|---|
| 并发上限 | Python 步骤 + Go 作业合计 ≤ `max_workers`；Go 池自身容量 `GoScheduler(workers=N)`（默认 CPU 核数） |
| 依赖 | `Step(needs)`：就绪才提交；`needs=[]` 无依赖、`needs=None` 依赖全部前序（仍串行）；依赖计数 + 就绪队列 O(N+E) |
| 有界在途 | 最多 `max_workers` 个在跑；失败/WAITING 后停止提交新步骤，只等在跑任务收尾并记录已完成 |
| 背压 | Go `jobs` channel（容量 1024）满时**阻塞提交**等 worker 腾位，不返回“队列已满”；`Runner.max_workers` 可远大于 Go 池（1300 作业 × 4 workers / `max_workers=1500` 全部完成） |
| key | 与并行模式相同公式；job 步骤把规范化 `job` 规格放进 key（改 N/size/rounds 会重跑）；`Step.version` 非 None 时也进 key；同规格幂等复跑直接跳过（Go 零提交） |
| 顺序 ↔ 并行 | `max_workers=1` 与 `>1` 的 Go 调度 key 一致，可互相续跑（测试覆盖） |
| 重试 / 退避 / 降级 | 参数错误/超时/坏输出按 `retries` 重新提交；`retry_delay/backoff/max_delay/jitter` 控制退避（job 失败后在 `delayed_go` 等定时器，仍占在途名额，失败/WAITING 后不再提交）；trace retry 记录 `delay`；仍失败走 `fallback(payload)` → 否则 `failed` |
| 每步超时 | `Step(timeout=秒)` → `spec.timeout_ms` 覆盖调度器 `job_timeout_ms`：`primes` 筛法检查 context、`hash` 每 65536 次迭代检查、`sleep` 到点取消；错误如 `primes 超时（40ms）`/`hash 超时（50ms）`/`sleep 超时（60ms）`。Python 步骤是软超时（daemon 线程无法强杀） |
| WAITING / approve | Go 作业不返回 WAITING；Python 步骤 WAITING 时批准前不提交依赖它的作业；`approve()` 后已完成跳过、只补跑等待/未跑步骤 |
| 缓存 | `Step(cache=True)` + `Runner(cache_dir=...)`：job 步骤按含 job 规格的 key 跨 workdir 命中；命中 `tokens=0, source="cache"`；fallback 不缓存 |
| 结果来源 | 成功 job 的 `StepResult.source`：Go 池为 `hybrid:primes/hash/sleep`，Python 保底为 `python:primes/hash/sleep`；`data` 是输出 JSON 解析后的对象 |
| 故障 | Go 进程意外退出/协议坏行：在途 job 记为失败、停止提交，等在跑 Python 步骤收尾后任务 `failed`；新 Go 调度器 + 同 workdir 重跑可恢复 |

### key 与顺序模式的差异

只有 job 步骤的 key 多了 `job` 字段；`Step.version` 非 None 时所有步骤 key 多一个 `version` 字段；默认（无 version、纯 Python）的 key 与旧版一致。含 job 步骤的任务可不带 `scheduler`（自动 `PyScheduler` 保底）或带 `GoScheduler`；两者 key 一致，可互相续跑/共享缓存；纯 Python 步骤可在普通并行与 job 执行模式间共享已完成结果。

## 五、协议（JSON Lines）

Python → Go（stdin）：

```json
{"op":"ping"}
{"op":"submit","id":"p1","kind":"primes","spec":{"n":2000000,"timeout_ms":600000}}
{"op":"submit","id":"h1","kind":"hash","spec":{"size":5000000,"rounds":4,"timeout_ms":600000}}
{"op":"submit","id":"s1","kind":"sleep","spec":{"ms":100,"timeout_ms":600000}}
{"op":"shutdown"}
```

Go → Python（stdout，只有这些 JSON 行）：

```json
{"op":"pong","workers":4}
{"op":"result","id":"p1","ok":true,"kind":"primes","output":"{\"mode\":\"primes\",...}","error":"","exit_code":0,"elapsed_ms":72}
```

- 启动后 Python 先 `ping` 等 `pong`（默认 10s 超时，失败时返回 stderr 尾部）。
- 每个 `submit` 恰好对应一个 `result`（即使失败）；Go worker 完成即写，不保证顺序。
- `submit` 是阻塞背压：`jobs` 队列满时等 worker 腾位再继续读 stdin，不丢作业、不报“队列满”。
- Go 日志只写 stderr；Python 保留最近 200 行用于报错（`stderr_tail()`）；结果 `output` 是 Go 打印的一行 JSON 字符串，不是合法 JSON 会按失败处理并走重试/降级。

## 六、安全边界

- **固定内置、无执行原语**：Go 不 `exec` 任何外部程序，不读取 `cpp_bin`/脚本/argv；job 规格是白名单结构 + 整数范围，Python 侧构造 spec（`n/size/rounds/ms/timeout_ms`），Go 侧再次校验。
- **分发再校验（保留）**：`job_to_wire` 每次 `normalize_job`，防运行期改写 `Step.job`；非法值 → 步骤失败，不提交 Go。
- **输出有界**：Go 输出是固定格式 JSON（固定几个 int/hex 字段），不存在外部 worker 海量 stdout/stderr 的风险，故无输出上限/子进程管理逻辑。
- **Python 步骤超时是软超时**：线程无法强杀，只用于避免卡死等待；副作用可能继续；硬超时应写成 Go job 或外部可取消调用。
- **受信边界（不修，文档化）**：workdir 的 `state.json`/journal/cache 无签名 → 有写权限者可伪造 approval/结果/缓存；`steps.jsonl` 预置硬链接会被追加写穿；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 有测试，Windows 无法删除）；`GoScheduler.submit()`/Go stdin 是低层提交原语（固定 kind 但可绕过 Python 范围校验），不要暴露给不可信输入；`Step.version` 是主动失效（不升 version 时改实现仍命中旧结果/缓存）；SHA-1 key 不是 MAC。Python 保底同理：只执行固定内置纯 Python 函数，无执行原语；低层 `PyScheduler.submit()` 坏 spec 回 `ok=false`。
- **仍可用的健壮性**：job 字段白名单（`bin/args/cmd/shell` 丢弃）、步骤名换行/引号/NUL/伪 shutdown 不注入协议、畸形 Go 协议只产生合法 JSON 错误、非 JSON 结果/协议错误/Go 提前退出 fail-closed、坏 UTF-8 行跳过、孤立 Unicode 代理项初始化即拒绝。完整报告见 `docs/security.md`。

## 七、实测（2026-12-31，本机 16 核 Windows / Python 3.12 / Go 1.23.4，`fsync=False`）

**Go 原生并发扩展**（`benchmarks/hybrid_bench.py --repeat 2`，中位数）：

| 场景 | 结果 |
|---|---|
| Go hash 10M×10 ×8，workers 1/2/4/8 | 0.813 / 0.448 / 0.260 / **0.184s**（4.4×；hash 全 = `e481fdedff14a325`） |
| Go primes 40M ×4，workers 1/2/4 | 0.312 / 0.194 / **0.131s**（2.38×；count 全 = 2433654） |
| 混合 DAG plan → 4 primes(20M) + 4 hash(10M×5) → join，workers=8 | **0.127s** |
| 幂等复跑 8 个 hash 作业 | **0.070s**，Go 提交 **0** 次 |
| 编排开销：200 Go sleep(0) vs 200 Python 空步骤 | 0.113s（0.57ms/个） vs 0.028s（0.14ms/个） |

**本地极限**（`benchmarks/local_extreme.py`）：10 万独立步 **4.535s（22,050 步/秒）**、2 万步并行 1.357s、5 千链 0.250s、20×50 DAG 0.123s、100×1MB 0.789s、2 万 Go sleep(0) 2.530s（7,904 jobs/s，Go RSS 6.9→14.0MB）、1,000 Go hash(200k×2) **0.223s（4,475 jobs/s，Go RSS 6.4→10.9MB）**。

**压力**（`benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`）：2000×sleep(0) workers 4–64 均 0.32–0.34s；10000×sleep(0) 64 workers 1.267s（7,893 jobs/s，Go RSS 6.9→14.2MB）；200×hash(5M×5) 8/16/32 workers 0.759/0.577/0.585s（6.6–8.7 GB FNV/s，Go RSS ≤9.3MB）；500 fan-out→join 0.142s（改 1 个规格仅重提 1 个）；超时风暴 24×primes(80M)/40ms 首次 0.129s failed 只提交 8 个、恢复 1.338s done 24；16×hash(50M×10) 1.189s；混合 DAG 407 步 0.141s；复用 100 轮 10000 作业 Go RSS 7.5→12.5MB 后稳定、线程 1→3→1；kill Go 0.256s failed、新调度器恢复 3.31s/64 步；超额提交 1300 作业/4 workers/`max_workers=1500` 0.843s done。

**持续浸泡**（`benchmarks/hybrid_soak.py`）：

| 浸泡 | 周期 / 步 / 提交 | 结果 |
|---|---|---|
| **8 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 1500，fsync-every 20） | 4,878 周期（normal 4,875 / waiting 696 / chaos 3）/ 98,232 步 / 78,060 个 Go 作业 | **0 失败**；kill Go 3/3 恢复；缓存命中 4,874；204.65 步/秒；周期 p50 78.3ms / p95 170.6ms / max 856.6ms / avg 95.8ms；Go RSS 6.3→12.3MB（峰 13.1）；Python 25.2→26.1MB；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 941 周期（normal 910 / waiting 157 / chaos 31）/ 18,729 步 / 15,180 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 909；155.85 步/秒；周期 p50 79.6ms / p95 232.6ms / max 868.6ms / avg 122.8ms；Go RSS 6.3→7.1MB（峰 10.7）；Python 24.3→25.0MB；线程 2–7 |

期望值对拍：`hash_small=4ce4713a407b2125`、`hash_big=58c16223072b1225`、`primes(1M)=78498`；恢复后补跑 12 步（约 0.85s）。结果 JSON：`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。

**Linux CI**：`ubuntu-latest`，Go vet、Go 单测（`-race`，5 Test + 2 Fuzz）、FuzzHash/FuzzPrimes 各 5s、随机 race 浸泡（3 轮×160 作业，0 DATA RACE）、全量 91 测试（含 `tests/test_py_fallback.py` 8 条）；失败行输出 annotations（见 `docs/security.md`）。不再有 C++/ASan 步骤（C++ 已移除）。

## 八、压力/浸泡脚本与复现

```bash
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1
python examples\hybrid_demo.py
python benchmarks\hybrid_bench.py --repeat 2
python benchmarks\hybrid_stress.py --out docs\hybrid_stress_results.json
python benchmarks\hybrid_security_probe.py --out docs\hybrid_security_results.json
python benchmarks\local_extreme.py --out docs\local_extreme_results.json
python benchmarks\hybrid_soak.py --minutes 8 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 1500 --fsync-every 20 --out docs\hybrid_soak_results.json
python benchmarks\hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs\hybrid_soak_chaos_results.json
python -m pytest tests -q          # Linux 91 passed；Windows 90 passed + 1 skipped（POSIX 锁边界）；缺 go 时需 Go 的用例 skip，Python 保底用例照跑
```

```bash
# Linux 上 race 检查
go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160 --seed 20261231
```

## 九、边界（明确不做）

- 不追求平台能力：无多用户/多租户/RBAC/UI/HTTP/跨机/高可用；Go 池单机、生命周期由调用方管理、同时只服务一个 Runner。
- **固定内置操作**：只有 `primes`/`hash`/`sleep`，没有插件/外部 worker/C++ 子进程；要扩展算法需改 Go 源码重新构建；没有任意命令/任意二进制入口。
- **Python 保底**：没有 Go 二进制/工具链时自动/显式 `PyScheduler`，同固定内置语义但受 GIL 限制（性能见七）；在进程内执行、无跨进程隔离；回退只影响执行引擎与 `source` 前缀（`python:*`），不影响 key/结果/恢复语义。
- 超时：Go job 硬超时（primes/hash/sleep 检查 context，无孤儿进程）；Python 保底 job 为协作 deadline（到点尽快返回，不是抢占式）；Python 步骤软超时（线程不能强杀）。
- 持久化：默认 `fsync=True` 掉电安全（较慢），`fsync=False` 快速档掉电可能丢尾部；单写者锁（`lock_timeout` 仅重试），POSIX 删除 `.lock` 可绕过；状态/缓存无签名；workdir 必须私有。
- 大结果内联 journal/内存（GB 级请存路径）；默认 `prior` 取全部前序（用 `needs` 限制）；10 万步 RSS 约 162MB（含 trace.rows）；超大步骤名（>8MB）会让 Go scanner 退出（fail-closed）。
- Python 侧仍纯标准库；Go 组件需 Go 1.21+ 构建（本机 1.23.4）；无 macOS 实测（Linux CI 覆盖）；8 分钟主 + 2 分钟 chaos 的 soak 不放进每次 push 的 CI（本地/夜间跑）；不装 Go 也能用（自动 Python 保底）。

## 十、文件清单

```
hybrid/go_scheduler/main.go       Go 并发池 + 固定内置 primes/hash/sleep（去掉了 C++/exec/cpp_bin）
hybrid/go_scheduler/main_test.go  5 个单测 + 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/go_scheduler/go.mod
hybrid/build.ps1 / build.sh       只构建 Go（产物 hybrid/bin/，gitignore）
src/taskflow/hybrid.py            GoScheduler / open_scheduler / normalize_job / job_to_wire（约 346 行）
src/taskflow/py_scheduler.py       PyScheduler（约 253 行；纯 Python 保底）
src/taskflow/runner.py            Step(job/timeout/retry_*/version) + 调度（约 1,158 行）
examples/hybrid_demo.py           Go 原生并发演示
benchmarks/hybrid_bench.py        Go hash/primes 扩展、混合 DAG、幂等、编排开销
benchmarks/hybrid_stress.py       压力（吞吐/CPU/大 DAG/超时风暴/长作业/复用/kill Go/背压）
benchmarks/hybrid_race_check.py   Go -race 随机并发浸泡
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
```
