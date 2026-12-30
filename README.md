# taskflow —— 通用 Agent 运行时（单机版）

> 把「多步任务 + 崩溃恢复 + 重试/退避 + 降级 + 人工确认 + 成本记账 + 轨迹」抽成 **零依赖的公共设施**。
> 约 2,450 行纯 Python（标准库）+ 可选 Go 并发组件（固定内置 `primes/hash/sleep`，无 C++/exec/插件；**没有 Go 时自动回退纯 Python 执行器**）；一个目录就是数据库，不依赖 Temporal / LangGraph / Redis / 数据库。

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

## 系统架构

![agent-taskflow 系统架构](docs/architecture.png)

> 5 层：调用方 → 对外 API → Runner 主循环 → 五个模块 → 落盘；底部是 5 态状态机与行为保证。
> 可编辑源：`docs/architecture.html`；Go 并发执行的分层/协议/安全/基准见 `docs/hybrid.md`。**本地优先、不追求平台能力**（不做多用户/多机/UI/RBAC）。

## 特性

- **纯标准库**：`cache.py / state.py / trace.py / hybrid.py / py_scheduler.py / runner.py`，约 2,450 行，无第三方依赖；Go 是可选的并发组件（需本机 Go 构建，无 C++ 工具链/子进程）；没有 Go 时 job 步骤自动走纯 Python 保底（结果/key 一致，CPU 重活慢得多）
- **状态机极小**：`pending → running → done / waiting / failed`，没有玄学
- **崩溃安全**：`state.json`（任务级小字段）原子写；每步结果追加进 `steps.jsonl` journal（一行 fsync，只追加不重写）；坏行/尾部半行跳过，坏 `state.json` 当作没有状态
- **幂等 / 实现版本**：同输入重跑已完成步骤直接跳过；输入变了自动重跑；`Step(version="v2")` 主动让幂等与缓存失效（不设则兼容旧 key）
- **重试 / 退避 / 降级**：`Step(..., retries=3, fallback=..., retry_delay=..., retry_backoff=..., retry_max_delay=..., retry_jitter=...)`；第 n 次失败等待 `min(max_delay, delay*backoff^(n-1))`，抖动 `1±j`；Python 步骤与 Go job 都生效
- **每步超时**：`Step(..., timeout=秒)`；Go job 由 Go 端硬超时（`primes` 筛法检查 context、`hash` 每 65536 次迭代检查、`sleep` 可取消；覆盖调度器默认 `job_timeout_ms`）；Python 步骤为软超时（daemon 线程 `join`，线程无法强杀，后台可能继续跑完）
- **人工确认**：步骤返回 `WAITING`；`approve(note)` 后从该步继续；批准只对当步生效（不传染后续/多关卡各自确认）
- **按需依赖（`Step(needs=[...])`）**：只把指定前序步骤结果放进 `payload["prior"]`；`needs=[]` 无依赖、`needs=None` 兼容旧行为（全部前序）；key 只依赖声明的 needs + context（以及可选的 `Step.version`）
- **单写者锁**：同一 workdir 同时只允许一个 Runner（OS 文件锁，进程崩溃自动释放）；`lock_timeout=0` 并发立即 `RuntimeError`，`>0` 最多等待这么久
- **单机并行 DAG（`max_workers=N`）**：`Step(needs=[...])` 表达依赖，就绪步骤用 `ThreadPoolExecutor` 并行；支持 fan-out / fan-in join；key 与顺序模式一致（可互相续跑）；journal/state 仍由主线程单写者落盘
- **Go 并发执行**：`Step(..., fn=None, job={"kind": "primes|hash|sleep", ...})`，Go 常驻 worker 池执行**固定内置**计算（Go 原生实现；没有 C++ 子进程、没有 `exec`、没有插件/外部 worker 配置）；有界在途、背压、超时、缓存、失败语义与 Python 步骤一致；**Python 保底**：没有 Go/不传 scheduler 时自动用 `PyScheduler`（同 kind/同校验/同输出/同超时，`source="python:…"`，受 GIL 限制），`open_scheduler(go_bin=...)` 在 Go 缺失/启动失败时自动回退。详见 `docs/hybrid.md`
- **成本内建**：`StepResult(tokens=..., cost_si=...)`；任务级 `total_tokens() / total_cost_si()`；金额用整数（1 元 = 100 万微元），避免浮点误差
- **缓存**：`Step(..., cache=True)` + `Runner(cache_dir=...)` 按 key 跨 workdir 命中（命中 `tokens=0, source="cache"`；默认关闭；fallback 不缓存）；`cache_max_entries=N` FIFO 淘汰 + 墓碑 + 自动/手动 `Cache.compact()`
- **轨迹**：`Trace` 写 JSONL；`RunStore.events()` 读事件流（`trim_events(keep_last=N)` 手动裁剪）
- **长链路线性写入**：增量指纹链 + 追加式 journal + 单次序列化 + 句柄复用 + DONE 自动 compact；1600 步 ×1KB 默认约 5s / `fsync=False` 快速档约 0.3s（旧版 39s）；800 步幂等复跑约 0.04s；旧任务（无 `key_scheme`）保持兼容

## 安装与构建

```bash
pip install -e .            # 仅 Python ≥ 3.9 标准库；开发/测试需 pytest
```

Go 并发组件（可选；想要 Go 原生性能时构建，只需要 Go；不构建/没有 Go 也能跑 `job` 步骤——自动走纯 Python 保底，见下文）：

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # 产物 hybrid/bin/go_scheduler.exe（gitignore）
```

```bash
sh hybrid/build.sh                                          # Linux / macOS / MSYS
```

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

## Go 并发模式（Python 编排 + Go 原生计算）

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

**固定内置操作**（白名单 + 整数范围校验，多余字段丢弃；没有插件式扩展）：

| job 规格 | 含义 | 范围 / 结果 |
|---|---|---|
| `{"kind": "primes", "n": N}` | Go 埃氏筛（奇数位图），`<= N` 的素数个数/总和 | `2 ≤ N ≤ 200,000,000`；`{"mode":"primes","n":N,"count":C,"sum":S}` |
| `{"kind": "hash", "size": S, "rounds": R}` | Go FNV-1a 64（字节模式 `(i*31+7)&0xff`） | `S ≤ 50,000,000`、`R ≤ 100,000`；`{"mode":"hash","size":S,"rounds":R,"hash":"…","bytes":S*R}` |
| `{"kind": "sleep", "ms": M}` | Go sleep（并发/调度测试） | `0 ≤ M ≤ 3,600,000`；`{"mode":"sleep","ms":M}` |

- 并发上限：Python 步骤 + Go 作业合计 ≤ `max_workers`；Go 池大小 `GoScheduler(workers=...)`；`GoScheduler` 由调用方管理生命周期、同一时刻只服务一个 Runner。
- key：job 步骤额外包含规范化后的 `job` 规格；改 N/size/rounds 会重跑；同规格幂等复跑零提交；`Step(version=...)` 也进 key。
- 失败/超时：Go 参数错误、计算超时（`primes/hash/sleep 超时（Nms）`）、坏输出 → 按 `retries`/退避重试 → `fallback` → `failed`；有界在途下失败后不再提交排队作业。
- 背压：Go `jobs` channel 满时阻塞提交，不丢作业/不报“队列满”；`max_workers` 可远大于 Go 池。
- 安全：固定内置操作不执行任何外部二进制/argv；job 只认 `kind/n/size/rounds/ms`，多余 `bin/args/cmd/shell` 丢弃；分发时重新规范化（防运行期改写 `Step.job`）；步骤名/协议畸形不会注入 Go 协议。
- Python 步骤 WAITING 前不提交依赖它的 Go 作业；`approve()` 后已完成跳过，只补跑剩余。

**Python 保底（没有 Go 也能跑 job 步骤）**：

- **自动保底**：`Runner(steps, workdir)` 不传 `scheduler` 时，遇到 job 步骤自动创建 `PyScheduler`（`workers = max_workers`，默认 1）；结果来源 `source="python:primes|hash|sleep"`。输出 JSON、key、幂等、缓存、审批、重试/退避/超时/降级语义与 Go 一致（同一 workdir 可在 Go 与 Python 之间互相续跑）。
- **显式选择**：`PyScheduler(workers=4)` 直接走 Python；`open_scheduler(go_bin="hybrid/bin/go_scheduler.exe", workers=4)`：Go 二进制可用就用 Go，缺失/启动失败自动退回 Python（`sched.backend` 为 `"go"`/`"python"`，回退时 `sched.fallback_reason` 给出原因；`python_fallback=False` 则直接抛错）。
- **性能边界**：纯 Python 线程受 GIL 限制，只适合保底与小作业。实测单作业 `hash 10M×10`：Go 0.164s vs Python 8.14s（约 49×）；4 个并行：Go 0.163s vs Python 32.9s（约 202×）；`primes 40M`：0.125s vs 1.38s（约 11×）；小作业（primes 1M、hash 1M×2、sleep 0）差距 1–3 倍。要吞吐请用 Go 池。
- **超时**：`primes`/`hash` 在循环里协作检查 deadline，`sleep` 到点取消；到点返回 `primes 超时（Nms）` 等错误（与 Go 同文案），随后走重试/降级/failed。

## 行为保证（都有测试钉死，91 个用例；Windows 本地 90 passed + 1 skipped）

| 场景 | 行为 |
|---|---|
| 同输入重跑 | 已完成步骤跳过（幂等），不重复扣费；`Step(version)` 变化则重跑 |
| 输入变了 | 自动重跑（不复用过期结果） |
| 步骤抛异常 / 超时 | 按 `retries` 重试（可选退避/抖动）→ `fallback` → `failed`；trace 的 retry 记录 `delay` |
| 每步超时 | Go job：`primes` 筛法/hash 循环检查 context、`sleep` 可取消，Go 端硬超时（覆盖 `job_timeout_ms`）；Python 步骤软超时（不能强杀线程）；均进入重试/降级/failed |
| 返回 `WAITING` | 状态落盘并退出；`approve()` 后从该步继续；多关卡各自确认、不传染 |
| 进程被杀 | 下次 `new Runner(...).run()` 从 state/journal 恢复（在途步骤最多重跑一次） |
| 状态损坏 / 类型不对 / 坏编码 | 坏 `state.json` 当无状态；类型错误字段拒绝；journal/events/cache 中非法 UTF-8 行只跳过该行；孤立 Unicode 代理项初始化即 `ValueError` |
| 重名步骤 / 非法 needs / 非法参数 | 初始化直接 `ValueError`（needs 只能引用前面的步骤；timeout/retry/version 校验） |
| 缓存 | 同输入跨 workdir 命中（`tokens=0, source="cache"`）；fallback 不缓存；`cache_max_entries` FIFO 淘汰/墓碑/compact |
| `Step(needs=[...])` | 只把指定前序结果放进 prior；`needs=[]` 不取、`needs=None` 全部；key 只依赖 needs+context(+version) |
| 并行 DAG（`max_workers>1`） | 有界在途（≤ max_workers，其余留在就绪队列）；失败/WAITING 后停止提交未开始步骤；join 等齐依赖；键与顺序模式一致可互相续跑 |
| Go job 步骤 | 传 `scheduler=GoScheduler(...)` 用 Go 池（成功 `source="hybrid:primes|hash|sleep"`）；不传 scheduler 自动 `PyScheduler` 保底（`source="python:primes|hash|sleep"`）；`data` 为输出 JSON |
| Python 保底 | `PyScheduler` 固定内置三种操作，输出/key 与 Go 一致（有对拍测试）；`open_scheduler` 在 Go 缺失/启动失败时回退并记录 `fallback_reason`；未传 scheduler 时默认 `max_workers=1` |
| Go 失败/退避/降级 | 参数错误/超时/坏输出 → `retries`（指数退避 + 封顶 + 抖动；退避期间仍占在途名额，失败/WAITING 后不再提交）→ `fallback` → `failed` |
| Go 并发/审批/缓存 | Go 池并发受 `workers` 限制；Python 步骤 WAITING 前不提交依赖作业；`cache=True` 的 job 步骤跨 workdir 命中；`max_workers=1` 与 `>1` key 一致 |
| Go 背压 | Go `jobs` 队列满时阻塞提交；Go 池 1 worker、`max_workers=1500`、1200/1300 个作业全部完成 |
| Go 安全（输入） | job 字段白名单（多余 `bin/args/cmd/shell` 丢弃）；非法类型/范围初始化即拒绝；分发时再次规范化；步骤名含换行/引号/NUL/伪协议不生效；无 C++/exec 路径 |
| Go 安全（输出/故障） | 非 JSON 结果/协议错误/Go 提前退出 → `failed`；未知 id 结果被忽略；畸形 Go stdin（坏 JSON/非法 UTF-8/未知 op/缺 id/非法参数）只产生合法 JSON 错误，不崩溃 |
| 坏日志/坏编码 | journal/events/cache 非法 UTF-8 行跳过；好行可用 |
| POSIX 锁边界（Linux CI） | 删除 `.lock` 后第二个 Runner 可并发进入（flock 跟随 inode）；Windows 打开中的 `.lock` 无法删除；锁不是跨用户安全边界，靠 workdir ACL |
| workdir 并发 / 锁等待 | OS 独占锁；第二个 Runner 默认立即 `RuntimeError`；`lock_timeout>0` 每 50ms 重试，等锁成功后重新读盘不重跑已完成步骤 |
| events 裁剪 / journal 压缩 | `trim_events(keep_last=N)` 手动裁剪；DONE 自动 compact（无重复行跳过重写） |
| 旧任务格式（无 `key_scheme`） | 按 scheme=1 处理（旧 key + 内联 state），升级不强制重跑 |

```bash
python -m pytest tests -q      # Linux 91 passed；Windows 90 passed + 1 skipped（仅 POSIX 锁测试）；缺 go 时需 Go 的用例 skip，Python 保底用例照跑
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

**Go 原生并发基准（2026-12-31，本机 16 核，`benchmarks/hybrid_bench.py --repeat 2`）**：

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

> 保底定位：小作业/等待型作业够用，CPU 重活明显更慢（线程受 GIL 限制）；结果、key、协议事件与 Go 完全一致（8 条 `tests/test_py_fallback.py` 覆盖，含逐项对拍）。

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

> 说明：以上 Go/soak/极限数字是 `fsync=False`、单机 Windows（16 核、Python 3.12）的快速档结果；`fsync=True` 默认档仍以每步落盘为主。Python 步骤 `timeout` 是软超时；Go job 才是硬超时。完整分析/边界见 `docs/performance.md`、`docs/security.md`。CI 的 Linux 结果：Go 单测（`-race`，5 Test + 2 Fuzz）+ FuzzHash/FuzzPrimes 各 5s、随机 race 浸泡（480 作业）、全量 91 测试；详见 `docs/security.md`。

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
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → 结果 + 成本；支持 `timeout`、`retry_delay/backoff/max_delay/jitter`、`version`；或 `fn=None, job={kind: primes|hash|sleep, ...}` 交给 Go |
| `Runner` | 顺序/并行/Go 并发 DAG + 容错 + 持久化 | 负责重试/退避/降级/跳过/暂停/并行/Go 池调度 |
| `RunStore` | `state.json`（原子写）+ `steps.jsonl` journal + `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |
| `GoScheduler` | Go 并发 worker 池 | 固定内置 `primes/hash/sleep`，Go 原生计算，无 C++/exec/插件 |
| `PyScheduler` / `open_scheduler` | 纯 Python 保底执行器 / 自动选择 | 没有 Go 也能跑 job 步骤（同校验/同输出/同超时，GIL 慢）；`open_scheduler` 优先 Go，缺失或启动失败时回退 Python |

`Runner(steps, workdir, task_id="task", cache_dir=None, trace_path=None, context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0, max_workers=None, scheduler=None)`；`r.run()`；`r.approve(note="")`；`r.result_of(name)`；`r.cost_summary()`。
`Step(name, fn=None, retries=1, fallback=None, description="", cache=False, needs=None, job=None, timeout=None, retry_delay=0.0, retry_backoff=2.0, retry_max_delay=30.0, retry_jitter=0.0, version=None)`；`GoScheduler(go_bin, workers=None, job_timeout_ms=600000)`；`PyScheduler(workers=None, job_timeout_ms=600000)`；`open_scheduler(go_bin=None, workers=None, python_fallback=True)`。

## 为什么不直接用 Temporal / LangGraph

| 维度 | Temporal | LangGraph | 本包 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化 + Go 原生并发** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录；Go 可选组件需一次构建） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state + journal） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 2,450 行 + 可选 Go） |

**判断标准**：单机、一个人维护、成本敏感 → 本包够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已隔离在 `Runner` 后面。

## 边界（明确不做）

- 本地单机、不追求平台：**不做**多用户/多租户/RBAC/SSO/UI/HTTP 服务/跨机调度/高可用；Go 池在单机内，不做分布式队列。
- 执行层是 **Python 编排 + 固定内置计算**（`primes/hash/sleep`；无插件/外部 worker/C++ 子进程/`exec`）：优先 Go 池（需 Go 构建/二进制，由调用方创建/关闭，同一时刻只服务一个 Runner），没有 Go 时自动用纯 Python `PyScheduler` 保底；`max_workers>1` 的 job 任务只支持 scheme=2 新任务。
- **Python 保底不是性能路径**：纯 Python 线程受 GIL 限制（实测 hash 10M×10 单作业 Go 0.164s vs Python 8.14s，4 并行 Go 0.163s vs Python 32.9s）；超时靠循环内 deadline 协作检查（到点尽快返回，不是抢占式）；未传 scheduler 时默认 `max_workers=1`。
- **每步超时**：Go job 硬超时（`primes`/`hash`/`sleep` 检查 context；`sleep` 到点取消；超时后没有子进程/孤儿）；Python 步骤是软超时（daemon 线程无法强杀，后台线程可能跑完并继续产生副作用）——重活请用 Go job 或可取消的外部调用。
- **缓存/幂等 key** 默认只含输入指纹（步骤名 + context + needs + 可选的 job/version），不含代码版本；改实现而输入不变时请用 `Step(version="v2")` 主动失效（顺序/并行/Go 并发 key 一致）。
- **持久化**：单写者锁是 fail-fast（`lock_timeout` 仅重试等待，不排队）；POSIX 上删除 `.lock` 重建可绕过（Linux CI 实测），锁不是跨用户安全边界，靠 workdir ACL。`state.json`/journal/cache 没有签名/加密：有 workdir 写权限者可伪造 approval/结果/缓存，也可预置硬链接写穿 journal；不要把 workdir 放在共享/不可信目录。
- **`fsync=False`**：进程被杀仍可恢复，掉电/OS 崩溃可能丢尾部或需重跑；要掉电安全保持默认 `fsync=True`。`events.jsonl` 不自动裁剪（手动 `trim_events`）；`cache` 默认无上限（设 `cache_max_entries` 才淘汰）。
- **大结果**：步骤数据内联 journal（100×1MB 约 0.8s，内存/磁盘均随之增长；GB 级数据请只存路径/URL）；Python 优先拿全部前序结果（大 prior 用 `needs` 限制）；10 万步实测进程 RSS 约 162MB（含 trace.rows 保留的轨迹）。
- **Go 进程被杀**：在途 Go 任务失败（`failed`），重启 Go 后同 workdir 重跑可恢复；没有 C++ 子进程，故无孤儿进程问题。超大的步骤名（>8MB）会让 Go scanner 退出（fail-closed，0.1s 内 failed；步骤名由代码定义，不应来自不可信输入）。
- **安全边界**：`GoScheduler.submit()`/Go stdin 是低层提交原语（固定 kind 但可绕过 Python 的范围校验）；只对可信调用方开放，不要暴露给不可信输入。`cpp_bin` 已不存在。SHA-1 key 只用于幂等/缓存，不是安全 MAC。

## 已被谁用过

- **漫剧生产管线**（manju）：九段产线——步骤注册、状态持久化、幂等跳过、重试/降级/人工确认；同种子重放模型调用 28 → 0、结果逐字节一致。
- **狼人杀多 Agent 实验台**：`game/runtime.py` 是兼容层；`--cache-dir` 同一局重放零调用、结果一致。

## 目录

```
taskflow/
├─ src/taskflow/            # 约 2,450 行（纯标准库，7 个文件）
│  ├─ __init__.py           导出 Cache / GoScheduler / Runner / RunStore / Step / StepResult / TaskState / Trace / WAITING
│  ├─ runner.py  1,158 行   Step / StepResult / Runner / WAITING / 顺序·并行·Go/Python 调度
│  ├─ state.py    432 行    TaskState / RunStore / 原子写 / journal / events
│  ├─ cache.py    163 行    指纹 / Cache（上限/淘汰/compact）
│  ├─ trace.py     59 行    Trace（JSONL）
│  ├─ hybrid.py   346 行    GoScheduler / open_scheduler / job 规格校验与协议翻译（固定内置 primes/hash/sleep）
│  └─ py_scheduler.py 253 行 PyScheduler（纯 Python 保底：primes/hash/sleep + 线程池 + 协作超时）
├─ hybrid/
│  ├─ go_scheduler/main.go      Go 并发池 + 固定内置 primes/hash/sleep（Go 原生，无 C++/exec）
│  ├─ go_scheduler/main_test.go Go 单测（5 个）+ Fuzz（2 个：FuzzHash/FuzzPrimes）
│  ├─ build.ps1 / build.sh      只构建 Go（产物 hybrid/bin/，gitignore）
├─ tests/                   # 91 条
│  ├─ test_runtime.py       55 条（核心/并行/锁/needs/缓存/…）
│  ├─ test_hybrid.py        13 条（Go 并发/缓存/审批/退避/超时/幂等）
│  ├─ test_hybrid_security.py 9 条（注入/协议/坏编码/代理项/POSIX 锁；Windows skip 1 条）
│  ├─ test_local_extreme.py 6 条（超时/退避/version）
│  └─ test_py_fallback.py   8 条（Python 保底：输出/自动回退/并发/校验/超时/对拍）
├─ examples/demo.py         4 步演示
├─ examples/hybrid_demo.py  Go 原生并发演示
├─ benchmarks/
│  ├─ bench.py              核心运行时基准（基线 vs 优化）
│  ├─ hybrid_bench.py       Go 原生 hash/primes 扩缩容、混合 DAG、幂等复跑、编排开销
│  ├─ hybrid_stress.py      Go 压力（吞吐/CPU 饱和/大 DAG/超时风暴/长作业/复用/kill Go/背压）
│  ├─ hybrid_race_check.py  Go -race 随机并发浸泡
│  ├─ hybrid_soak.py        持续浸泡（混合 DAG/重试/审批/缓存/chaos/资源采样）
│  ├─ hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
│  └─ local_extreme.py      本地极限（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
├─ docs/
│  ├─ design.md / performance.md / hybrid.md / security.md
│  ├─ architecture.html/.png · hybrid_architecture.html/.png
│  ├─ hybrid_stress_results.json · hybrid_security_results.json
│  ├─ hybrid_soak_results.json · hybrid_soak_chaos_results.json
│  └─ local_extreme_results.json
├─ .github/workflows/ci.yml  # Linux CI：Go vet/单测(race)/fuzz/race soak + 91 测试（actions 固定 SHA）
├─ pyproject.toml · LICENSE (MIT) · README.md
```

## 备注

- 包名 `agent-taskflow`（PyPI 上 `taskflow` 是 OpenStack 的旧包名，发布前需确认）；导入名 `taskflow`。
- 与 manju 仓库里的 `src/manju/core/taskflow/` 是同一份代码；后续如果改动，两边同步或让 manju 依赖本包。
- 状态格式（v0.8.0）：`state.json` 只放任务级字段（`key_scheme: 2`）；步骤结果在 `steps.jsonl` 追加 journal，DONE 自动 compact；旧任务（无 `key_scheme`）保持兼容；Step 支持 `needs/job/timeout/retry_*/version`；job 执行优先 Go 池（固定内置 `primes/hash/sleep`，无 C++/exec/插件），没有 Go 时自动 `PyScheduler` 保底（`source="python:…"`）；Linux CI 含 Go 单测(race)/fuzz/race soak 与 91 测试。
- 许可：MIT。
