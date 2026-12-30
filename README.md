# taskflow —— 通用 Agent 运行时（单机版）

> 把「多步任务 + 崩溃恢复 + 重试 + 降级 + 人工确认 + 成本记账 + 轨迹」抽成 **零依赖的公共设施**。
> 约 2,170 行 Python（标准库）+ 可选 Go/C++ 混血组件，一个目录就是数据库，不依赖 Temporal / LangGraph / Redis / 数据库。

> 📦 独立包名：`agent-taskflow`，导入名：`taskflow`。
> 源自 [manju-pipeline](https://github.com/chen-aigc/manju-pipeline) 的 `core/taskflow`（漫剧管线与狼人杀多 Agent 实验台共用）。

---

## 它解决什么

多步 Agent 任务真正的痛点不是「模型不够聪明」，而是这四件事：

| 痛点 | 本包的做法 |
|---|---|
| 跑到一半崩了 → 前面几十次调用白花钱 | 每步落盘；`new Runner(...).run()` 从 `state.json` 接着跑 |
| 某步偶发失败 → 整个任务失败 | 按 `retries` 重试；仍失败走 `fallback`；没有降级才 `failed` |
| 出问题查不到 → 只有最终结果 | `state.json` + `events.jsonl` + `trace.jsonl`：每步输入/输出/耗时/成本 |
| 人工要介入 → 只能靠人盯着 | 步骤返回 `WAITING` → 任务暂停落盘 → `approve()` 后继续 |
| 重复跑又扣一遍费 | 输入指纹做幂等 key，已完成步骤自动跳过；`Cache` 缓存贵的调用 |

## 系统架构

![agent-taskflow 系统架构](docs/architecture.png)

> 5 层：调用方 → 对外 API → Runner 主循环 → 四个模块 → 落盘；底部是 5 态状态机与行为保证。
> 可编辑源：`docs/architecture.html`（改完用浏览器打开截图即可，PNG 为 2× 高清）。
> 混血扩展（Python 编排 → Go 并发执行池 → C++ CPU worker）的分层、协议、job 规格与基准见 `docs/hybrid.md`。

## 特性

- **纯标准库**：`cache.py / state.py / trace.py / hybrid.py / runner.py`，约 2,170 行，无第三方依赖（Go/C++ 是可选的混血组件）
- **状态机极小**：`pending → running → done / waiting / failed`，没有玄学
- **崩溃安全**：`state.json`（任务级小字段）原子写；每步结果追加进 `steps.jsonl` journal（一行 fsync，只追加不重写）；journal 尾部半行忽略，坏 `state.json` 当作没有状态不抛异常
- **幂等**：同输入重跑已完成步骤直接跳过；输入变了自动重跑
- **重试 / 退避 / 降级**：`Step(name, fn, retries=3, fallback=..., retry_delay=..., retry_backoff=..., retry_max_delay=..., retry_jitter=...)`；指数退避 + 封顶 + 可选抖动，Python 步骤与外部 job 都生效
- **每步超时**：`Step(..., timeout=秒)`；job 步骤由 Go 端硬超时（`cpp` 杀子进程、`go` hash 可中断、`sleep` 可取消；覆盖调度器默认 `job_timeout_ms`）；Python 步骤为软超时（线程无法强杀，超时后后台线程可能继续跑完）——超时都走重试 → fallback → failed
- **实现版本失效**：`Step(..., version="v2")` 参与 key；改了步骤实现/提示词/算法但输入没变时，改 version 即可让幂等跳过与 cache 失效（不设则完全兼容旧 key）
- **人工确认**：步骤返回 `WAITING`；`approve(note)` 后从该步继续
- **按需依赖（`Step(needs=[...])`）**：只把指定前序步骤的结果放进 `payload["prior"]`，`needs=[]` 不取前序、`needs=None` 兼容旧行为（全部前序）；key 只依赖声明的 needs + context（以及可选的 Step.version），payload 更小、无关步骤变化不触发重跑
- **单写者锁**：同一 workdir 同时只允许一个 Runner 运行（OS 文件锁，进程崩溃自动释放）；`lock_timeout=0` 时并发的第二个 Runner 立即抛 `RuntimeError`，设 `lock_timeout>0` 则最多等这么久，不再静默覆盖/丢行
- **单机并行 DAG（`max_workers=N`）**：`Step(needs=[...])` 表达依赖，就绪步骤用 `ThreadPoolExecutor` 并行执行，支持 fan-out / fan-in join；`needs=[]` 无依赖、`needs=None` 仍依赖全部前序（串行）。key 与顺序模式一致（顺序↔并行可互相续跑）；worker 只跑步骤函数，journal/state 仍由主线程单写者落盘
- **混血执行（Python 编排 + Go 并发 + C++ CPU）**：`Step(..., fn=None, job={...})` 把 CPU 重活交给常驻 Go worker 池（`GoScheduler`），Go 并发拉起 C++ `cpu_worker`（或跑 Go 原生计算）；Python 仍负责 DAG/key/journal/缓存/审批/重试。详见 `docs/hybrid.md`
- **成本内建**：`StepResult(tokens=..., cost_si=...)`；任务级 `total_tokens() / total_cost_si()`；金额用整数（1 元 = 100 万微元），避免浮点误差
- **缓存**：`Step(..., cache=True)` 的步骤，`Runner(cache_dir=...)` 会按输入指纹自动命中缓存（跨 workdir / 状态丢失后也能复用；命中时 tokens 记 0、`source="cache"`；**默认不缓存**，有副作用或人工确认的步骤不要开；fallback 结果不缓存）；可选 `cache_max_entries=N` 做 FIFO 淘汰（墓碑 + 自动/手动 `Cache.compact()`），缓存不再只增不减
- **轨迹**：`Trace` 写 JSONL；`RunStore.events()` 读事件流
- **长链路线性写入（2026-12-30）**：增量指纹链 + 追加式 journal + 可选缓存 + DONE 收尾压缩（compact）+ 句柄复用 + 单次序列化；1600 步 ×1KB 默认约 5s / `fsync=False` 快速档约 0.3s（旧版 39s），800 步幂等复跑约 0.04s；旧任务（无 `key_scheme`）保持旧格式兼容

## 安装

```bash
pip install -e .
```

（仅 Python ≥ 3.9 标准库；开发/测试需 `pytest`。）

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
    Step("draft", draft, retries=3, cache=True), # 失败重试 3 次；cache=True 才走缓存
    Step("review", review),                      # 人工确认
]
r = Runner(steps, workdir="runs/task-1", cache_dir="runs/task-1/cache")
r.run()                # → waiting
r.approve("内容可以")   # 人工确认
r.run()                # → done
```

完整可跑示例：`python examples/demo.py`（重试 → 暂停 → 人工确认 → 新 Runner 从磁盘恢复 → 再跑零调用）。

## 混血模式（Python 编排 → Go 并发池 → C++ CPU）

![taskflow 混血架构](docs/hybrid_architecture.png)

```powershell
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # 构建到 hybrid/bin/（需要 g++、go）
python examples\hybrid_demo.py
```

```python
from taskflow import GoScheduler, Runner, Step, StepResult

steps = [
    Step("plan", lambda p: StepResult(data={"n": 5000000}), needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "cpp", "mode": "primes", "n": 3000000}),
    Step("h1", None, needs=["plan"], job={"kind": "go", "op": "hash", "size": 5000000, "rounds": 4}),
    Step("merge", lambda p: StepResult(data={"n": len(p["prior"])}), needs=["p1", "p2", "h1"]),
]

with GoScheduler("hybrid/bin/go_scheduler.exe",
                 cpp_bin="hybrid/bin/cpu_worker.exe", workers=4) as sched:
    r = Runner(steps, workdir="runs/hybrid-1", scheduler=sched, max_workers=4)
    print(r.run().status, r.result_of("merge"))
```

job 规格（白名单 + 整数范围校验，不接受任意命令/argv）：`cpp primes <N>`、`cpp hash <size> <rounds>`、`go hash`、`sleep`；C++/Go 输出确定性 JSON，耗时只留在协议信封里（不进 `data`，不破坏幂等 key）。混合 DAG 的并发上限是 **Python 步骤 + Go 作业合计 ≤ `max_workers`**，Go 池大小由 `GoScheduler(workers=...)` 决定；失败/WAITING 后停止提交并等在跑任务收尾，语义与并行模式一致。

压力测试：`python benchmarks/hybrid_stress.py --out docs\hybrid_stress_results.json`（10000 作业 1.263s / 7,916 jobs/s；200 个 C++ hash 1.016–1.288s；500 fan-out→join 0.171s；同一 Go 池复用 100 轮 RSS 稳定约 12MB、线程/事件队列归零；超时风暴后无残留子进程）。压力测试发现并修复了一个真实问题：Go 作业队列（容量 1024）满时旧实现报“提交队列已满”导致失败，现改为**阻塞提交（背压）**；`Runner.max_workers=1500` + Go 4 workers + 1300 作业实测 0.834s 全部完成（旧实现约第 1056 个作业失败）。详见 `docs/hybrid.md` 第八节。

安全测试（v0.6.0）：`benchmarks/hybrid_security_probe.py` + `tests/test_hybrid_security.py`（11 条，其中 POSIX 锁边界 1 条在 Windows skip）+ `benchmarks/hybrid_cpp_fuzz.py`（236 例参数 fuzz）+ Go 单测/fuzz + 随机 race 浸泡 + 持续 soak。job 字段注入、步骤名注入协议、shell 元字符路径均未成功；修复：① worker 输出洪泛——旧 Go 在 64MiB stdout 下峰值 RSS **457.6MB**，加 **stdout 1MiB / stderr 64KiB** 上限后 0.16s 失败、峰值 **11.3MB**；② `Step.job` 分发时重新校验；③ 非法 UTF-8 的 journal/events/cache 行只跳过该行；④ 含孤立 Unicode 代理项的步骤名/task_id/context 初始化即拒绝；⑤ `cpp_bin` 相对路径在 `GoScheduler` 初始化时解析为绝对路径（不再出现“初始化通过、执行时被 Go 拒绝”）。**明确边界**：workdir 里的 `state.json`/journal/缓存可被有写权限者伪造（可绕过 approval、改写 journal/cache 结果、硬链接写穿 journal）；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 有测试验证）；`GoScheduler.submit()`/Go stdin 可执行任意绝对路径二进制——不要把 workdir 放在共享目录，不要把低层 API/Go stdin 暴露给不可信输入。Python 步骤的 `timeout` 是软超时（无法强杀线程，副作用可能继续）；完整报告见 `docs/security.md`。

**Linux CI 已验证（2026-12-31，GitHub Actions `ubuntu-latest`，run `52812398021`（v0.6.0 代码提交 `4144da4`）全部 success）**：`go vet`、Go 单测（`-race`，6 个 Test + 2 Fuzz）、Go fuzz（两个 target 各 5s）、Go race 随机浸泡（3 轮×160 = 480 个混合并发作业，0 DATA RACE）、C++ ASan/UBSan 下 **236 例参数 fuzz**、全量 pytest（**85 passed**，含 POSIX 锁边界、混血/安全与本地极致增强用例）、C++ `-D_GLIBCXX_ASSERTIONS -D_GLIBCXX_DEBUG` 加固构建 fuzz + 23 测试均通过；`actions/checkout`、`setup-python`、`setup-go` 已固定到 commit SHA，workflow `permissions: contents: read`。此前自 v0.2.3 起 CI 在 Linux 一直失败（`test_deep_nested_json_fails_gracefully` 假设 3000 层嵌套必然 `RecursionError`，而 CI 的 Python 能序列化 → 任务正常 `done`），已改为解释器自适应测试。
> 未安装 clang/LLVM/MSVC 且 MSYS2 gcc 缺 `libasan`/`libubsan`，所以 Windows 本地用 `_GLIBCXX_DEBUG`/`_GLIBCXX_ASSERTIONS` + release 各跑 236 例 fuzz（bad=0）与 `g++ -fanalyzer`；真正 ASan/UBSan 在 Linux CI 执行。

**持续浸泡（2026-12-31，本机 16 核，`benchmarks/hybrid_soak.py`；不放进每次 CI，作为本地/夜间长跑）**：

| 浸泡 | 规模 | 结果 |
|---|---|---|
| 20 分钟主浸泡（workers=8；每 7 周期一次 WAITING/approve、每 20 周期 fsync=True、每 2500 周期 kill Go + 恢复） | **10,502 周期 / 211,508 步 / 168,048 个外部作业** | **0 失败**；1,500 个 WAITING/审批周期、10,497 次缓存命中、4/4 次 kill Go 恢复；周期 p50 94.4ms / p95 186.7ms / max 858ms（avg 112.4ms），176.25 steps/s；Go RSS 6.3→峰值 19.8→末 18.1MB，Python RSS 24.1→25.6MB（峰值 25.8），线程 4–7 且回落 4 |
| 3 分钟高频 chaos 专项（每 40 周期 kill Go，seed 99） | **1,310 周期 / 26,173 步 / 21,088 作业** | **0 失败**；**32/32 次 kill Go 恢复**；p50 98.4ms / p95 251.2ms；Go RSS 6.3→峰值 14.3MB，Python 24.1→25.2MB |

> 为什么此前放在 CI 里的只是“3 轮×160 作业”的短浸泡：CI 每次提交需要 1–3 分钟级反馈，20 分钟长跑不适合每次 push；长稳结论应由独立 soak（本地或夜间/手动 workflow）给出。脚本、JSON 结果与限制见 `docs/security.md` 第 11 节、[docs/hybrid_soak_results.json](docs/hybrid_soak_results.json)、[docs/hybrid_soak_chaos_results.json](docs/hybrid_soak_chaos_results.json)。

**本地极限基准（2026-12-31，本机 16 核，`benchmarks/local_extreme.py`，全部 `fsync=False`，7 场景 0 失败）**：

| 场景 | 结果 |
|---|---|
| 100,000 独立步骤（max_workers=1，顺序路径） | **4.685s（21,347 步/秒）**；journal 100,000 行；Python RSS 75.0→161.6MB |
| 20,000 独立步骤（max_workers=32） | 1.364s（14,666 步/秒）；RSS 159.2→161.0MB |
| 5,000 步串行依赖链 `needs=[prev]` | 0.232s（21,509 步/秒） |
| 20 层×50 全连接 DAG + join（1001 步，workers=32） | **0.118s**；join 的 prior 正好 50 项 |
| 100 步×1MB 结果（约 100MB journal） | 0.807s；100 行；无重复写 |
| 20,000 个 Go sleep(0) 作业（workers=64） | **2.452s（8,156 jobs/s）**；提交 20,000、journal 20,000 行、q=0/pump=0；Go RSS 6.9→12.4MB |
| 1,000 个 C++ hash(200k×2) 作业（workers=32） | **2.828s（353.6 jobs/s）**；hash 全部 = `4ce4713a407b2125`；Go RSS 6.6→22.3MB |

说明：`fsync=False` 快速档，机器 16 核 Windows / Python 3.12.10；100k 测试的 Python 进程 RSS 含 trace.rows 等内存结构；结果文件 [docs/local_extreme_results.json](docs/local_extreme_results.json)，细节见 `docs/performance.md` 五·十。

## 行为保证（都有测试钉死，85 个用例；Windows 本地 84 passed + 1 skipped）

| 场景 | 行为 |
|---|---|
| 同输入重跑 | 已完成步骤跳过（幂等），不重复扣费 |
| 输入变了 | 自动重跑（不复用过期结果） |
| 步骤抛异常 | 按 `retries` 重试；仍失败走 `fallback`；没有 → `failed` |
| 返回 `WAITING` | 状态落盘并退出；`approve()` 后从该步继续 |
| 多个 `WAITING` 步骤 | 批准只对“当时等待的那一步”生效，后续步骤仍需各自确认（`approved/note` 不会往下传染） |
| 进程被杀 | 下次 `new Runner(...).run()` 从 `state.json` 恢复 |
| `state.json` 损坏 | 当作没有状态，不抛异常 |
| 崩溃在写一半 | 原子写，旧文件/新文件二者其一 |
| `state.json` 字段类型不对 | 当作没有状态（不会让 Runner 抛 TypeError/AttributeError）；未知字段忽略 |
| 步骤结果/上下文不可 JSON 化 | `Runner` 初始化时明确报错；步骤结果不可序列化记 `failed`，状态不会停在 running |
| 重名步骤 | `Runner` 初始化直接抛 `ValueError` |
| 缓存（`Step(cache=True)` + `cache_dir`） | 同输入跨 workdir 命中；命中 `tokens=0, source="cache"`；fallback 不缓存；默认关闭 |
| 缓存上限（`cache_max_entries=N`） | 超限按插入顺序淘汰最旧条目（写墓碑，重启不复活）；墓碑过多自动 compact，也可手动 `Cache.compact()` |
| 锁等待（`lock_timeout`） | 默认 0 立即失败；>0 每 50ms 重试，期间持有者释放就继续，超过 timeout 仍 `RuntimeError` |
| `fsync` 参数 | 默认 `fsync=True`：step journal / state.json / compact 落盘（掉电安全）；`fsync=False`：不调 `os.fsync`，进程被杀仍可恢复，掉电可能丢尾部/重跑 |
| `Step(needs=[...])` | 只把指定前序步骤结果放进 prior；校验必须是前面的已知步骤（禁止自引用/前向引用/重复/字符串单值）；`needs=None` 保持旧行为 |
| 并行 DAG（`max_workers>1`） | 依赖全部就绪才执行；同时最多 `max_workers` 个步骤在跑；join 步骤等齐所有依赖；`needs=None` 步骤仍串行；键与顺序模式相同可互相续跑 |
| 并行失败/等待 | 有界在途（最多 `max_workers` 个在跑，其余留在就绪队列）；某步抛异常/返回 WAITING 后不再提交新步骤，只等在跑步骤收尾并记录已完成；恢复/approve 后已完成跳过、只补跑失败/等待/未开始步骤 |
| 混血 job 步骤 | `Step(name, None, job={...})` 必须带 `scheduler=GoScheduler(...)`；提交给 Go 池并发执行；job 规格变化会改变 key 并重跑；成功 `source="hybrid:cpp|go|sleep"`，`data` 为 C++/Go 输出的 JSON |
| 混血失败/重试/降级 | C++ 非零退出/超时/坏输出 → 按 `retries` 重新提交 → `fallback(payload)` → 否则 `failed`；有界在途下失败后未提交的排队作业不会执行；恢复只补跑失败/未开始步骤 |
| 混血并发/审批/缓存 | Go 池并发受 `workers` 限制（sleep 8×0.12s：4 workers 0.3s 档 vs 1 worker ~1s 档）；Python 步骤 WAITING 前不提交依赖作业；`cache=True` 的 job 步骤跨 workdir 命中且 `tokens=0`；`max_workers=1` 与 `>1` key 一致可互相续跑 |
| 混血背压 | Go `jobs` 队列满时阻塞提交而非报错；Go 池 1 worker、`Runner.max_workers=1500`、1200 个作业也能全部完成（旧实现会报“提交队列已满”）；失败/超时仍按重试→降级→failed 处理 |
| 混血安全（输入） | job 只认白名单字段（多余 `bin/args/cmd/shell` 丢弃）、非法类型/范围初始化即拒绝；分发时再次规范化（防运行期改写 `step.job`）；步骤名含换行/引号/NUL/伪协议不生效；`cpp_bin` 路径含 `&`/空格/中文不经 shell |
| 混血安全（输出/故障） | worker stdout 超 1MiB / stderr 超 64KiB → 步骤失败（不再整段收进内存）；非 JSON 结果/协议错误/Go 提前退出 → `failed`；未知 id 的结果被忽略；畸形 Go stdin 只产生合法 JSON 错误，不崩溃 |
| 每步超时（`Step(timeout=秒)`） | job 步骤：Go 端硬超时（`cpp` 杀 C++ 子进程；`go` hash 检查 context；`sleep` 可取消），用 `spec.timeout_ms` 覆盖调度器 `job_timeout_ms`，错误信息形如 `cpp 超时（40ms）`/`go 计算超时（50ms）`/`sleep 超时（60ms）`；超时按 `retries`/`fallback` 处理。Python 步骤：软超时（daemon 线程 `join(timeout)`，超时抛 `TimeoutError`，后台线程无法被强杀） |
| 重试退避/抖动（`retry_delay/backoff/max_delay/jitter`） | 第 n 次失败后等待 `min(max_delay, delay*backoff^(n-1))`，抖动在 `[1-j,1+j]` 乘性区间；trace 的 retry 事件记录 `delay`；Python 步骤在工作线程内等待，job 步骤用退避定时器（退避期间仍占在途名额，失败/WAITING 后不再提交） |
| 版本失效（`Step(version=...)`） | 非 None 时进入顺序/并行/混血所有路径的 key（job 步骤同时含 job 规格）；改 version 会让幂等跳过与 cache 失效；不设时 key 与旧版完全一致（兼容旧任务） |
| 坏编码/坏文件 | `steps.jsonl` 中非法 UTF-8 行被跳过（其余步骤仍是已完成，不再整份 journal 当无状态重跑）；`events.jsonl` 非法行被 `events()`/`trim_events()` 跳过；`cache` 坏行跳过、好行可用；`state.json` 损坏仍按无状态处理 |
| 非法 Unicode 输入 | 步骤名/needs/task_id/context 含未配对代理项 → 初始化 `ValueError`（不让 `run()` 中途抛 UnicodeEncodeError）；含代理项的步骤 data 按“结果不可 JSON 化”记 `failed`；正常中文/emoji 名称与 context 可运行 |
| POSIX 锁边界（Linux CI） | 删除 `.lock` 后第二个 Runner 可并发进入（flock 跟随 inode）；Windows 上打开中的 `.lock` 无法删除、第二个 Runner 仍被拒绝；该锁不是跨用户安全边界，靠 workdir ACL |
| workdir 并发 | 跑的过程中持有 OS 独占锁；第二个 Runner `run()` 立即 `RuntimeError`；完成/WAITING/失败后释放，进程崩溃由 OS 释放 |
| events 裁剪 | `RunStore.trim_events(keep_last=N)` 流式保留最近 N 条并原子重写（可选手动调用，不自动删） |
| 新任务格式（`key_scheme=2`） | `state.json` 只存任务级字段；每步数据追加进 `steps.jsonl`（含 data/data_fp）；加载时重放 journal（尾部半行跳过），增量指纹链 |
| journal 收尾压缩 | 任务 `DONE` 时自动 `compact`（每步只留最后一行；若本来无重复行则跳过重写）；也可手动 `RunStore(workdir).compact()`；运行中断/WAITING 时仍保留完整 journal |
| 旧任务格式（无 `key_scheme`） | 按 scheme=1 处理：旧 key 算法 + 内联 `state.json`，升级不强制重跑；新增步骤照常执行 |

```bash
python -m pytest tests -q      # Linux 85 passed；Windows 84 passed + 1 skipped（仅 POSIX 锁测试）；缺 g++/go 时混血/安全测试 skip
```

## 性能（2026-12-30 优化前后实测）

同一台机器、同一份 `benchmarks/bench.py`，基线为 `6b26899`（旧格式），优化为 v0.6.0：

| 负载 | 优化前 | 默认（fsync=True） | 极致档（fsync=False） |
|---|---:|---:|---:|
| 200 步 × 1KB | 1.28s | 0.60s | **0.027s** |
| 800 步 × 1KB | 11.26s | 2.40s | **0.10s** |
| 1600 步 × 1KB | 39.00s | 4.96s | **0.29s** |
| 200 步 × 100KB | 18.55s | 0.76s | **0.14s** |
| 800 步幂等复跑 | 17.17s | 0.038s | **0.029s** |
| 单步 50MB 结果（run / 复跑） | 0.60s / 0.76s | 0.44s / 0.31s | 0.42s / **0.29s** |
| 200 个串行 WAITING gate | 5.70s | 4.07s | **1.33s** |

默认档每步成本接近线性（约 3ms/步，主要是 journal 一次 fsync）；`fsync=False` 快速档去掉逐步 fsync（进程被杀仍可恢复，掉电可能丢尾部、重跑补齐）。DONE 自动 compact 把反复重跑的 journal 压回每步一行（无重复行时跳过重写，50MB 大结果不会每次重写）。细节、剩余边界与复现方式见 `docs/performance.md`。

**混血基准（2026-12-31，`benchmarks/hybrid_bench.py`，16 核）**：C++ hash 10M×10 ×8：顺序 0.852s → Python 线程池 0.124s → 混血 Go 8 workers **0.203s**（vs 顺序 4.2×）；C++ primes 40M ×4：0.647s → 0.334s → **0.423s**（vs 顺序 1.5×）；Go 原生 hash ×8：1/2/4/8 workers = 0.817/0.447/0.258/**0.167s**；混合 DAG（4 C++ + 4 Go → join）0.196s；幂等复跑 8 步 0.072s、Go 提交 0 次。**诚实说明**：纯“Python 调 C++ 子进程”场景，Go 多一跳（启动+协议）反而比 Python 线程池稍慢（0.203 vs 0.124s）；混血的价值是统一并发池 + Go 原生计算 + C++ CPU + Python 状态/幂等/审批。完整分析与边界见 `docs/hybrid.md`。

**混血压力测试（2026-12-31，`benchmarks/hybrid_stress.py`，16 核）**：2000 × sleep(0) 在 workers 4/8/16/32/64 下 0.29–0.32s（6.2k–6.9k jobs/s）；10000 作业 1.263s（7,916 jobs/s）；200 × C++ hash(5M×5) 在 8/16/32 workers 下 1.288/1.143/1.016s，hash 全部对拍一致；16 × C++ hash(50M×10) 1.098s；500 fan-out→join 0.171s，改 1 个作业后仅重提 1 个；混合 DAG（6 Python + 300 Go + 100 C++）0.418s；超时风暴（24 × primes 80M，40ms 超时）首次只提交 8 个、无残留子进程，恢复后 24 步全部完成；同一 Go 池复用 100 轮（1 万作业）Go RSS 7.0→12.1MB 后稳定、线程/事件队列归零；kill Go 0.28s 返回 failed（在跑 C++ 子进程自然跑完，1.5s 后无残留）。细节与 A/B 对比见 `docs/hybrid.md` 第八节、`docs/performance.md` 五·八。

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
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → `StepResult` + 成本；或 `fn=None, job={...}` 交给 Go/C++ |
| `Runner` | 顺序/并行/混血 DAG + 容错 + 持久化 | 负责重试/降级/跳过/暂停/并行/混血调度 |
| `RunStore` | `state.json`（原子写）+ `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |

`Runner(steps, workdir, task_id="task", cache_dir=None, trace_path=None, context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0, max_workers=None, scheduler=None)`；`r.run()`；`r.approve(note="")`；`r.result_of(name)`；`r.cost_summary()`。`Step(name, fn=None, retries=1, fallback=None, description="", cache=False, needs=None, job=None, timeout=None, retry_delay=0.0, retry_backoff=2.0, retry_max_delay=30.0, retry_jitter=0.0, version=None)`；`GoScheduler(go_bin, cpp_bin=None, workers=None, job_timeout_ms=600000)`。

## 为什么不直接用 Temporal / LangGraph

| 维度 | Temporal | LangGraph | 本包 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state.json） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 2,170 行 + 可选 Go/C++） |

**判断标准**：单机、一个人维护、成本敏感 → 本包够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已隔离在 `Runner` 后面。

## 边界（明确不做）

- 并行是**单机线程池 DAG**（`max_workers`）：依赖只能用 `Step(needs)` 指向写在前面的步骤（不能前向引用/成环）；`needs=None` 依赖全部前序仍串行；不做多机调度、单步超时/强制取消、优先级/抢占；CPU 密集型步骤请把重活交给子进程/外部服务（GIL）；
- 混血模式是**单机 + 常驻 Go 进程 + 每个 C++ 作业一个子进程**：需要本机 `g++`/`go` 构建 `hybrid/bin/`（产物不入库）；Python 侧仍纯标准库，但 job 步骤必须带 `scheduler`；`GoScheduler` 生命周期由调用方管理、同一时刻只服务一个 Runner；job 只支持白名单 primes/hash/sleep，不是任意命令执行器；C++ 超时由 Go 侧 `job_timeout_ms` 控制（默认 10 分钟），Python 步骤不做单步超时；不做多机/分布式、不做 Go 池的跨 Runner 共享/自动重启；job 输出走管道整行回传，大产物请只回路径；key 只含 job 规格不含 C++/Go 二进制版本，改 worker 实现要清缓存或换 cache_dir；
- 不支持跨机器调度 —— 需要时换框架，不硬造；
- 不做单步超时 —— 交给 LLM client / 外部任务自己处理；
- `state.json` 不是数据库 —— 单写者、单任务目录；多人并发要换存储。
- 缓存/幂等 key 默认只按“输入指纹”命中、**不含代码版本**：改了步骤实现且输入没变时会命中旧结果；用 `Step(..., version="v2")` 可主动失效（顺序/并行/混血 key 一致），或换 `cache_dir`/清缓存。
- 缓存是选配：只有 `Step(..., cache=True)` 的纯/幂等步骤会被缓存；`fallback` 结果不缓存（否则以后永远不再试主路径）；`cache_max_entries=N` 才启用上限（默认无上限/FIFO 淘汰），要清理旧行可手动 `Cache.compact()`。
- 成本 `total_tokens() / total_cost_si()` 是**当前各步骤结果之和**（缓存命中计 0），不是跨多次重跑的历史累计；历史花费看 `events.jsonl` 里各次 `step_ok`。
- `StepResult(ok=False)` 只记录失败标记，不会中断流程；要重试/降级/终止请抛异常。
- `steps.jsonl` 是追加式 journal：同一步重跑会追加新行（加载时最后一行生效）；**任务 DONE 自动 compact** 压回每步一行，运行中途可手动 `RunStore(workdir).compact()`；`events.jsonl` 仍随每次运行追加（每步一条，很小），可用 `RunStore(workdir).trim_events(keep_last=N)` 手动裁剪。
- scheme=2 的任务恢复时从第 0 步重扫（journal + key 幂等跳过），所以 `state.json` 的 `cursor` 在运行中可能滞后；外部读状态请用 `RunStore.load()`，不要直接解析 `state.json` 的步骤数据。
- 并发写同一 workdir：由 OS 文件锁强制单写者（默认第二个 Runner 立即 `RuntimeError`；`lock_timeout>0` 时最多等待该秒数后仍失败：3 进程实测只第一个执行 10 步、其余拿到锁后重新读盘按 done 幂等跳过，calls 总计 10）；不排队/不落任务，要并发请拆 workdir 或换存储/调度。
- `fsync=False` 快速档：进程被 kill 仍安全（实测恢复 30/30、最多重跑在途 1 步）；掉电/OS 崩溃可能丢尾部或 state.json 损坏 → 当无状态从 0 重跑，不会写坏数据。要掉电零重复请保持默认 `fsync=True`。
- 内存/溢出边界：`tokens/cost_si/attempts` 用 Python 整数（不会溢出）；`load()/events()/Cache._load()/compact()` 已流式逐行处理，不再把整份 journal 读成一个大字符串；内存上限仍是“全部步骤结果之和”（`prior` 引用全部前序数据）+ 当前步数据。超深嵌套 JSON 会触发 RecursionError → 步骤按 `failed` 处理（不崩溃）；`context` 超深则初始化报 `ValueError`。
- 磁盘上限：`steps.jsonl` 在 DONE 自动 compact（无重复行时跳过重写），`events.jsonl` 可手动 `trim_events` 裁剪，`cache` 可设 `cache_max_entries=N`（墓碑过多自动 compact）或手动 `Cache.compact()`；单步结果仍无大小上限（GB 级数据请只存路径，不要塞进 `StepResult.data`）。

## 已被谁用过

- **漫剧生产管线**（manju）：九段产线——步骤注册、状态持久化、幂等跳过、重试/降级/人工确认；同种子重放模型调用 28 → 0、结果逐字节一致。
- **狼人杀多 Agent 实验台**：`game/runtime.py` 是兼容层；`--cache-dir` 同一局重放零调用、结果一致。

## 目录

```
taskflow/
├─ src/taskflow/
│  ├─ __init__.py     导出 Cache / Runner / RunStore / Step / StepResult / TaskState / Trace / WAITING
│  ├─ runner.py       Step / StepResult / Runner / WAITING / 并行与混血调度
│  ├─ hybrid.py       GoScheduler / job 规格校验与协议翻译
│  ├─ state.py        TaskState / RunStore / 原子写 / 状态常量
│  ├─ cache.py        指纹 / Cache
│  └─ trace.py        Trace（JSONL）
├─ tests/test_runtime.py   55 个用例
├─ tests/test_hybrid.py    13 个混血用例（缺 g++/go 时 skip）
├─ tests/test_hybrid_security.py 11 个安全回归（注入/协议/输出上限/异常结果/坏编码/代理项/POSIX 锁边界）
├─ tests/test_local_extreme.py 6 个本地增强用例（超时/退避/version）
├─ examples/demo.py        4 步演示（重试/人工/续跑/幂等）
├─ examples/hybrid_demo.py 混血演示（Python 编排 → Go → C++）
├─ docs/design.md          设计说明（一页讲清）
├─ docs/performance.md     性能优化前后对比 / 上限与边界 / 复现方法
├─ docs/hybrid.md          混血架构：分层、协议、job 规格、安全、基准、边界
├─ benchmarks/bench.py     同一份基准脚本（基线 vs 优化）
├─ benchmarks/hybrid_bench.py 混血对比基准
├─ benchmarks/hybrid_stress.py 混血压力测试（吞吐/CPU 饱和/大 DAG/超时/复用/kill/背压）
├─ docs/hybrid_stress_results.json 最近一次压力测试结果
├─ benchmarks/hybrid_security_probe.py 安全探针（输出洪泛内存测量 + 信任边界 PoC）
├─ benchmarks/hybrid_race_check.py Go race detector 并发检查（140 作业）
├─ benchmarks/hybrid_cpp_fuzz.py C++ 参数 fuzz（36 边界 + 200 随机，可配合 ASan/UBSan）
├─ benchmarks/hybrid_soak.py 持续浸泡（混合 DAG/重试/审批/缓存/故障恢复/资源采样）
├─ docs/hybrid_soak_results.json 20 分钟主浸泡结果
├─ docs/hybrid_soak_chaos_results.json 3 分钟高频 kill Go 专项结果
├─ benchmarks/local_extreme.py 本地极限基准（10 万步/深链/宽 DAG/大结果/混血高吞吐）
├─ docs/local_extreme_results.json 本地极限基准结果
├─ hybrid/go_scheduler/main_test.go Go 单测（5 个）+ Fuzz（2 个）
├─ docs/hybrid_security_results.json 最近一次安全探针结果
├─ docs/security.md        安全测试报告（威胁模型/测试矩阵/已修/残余风险）
├─ hybrid/                 Go 并发执行池 + C++ CPU worker + 构建脚本（产物 hybrid/bin/ 不入库）
├─ pyproject.toml
├─ LICENSE (MIT)
└─ README.md
```

## 备注

- 包名 `agent-taskflow`（PyPI 上 `taskflow` 是 OpenStack 的旧包名，发布前需确认）；导入名 `taskflow`。
- 与 manju 仓库里的 `src/manju/core/taskflow/` 是同一份代码；后续如果改动，两边同步或让 manju 依赖本包。
- 状态格式（v0.6.0）：新任务 `state.json` 只放任务级字段（`key_scheme: 2`），步骤结果在 `steps.jsonl` 追加 journal，DONE 自动 compact；旧任务（无 `key_scheme`）保持旧格式兼容；Step 支持 `needs` 与 `job`（含每步超时/重试退避/version），workdir 单写者锁（可等 timeout），cache 可设上限/淘汰，`Runner(max_workers=N)` 支持单机并行 DAG（有界在途 + O(N+E) 就绪队列），`Runner(scheduler=GoScheduler(...))` 支持 Python 编排 + Go 并发 + C++ CPU 的混血执行（含阻塞背压、worker 输出上限、job 分发再校验、坏编码行跳过与孤立代理项校验）；Linux CI 含 Go 单测/fuzz/race 浸泡、C++ ASan/UBSan 236 例参数 fuzz 与 GLIBCXX 加固构建；20 分钟 soak 与本地极限基准（10 万步/2 万 Go 作业/1000 C++ 作业）已在本地跑完。
- 许可：MIT。
