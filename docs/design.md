# taskflow 设计说明（单机版，v0.8.0）

> 代码在 `src/taskflow/`；普通演示 `python examples/demo.py`；Go 并发演示（Python 编排 → Go 固定内置 primes/hash）`python examples/hybrid_demo.py`；没有 Go 时 job 步骤自动走纯 Python 保底（`PyScheduler`）。
> 定位：**本地优先的单机运行时**，不做多用户/多机/UI/平台能力。

## 一、要解决的问题

多步 agent 任务的真实痛点不是「模型不够聪明」，而是这四件事：

```
① 跑到一半崩了   → 前面几十次调用白花钱，只能从头再来
② 某步偶发失败   → 整个任务失败，而不是重试一次就好
③ 出问题查不到   → 只有最终结果，没有「哪一步、花了多少、为什么失败」
④ 人工要介入     → 没有「暂停等人确认」的状态，只能靠人盯着
```

taskflow 把这四件事做成可复用的本地设施，并补上：

- **幂等 + 版本失效**：同输入跳过；`Step(version="v2")` 主动失效。
- **超时 + 退避**：Go job 硬超时（context 检查）、Python 软超时；指数退避/封顶/抖动。
- **单机并行 + Go 并发**：`Step(needs)` 表达 DAG；CPU 重活交给 Go worker 池（固定内置 primes/hash/sleep，全部 Go 原生实现，无 C++/exec/插件）。
- **Python 保底**：没有 Go 二进制/工具链时，job 步骤自动用 `PyScheduler`（同 kind/校验/输出/超时；受 GIL 限制、慢）；`open_scheduler()` 在 Go 缺失/启动失败时自动回退。

## 二、状态机（刻意保持极小）

```
pending ──run()──> running ──全部步骤完成──> done
                     │  ├─步骤失败且无降级──> failed ──run()──> 重试该步
                     │  └─步骤返回 WAITING──> waiting ──approve()──> running
                     └─done 之后再 run()：从 0 重扫，已完成的靠指纹跳过
```

## 三、核心概念

| 概念 | 作用 | 一句话 |
|---|---|---|
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → 结果 + 成本；支持 `needs`、`timeout`、`retry_delay/backoff/max_delay/jitter`、`version`；或 `fn=None, job={"kind": "primes|hash|sleep", ...}` 交给 Go |
| `Runner` | 顺序 / 并行 DAG / Go 并发 + 容错 + 持久化 | 重试/退避/降级/跳过/暂停/并行/Go 池调度 |
| `RunStore` | `state.json`（原子写）+ `steps.jsonl`（追加 journal）+ `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |
| `GoScheduler` | Go 并发 worker 池 | 固定内置 `primes/hash/sleep`（Go 原生筛法/FNV-1a/sleep）；无 C++/exec/插件；由调用方 `with`/`close()` 管理 |
| `PyScheduler` / `open_scheduler` | 纯 Python 保底 / 自动选择 | 没有 Go 也能跑 job 步骤（同输出/同校验/同超时，GIL 慢）；`open_scheduler` 优先 Go，缺失或启动失败回退 Python |

## 四、最小用法

```python
from taskflow import Runner, Step, StepResult, WAITING

def plan(payload):
    return StepResult(data={"shots": 4})

def draft(payload):
    if not (payload.get("prior") or {}).get("plan"):
        raise RuntimeError("没有计划不能写")
    return StepResult(data={"text": "草稿"}, tokens=1200, source="llm")

def review(payload):
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"ok": True}, source="manual")

steps = [Step("plan", plan), Step("draft", draft, retries=3, retry_delay=0.5, retry_backoff=2.0), Step("review", review)]
r = Runner(steps, workdir="runs/task-1", cache_dir="runs/task-1/cache")
r.run(); r.approve("内容可以"); r.run()
```

Go 并发：

```python
from taskflow import GoScheduler, Runner, Step

steps = [
    Step("plan", lambda p: {"n": 1000}, needs=[]),
    Step("p1", None, needs=["plan"], job={"kind": "primes", "n": 2000000}),
    Step("p2", None, needs=["plan"], job={"kind": "primes", "n": 3000000}),
    Step("join", lambda p: {"jobs": len(p["prior"])}, needs=["p1", "p2"]),
]
with GoScheduler("hybrid/bin/go_scheduler.exe", workers=4) as sched:
    st = Runner(steps, "runs/go-1", scheduler=sched, max_workers=4).run()
```

没有 Go 时同一任务也能跑：不传 `scheduler` → `Runner` 自动用 `PyScheduler` 保底（`source="python:primes"`）；或用 `open_scheduler("hybrid/bin/go_scheduler.exe", workers=4)` 自动在 Go/Python 间选择。

**关键行为（都有测试）**：

```
同输入重跑          已完成步骤直接跳过（幂等）；Step(version) 变化则重跑
输入/上下文变了     自动重跑（不复用过期结果）
步骤异常            按 retries 重试（可选 retry_delay/backoff/max_delay/jitter）；仍失败则 fallback；没有 → failed
每步超时            Go job：Go 端硬超时（primes 检查 context / hash 每 65536 次检查 / sleep 可取消），覆盖 job_timeout_ms
                    Python 步骤：软超时（daemon 线程 join；无法强杀，后台可能跑完）；超时走重试/降级/failed
返回 WAITING        状态落盘并退出；approve() 后继续；批准只对当步生效、不传染
缓存                Step(cache=True)+cache_dir：同 key 跨 workdir 命中（source=cache, tokens=0）；fallback 不缓存；cache_max_entries FIFO 淘汰/墓碑/compact
按需依赖            Step(needs)：只取声明前序结果；needs=[] 不取、None 全部；key 只依赖 needs+context(+version)
崩溃恢复            journal 追加 + state 原子写；坏行/半行/非法 UTF-8 行跳过；DONE 自动 compact；在途步骤最多重跑一次
单写者锁            workdir OS 文件锁（lock_timeout 重试等待）；等锁后重新读盘不重跑已完成；POSIX 删除 .lock 可绕过（按 workdir 信任边界）
并行 DAG            needs 就绪即跑，有界在途（≤ max_workers）；失败/WAITING 停提交并等在跑收尾；key 与顺序模式一致
Go 并发             Step(job={kind: primes|hash|sleep, ...})；白名单+范围校验；分发再规范化；阻塞背压；key 含 job/version
Python 保底         无 Go / 不传 scheduler 时自动 PyScheduler：同 kind/校验/输出/超时；source=python:<kind>；默认 max_workers=1；GIL 限制（慢）
Go 失败/退避        参数错误/超时/坏输出 → retries（退避期间占在途名额）→ fallback → failed；queued 步不再提交
坏编码/代理项       journal/events/cache 非法 UTF-8 行只跳过；步骤名/needs/task_id/context 含未配对代理项初始化即 ValueError
```

## 五、和现成框架的区别（为什么不用 Temporal / LangGraph）

| 维度 | Temporal | LangGraph | 本模块 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化 + Go 原生并发** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录；Go 可选组件需一次构建） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state + journal） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 2,450 行 + 可选 Go） |

**判断标准**：单机、一个人维护、成本敏感 → 这个够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已经隔离在 Runner 后面。

## 六、边界（明确不做）

```
· 本地单机：不做多用户/多租户/RBAC/UI/HTTP/跨机/高可用；Go 池由调用方管理、同时只服务一个 Runner
· Go 并发固定内置：只有 primes/hash/sleep（Go 原生实现），没有插件/外部 worker/C++ 子进程/exec/任意 argv
· Python 步骤 timeout 是软超时（线程不可强杀）；要硬超时请用 Go job（primes/hash/sleep 检查 context，无孤儿进程）
· Python 保底（PyScheduler）同样只做固定内置计算、无 exec/子进程；超时靠循环内 deadline 协作检查（到点尽快返回）；受 GIL 限制，CPU 重活比 Go 慢 1–2 个数量级（hash 10M×10 单作业 Go 0.164s vs Py 8.14s，4 并行 0.163s vs 32.9s）
· Step.version 是主动失效：不升 version 时改实现仍会命中旧结果/缓存；默认 key 与旧版一致
· workdir 状态/审批/journal/缓存无签名：有写权限者可伪造 approval/结果/缓存，或预置硬链接写穿 journal；POSIX 删除 .lock 可绕过单写者锁（Linux CI 实测）；防护靠目录 ACL/私有 workdir
· fsync=False 掉电可能丢尾部（进程被杀可恢复）；events 不自动裁剪（trim_events）；cache 默认无上限
· 大结果内联 journal/内存（GB 级存路径）；10 万步 RSS 约 162MB（含 trace.rows）；超大步骤名 >8MB 让 Go scanner 退出（fail-closed）
· 仍可用的健壮性：job 字段白名单/范围校验/分发再校验、步骤名协议转义、畸形协议/非 JSON 结果/EOF fail-closed、坏 UTF-8 行跳过、孤立代理项拒绝
```

## 七、文件清单

```
src/taskflow/__init__.py             导出
src/taskflow/runner.py               Step / Runner / StepResult / WAITING（约 1,158 行；顺序/并行/Go/Python 调度，timeout/retry_*/version）
src/taskflow/state.py                TaskState / RunStore（state.json 原子写 + steps.jsonl journal + events；坏行跳过）
src/taskflow/cache.py                Cache（上限/淘汰/墓碑/compact）
src/taskflow/trace.py                Trace（JSONL）
src/taskflow/hybrid.py               GoScheduler / open_scheduler / normalize_job / job_to_wire（约 346 行；固定内置 primes/hash/sleep）
src/taskflow/py_scheduler.py         PyScheduler（约 253 行；纯 Python 保底：primes/hash/sleep + 线程池 + 协作超时）
hybrid/go_scheduler/main.go          Go 并发池 + 固定内置 primes/hash/sleep（Go 原生；无 exec/C++）
hybrid/go_scheduler/main_test.go     5 个单测 + 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/build.ps1 / build.sh          只构建 Go（产物 hybrid/bin/ 不入库）
tests/test_runtime.py                55 个用例：幂等/重试/降级/确认/续跑/缓存/锁/needs/并行 DAG/旧格式兼容
tests/test_hybrid.py                 13 个用例：Go 并发/超时/退避/WAITING/顺序并行 key/缓存/背压/校验/协议
tests/test_hybrid_security.py        9 个用例：job 注入/步骤名协议/可变 job/畸形协议/异常结果/坏 UTF-8/代理项/POSIX 锁
tests/test_local_extreme.py          6 个用例：Python/Go 超时、退避/封顶/jitter、version 失效、参数校验
tests/test_py_fallback.py            8 个用例：Python 保底输出、自动回退、并发 sleep、校验/超时、Runner 重试降级、open_scheduler 选择、与 Go 对拍
benchmarks/bench.py                  核心运行时基准（基线 commit 6b26899 vs 当前）
benchmarks/hybrid_bench.py           Go hash/primes 扩展、混合 DAG、幂等复跑、编排开销
benchmarks/hybrid_stress.py          Go 压力（吞吐/CPU/大 DAG/超时风暴/长作业/复用/kill Go/背压）
benchmarks/hybrid_race_check.py      Go -race 随机并发浸泡
benchmarks/hybrid_security_probe.py  信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
benchmarks/hybrid_soak.py            持续浸泡（8 分钟主 + 2 分钟 chaos）
benchmarks/local_extreme.py          本地极限（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
docs/performance.md · docs/hybrid.md · docs/security.md · docs/architecture.*
examples/demo.py · examples/hybrid_demo.py
hybrid/                              Go 并发执行池 + 构建脚本（产物 hybrid/bin/ 不入库）
```
