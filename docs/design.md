# taskflow 设计说明（单机版，v0.16.1）

> 代码在 `src/taskflow/`；运维 CLI：`python -m taskflow inspect/approve/cancel/events/trim-events/compact <workdir>`、`list <runs_dir>`；普通演示 `python examples/demo.py`；Go 内置 job 演示 `python examples/hybrid_demo.py`；C++ worker 注册成 job kind 的演示 `python examples/native_worker_demo.py`（`--no-go` 走 Python 保底）；GPU 常驻 worker 演示 `python examples/gpu_worker_demo.py --device cuda --backend cupy`（本机 RTX 3060 已验证；需 CuPy + NVIDIA 驱动；无 GPU 可 `--device cpu --backend torch`）；没有 Go 时 job 步骤自动走纯 Python 保底（`PyScheduler`）。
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
- **超时 + 退避**：Go job 硬超时（context 检查）、Python 默认软超时（`Step(process=True)` 为子进程硬超时/硬取消）；指数退避/封顶/抖动。
- **单机并行 + Go 并发**：`Step(needs)` 表达 DAG；内置算子（primes/hash/sleep）由 Go 原生执行，轻量默认。
- **可替换计算后端（通用性）**：`register_job_kind` 把任意行业 worker（C++ / CUDA / GPU / 任意可执行）注册成 job kind：oneshot（`argv(spec)`，每 job 一进程，一行 JSON）或 daemon（`worker`/`worker_args`，常驻热池长驻复用、模型只加载一次）；Go 池与 Python 保底都支持（硬超时杀**进程树**、输出上限、env 注入）；`version` 或 worker 二进制 sha256 指纹自动进 key（换 worker → 重跑/缓存失效）；内置三件套只是默认示例，编排层不绑定行业。
- **故障恢复强化（v0.12.0）**：`state.json` 损坏/被删时从 `steps.jsonl` 重放出已完成步骤（tokens/cost 从步骤汇总、task_id 由 Runner 补回），按 key 跳过已完成步骤、只补未完成；journal 坏行/半行/非法 UTF-8 跳过；写失败 fail-fast 抛 OSError；worker 崩溃风暴经 retries→fallback；Go 被杀后新调度器续跑（含 native daemon）。
- **运行级控制**：`Runner(task_timeout=秒)` / `run(timeout=秒)` 任务 deadline（停止提交新步骤 + 协议 `cancel` 取消在途 job；错误 `任务超时（Ns）`）；`token_budget`/`cost_budget_si` 超预算即 failed；`on_event(name, fields)` 事件回调；`python -m taskflow` 运维 CLI（inspect/approve/cancel/events/trim-events/compact、list）。
- **Python 保底**：没有 Go 二进制/工具链时，job 步骤自动用 `PyScheduler`（内置算子同校验/输出/超时，受 GIL 限制；native worker 以子进程方式照常执行）；`open_scheduler()` 在 Go 缺失/启动失败时自动回退。

## 二、状态机（刻意保持极小）

```
pending ──run()──> running ──全部步骤完成──> done
                     │  ├─步骤失败且无降级──> failed ──run()──> 重试该步
                     │  ├─步骤返回 WAITING──> waiting ──approve()──> running
                     │  └─pause 请求（在途收尾后）──> paused ──resume 或直接 run()──> running
                     └─done 之后再 run()：从 0 重扫，已完成的靠指纹跳过
```

## 三、核心概念

| 概念 | 作用 | 一句话 |
|---|---|---|
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → 结果 + 成本；支持 `needs`、`timeout`、`retry_delay/backoff/max_delay/jitter`、`version`；或 `fn=None, job={"kind": "primes|hash|sleep", ...}` 交给 Go |
| `Runner` | 顺序 / 并行 DAG / Go 并发 + 容错 + 持久化 | 重试/退避/降级/跳过/暂停/并行/Go 池调度 |
| `RunStore` | `state.json`（原子写）+ `steps.jsonl`（追加 journal）+ `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |
| `GoScheduler` | Go 并发 worker 池 | 内置 `primes/hash/sleep`（Go 原生）+ 自定义 native worker（argv + JSON，硬超时/输出上限）；由调用方 `with`/`close()` 管理 |
| `PyScheduler` / `open_scheduler` | 纯 Python 保底 / 自动选择 | 没有 Go 也能跑 job 步骤（内置同输出/同校验/同超时，GIL 慢；native worker 子进程可并行）；`open_scheduler` 优先 Go，缺失或启动失败回退 Python |
| `JobKind` / `register_job_kind` | 行业扩展点 | 代码级注册自定义 kind：`normalize(job)` 校验白名单 + oneshot `argv(spec)` 或 daemon `worker/worker_args` + `env`/`version`/`startup_timeout_ms`；受信配置，不是运行期插件；worker 身份进 key |
| `python -m taskflow` CLI | 运维入口 | `inspect`（只读，JSON/文本）、`metrics [--format json|prometheus] [--out FILE]`（只读导出）、`approve --note --by [--data JSON | --data-file FILE] [--source manual]`（持单写者锁；写 `approved_by`；带 data 时人工覆盖步骤结果）、`reject --note --by`（waiting→failed，清空审批字段）、`cancel --note`（运行中写 `.cancel` 请求；waiting/paused 直接 failed）、`pause --note`（运行中写 `.pause` 请求）、`resume`（paused→running，再用脚本 run()）、`list`（只读扫描 runs 目录）、`cache-stats`、`gc`、`events --tail/--follow`、`trim-events --keep`、`compact`；不执行步骤，继续跑用调用方脚本 |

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

行业 native worker（C++ / CUDA / GPU）——注册成普通 job kind：

```python
from taskflow import register_job_kind, Step

register_job_kind("cpp_hash",
                  normalize=lambda job: {"size": int(job["size"]), "rounds": int(job["rounds"])},
                  argv=lambda s: ["hybrid/bin/cpu_worker.exe", "hash", str(s["size"]), str(s["rounds"])])
steps = [Step("h", None, needs=[], job={"kind": "cpp_hash", "size": 4096, "rounds": 3})]
```

worker 契约：argv 入口、stdout 一行 JSON、退出码 0；错误写 stderr + 非 0 退出；Go 池/Python 保底都硬超时杀进程树、输出有上限（默认 1MiB/64KiB stderr）、不走 shell。常驻（daemon）模式用 `register_job_kind(..., worker=..., worker_args=..., mode="daemon", env=..., version=...)`：worker 启动打印 `{"op":"ready"}`，之后每 job 收 `{"op":"run","id","spec"}`、回 `{"op":"result","id","ok","data|error"}`，热池复用（模型/显存初始化只做一次），超时/崩溃/洪泛丢弃重起。详见 `docs/hybrid.md`。

**关键行为（都有测试）**：

```
同输入重跑          已完成步骤直接跳过（幂等）；Step(version) 变化则重跑
输入/上下文变了     自动重跑（不复用过期结果）
步骤异常            按 retries 重试（可选 retry_delay/backoff/max_delay/jitter）；仍失败则 fallback；没有 → failed
每步超时            Go job：Go 端硬超时（primes 检查 context / hash 每 65536 次检查 / sleep 可取消），覆盖 job_timeout_ms
                    Python 步骤：默认软超时（daemon 线程 join；无法强杀，后台可能跑完）；`Step(process=True)` 在独立子进程执行，超时/取消/任务结束杀子进程树（硬超时）；超时走重试/降级/failed
返回 WAITING        状态落盘并退出；approve() 后继续；批准只对当步生效、不传染
条件分支              Step(when=cond)：False 时跳过并记 ok=True/skipped=True/source=skipped/data=None 的已完成条目；下游取 None；when 异常走重试/降级；不参与 key（复跑不再求值）；缓存命中不求值
动态 fan-out          Step(fanout=items_fn, fanout_workers=N)：运行时按 payload 展开 items，并发调用 fn（payload 附 item/index/total），按序聚合 data 列表（source=fanout，tokens/cost 求和）；空 items→[]；任一 item 异常/WAITING 外层重试/降级；整批是单个幂等/缓存单元；仅 Python 步骤
子工作流              Step(subflow=Step 列表或 spec(payload)->list[Step])：嵌套 Runner 在 <workdir>/subflows/wf-<sha1(name)[:12]>/ 独立 state/journal/trace/cache；子 context=父 context+prior（不含审批字段）；data={子步骤名: data}、成本累加、source=subflow；子 WAITING 向上传播、父 approve 转发 note/by；子失败走父重试/降级；父幂等复跑不再执行子工作流
缓存                Step(cache=True)+cache_dir：同 key 跨 workdir 命中（source=cache, tokens=0）；fallback 不缓存；cache_max_entries 按 cache_policy（fifo 默认/lru）淘汰、墓碑/compact；可选 cache_ttl_seconds 过期、cache_max_entry_bytes 单条上限；CLI cache-prune 清理
按需依赖            Step(needs)：只取声明前序结果；needs=[] 不取、None 全部；key 只依赖 needs+context(+version)
崩溃恢复            journal 追加 + state 原子写；坏行/半行/非法 UTF-8 行跳过；DONE 自动 compact；在途步骤最多重跑一次
单写者锁            workdir OS 文件锁（lock_timeout 重试等待）；等锁后重新读盘不重跑已完成；POSIX 删除 .lock 可绕过（按 workdir 信任边界）
并行 DAG            needs 就绪即跑，有界在途（≤ max_workers）；失败/WAITING 停提交并等在跑收尾；key 与顺序模式一致
Go 并发             Step(job={kind: primes|hash|sleep, ...})；白名单+范围校验；分发再规范化；阻塞背压；key 含 job/version
Python 保底         无 Go / 不传 scheduler 时自动 PyScheduler：内置算子同 kind/校验/输出/超时；source=python:<kind>（native 仍是 native:<kind>）；默认 max_workers=1；内置算子受 GIL 限制（慢）
Native worker       register_job_kind(name, normalize, argv|worker, mode, env, version)；oneshot argv 一行 JSON 或 daemon 热池（ready/run/result/shutdown，同 PID 复用）；硬超时杀进程树 + 输出上限 + env 注入；source=native:<kind>；缺二进制/超限/非 0 退出/非 JSON → 失败（可重试/降级）
worker 身份           version 或 worker 二进制 sha256 前 16 位进入 key（native_identity）；换 worker/version → 重跑/缓存失效；未设身份的自定义 kind 与内置 key 不变
任务超时/取消          task_timeout / run(timeout=)；到点停止提交新步骤 + Go 协议 cancel 取消在途 job；并行/混血在跑 Python 线程软放弃；顺序模式步骤间检查；error=任务超时（Ns）；同一调度器可继续用
成本预算              task 级 token_budget / cost_budget_si + Step 级单步预算；run 开始前与步骤落盘后检查累计，超限 → failed（成本超预算：… / 步骤 x 超预算：…），不再提交新步骤；并行/混血软放弃在跑 Python 线程并取消在途 job，尽快收尾；预算失败粘性，同预算重跑仍 failed
事件回调              on_event(name, fields) 默认同步；on_event_async=True 在 run() 内后台线程按序派发（结束前排空）；异常被吞并写 trace（event_callback_error）；不改变 task 结果
等待超时              wait_timeout：waiting 超过上限后，下一次 run()/approve() 收尾为 failed（等待人工确认超时（Ns））；基于进入 waiting 的 state.updated；非后台定时器
审批拒绝              reject(note, by)：waiting → failed（error=人工拒绝[：note]），清空 waiting/审批字段并写 rejected+failed 事件/trace；之后重新 run() 可再次进入 waiting；approve/reject 的 by 记入事件/trace（approve 写 waiting_input.approved_by）
审批修改数据          approve(note, by, data=..., source="manual") / CLI approve --data/--data-file：恢复时不执行该步 fn/job，直接以 data 作为结果落盘（source=manual，条目 manual/manual_by/manual_note，写 manual_override 事件/trace）；下游 prior 读到修订值；优先于缓存且不写缓存；data 须可 JSON 序列化；不带 data 保持原行为
指标与缓存查看        Runner.metrics() 返回 JSON 指标快照；Runner.metrics_prometheus() 与 CLI metrics 导出 Prometheus 文本（--out 原子写文件）；CLI cache-stats 只读查看缓存条目/字节数
审批通知              Runner(notify_url=..., notify_timeout=5.0, notify_events=None)：默认在 wait/approve/rejected 时 POST JSON webhook（含 event/task/step/note/by）；失败/非 2xx 只写 trace notify_error，不阻塞不影响任务；notify_events 可含 done/failed/paused/cancelled 等
可观测性保留          events_max 自动裁剪 events.jsonl（每 N 条触发，最多约 2×）；trace_max_rows 限制内存 trace.rows 最近 N 条（文件仍完整）
运维 CLI              inspect（只读）/ approve（持锁写批准+approved_by，可选 --data/--data-file 人工覆盖结果；非 waiting 返回 1）/ reject（持锁拒绝 waiting→failed；非 waiting 返回 1）/ cancel（运行中写 .cancel；waiting/paused 直接 failed；未运行返回 1）/ pause（运行中写 .pause；已 paused 返回 0）/ resume（paused→running）/ list（只读扫描 runs 目录）/ cache-stats（只读）/ cache-prune（缓存清理，默认预览）/ gc（默认预览；--apply 删除符合状态/年龄的旧任务，busy 跳过）/ events --tail/--follow / trim-events / compact；错误目录返回码 2
故障恢复              state.json 损坏/删除 → 优先从 state.json.bak 恢复任务级字段并叠加 journal；备份也坏 → 从 steps.jsonl 重放步骤（任务级丢失）；按 key 跳过已完成（不重复执行/扣费）；journal 坏行/半行/非法 UTF-8 跳过；写失败 fail-fast 抛 OSError；崩溃 worker 重起；Go 进程运行期意外退出 → 首次自动回退 PyScheduler 并重提交在途 job（scheduler_fallback 事件/trace，至少一次语义），再次退出才 failed；kill Go 后新调度器同 workdir 仍可恢复
daemon 热池          ok=false 后复用；超时/坏 JSON/崩溃/洪泛丢弃重起；4 并发各占一个 worker；启动超时/坏 ready → 失败；进程树回收（Windows taskkill /T /F，POSIX 进程组）；可选 daemon_idle_ms 空闲回收（默认 0 关闭）；daemon worker 可选 progress/heartbeat/partial（协议 v2：ready 声明 protocol=2，run 对 v2 附 protocol；heartbeat 续期超时）转发为 step_progress/step_heartbeat/step_partial 事件/trace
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
| 学习/维护成本 | 高 | 中 | 低（约 5,562 行 + 可选 Go/C++） |

**判断标准**：单机、一个人维护、成本敏感 → 这个够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已经隔离在 Runner 后面。

## 六、边界（明确不做）

```
· 本地单机：不做多用户/多租户/RBAC/UI/HTTP/跨机/高可用；Go 池由调用方管理、同时只服务一个 Runner
· 计算后端 = 内置 primes/hash/sleep（Go 原生/Python 保底）+ 代码级注册的 native worker（C++/CUDA/GPU/任意可执行）；worker 的 normalize/argv 是受信业务代码（与业务同级信任），不是运行期不受信插件；低层 submit/stdin 可传任意 argv，只对可信调用方开放
· native worker 边界：argv/spawn 直接 exec 不经 shell；硬超时杀进程树（Windows taskkill /T /F；POSIX 杀进程组；worker 故意 detached 的进程不保证回收）；stdout/常驻响应 ≤ max_output（默认 1MiB/≤64MiB）、stderr ≤64KiB，超限失败；不强制 CPU/内存/磁盘配额（容器/cgroup 或 worker 自限）；不可信输入必须经 normalize 校验后才能进 argv/request
· daemon 热池：worker 只启动一次（ready 握手 ≤ startup_timeout_ms，默认 30s）；按 (spawn, env, max_output) 分池；空闲 ≤ workers；ok=false 复用，超时/崩溃/坏响应/洪泛丢弃重起；GPU 真机已在本机验证（CuPy、PyTorch CUDA 与 CUDA C++ 三个后端在 RTX 3060 上真实执行；见 docs/gpu_verification.md 与 docs/verification.md）；Windows 原生 nvcc/MSVC 未装，CUDA C++ 在 Docker Linux 容器编译运行；--device cpu smoke 已过
· Python 步骤 timeout 默认是软超时（线程不可强杀）；要硬超时可用 `Step(process=True)`（子进程隔离、杀进程树，`fn` 须可 pickle）或 job（内置 Go 算子检查 context；native worker 到点杀进程，v0.11 起杀进程树）
· 任务级超时/外部取消/暂停是尽力而为：并行/混血在跑 Python 线程软放弃（后台可能继续跑完）；顺序模式只在步骤间检查；取消 job 后结果标记「已取消」并丢弃；预算超限会软放弃在跑 Python 线程并取消在途 job（Python 线程不可强杀）；外部 cancel/pause 通过 .cancel/.pause 请求协作完成（≤50ms 轮询），不能强杀普通 Python 步骤（`Step(process=True)` 例外：会被杀子进程树）；pause 要等在途步骤/job 收尾后才置 paused；wait_timeout 不是后台定时器，只在下次 run()/approve() 检查
· 运维 CLI 的 approve 与 Runner.approve 同语义（无鉴权，受信本地；持 workdir 单写者锁）；cancel/budget/on_event 不是安全边界
· Python 保底（PyScheduler）：内置算子无子进程、协作 deadline 超时、受 GIL 限制（hash 10M×10 单作业 Go 0.164s vs Py 8.14s，4 并行 0.163s vs 32.9s）；native worker 以子进程执行、可并行
· Step.version 是主动失效：不升 version 时改实现仍会命中旧结果/缓存；默认 key 与旧版一致
· workdir 状态/审批/journal/缓存无签名：有写权限者可伪造 approval/结果/缓存，或预置硬链接写穿 journal；POSIX 删除 .lock 可绕过单写者锁（Linux CI 实测）；防护靠目录 ACL/私有 workdir
· fsync=False 掉电可能丢尾部（进程被杀可恢复）；events 默认不自动裁剪（可用 Runner(events_max=...) 或 trim_events）；cache 默认无上限/无 TTL（可用 cache_max_entries/cache_ttl_seconds 或 cache-prune）；`gc` 默认只预览，`--apply` 删除不可恢复（只针对指定状态且超过年龄的已结束任务，busy/unreadable 跳过）
· 故障恢复边界：`state.json` 丢失/损坏时优先从 `state.json.bak` 恢复任务级字段（task_id/status/waiting/审批状态）并叠加 journal；仅当备份也不可用时才退回 journal-only（任务级字段丢失，以 Runner 参数/当前状态为准）；`state.json.bak` 与 state 同信任边界（无签名，可伪造）；fencing 依赖 key 匹配，改了 context/步骤定义会按新 key 重跑；journal 被整体删除/损坏到无有效行时只能重跑；写失败（磁盘满/权限）fail-fast 抛 `OSError`，不保证自动重试；`RunStore.load()` 对无 journal 的坏 state 且无备份时仍返回 None（上层重新开始）。
· 大结果内联 journal/内存（GB 级存路径）；10 万步 RSS 约 162MB（含 trace.rows）；trace_max_rows 可限制内存轨迹；超大步骤名 >8MB 让 Go scanner 退出（fail-closed）
· 仍可用的健壮性：job 字段白名单/范围校验/分发再校验、步骤名协议转义、畸形协议/非 JSON 结果/EOF fail-closed、坏 UTF-8 行跳过、孤立代理项拒绝
```

## 七、文件清单

```
src/taskflow/__init__.py             导出
src/taskflow/runner.py               Step / Runner / StepResult / WAITING（约 2,290 行；顺序/并行/job 调度，timeout/retry_*/version/native_identity、task_timeout/cancel、预算、on_event；state 丢失时补回 task_id）
src/taskflow/cli.py                  运维 CLI（约 829 行；inspect/metrics/approve/reject/cancel/pause/resume/list/cache-stats/cache-prune/gc/events/trim-events/compact；非 UTF-8 代码页输出不崩）
src/taskflow/__main__.py             `python -m taskflow` 入口（8 行）
src/taskflow/state.py                TaskState / RunStore（state.json 原子写 + steps.jsonl journal + events；坏行跳过；state.json 损坏/缺失时从 journal 重放已完成步骤）
src/taskflow/cache.py                Cache（上限/FIFO-LRU/TTL/单条上限/墓碑/compact，约 248 行）
src/taskflow/trace.py                Trace（JSONL；max_rows 内存上限，约 66 行）
src/taskflow/jobs.py                 内置 job 校验 + JobKind 注册表 / job_to_wire（约 305 行；oneshot/daemon、env、version/指纹、key 身份）
src/taskflow/hybrid.py               GoScheduler / open_scheduler / 协议翻译（约 335 行；内置 primes/hash/sleep + native worker + cancel/resize 协议）
src/taskflow/py_scheduler.py         PyScheduler（约 871 行；纯 Python 保底：内置算子 + native oneshot + daemon 热池 + 进程树回收 + 取消 + 协作超时 + resize）
hybrid/go_scheduler/main.go          Go 并发池 + 内置 primes/hash/sleep + native oneshot 执行（argv/超时/进程树/输出上限/env）
hybrid/go_scheduler/daemon.go        native daemon 热池（ready 握手/spawn/复用/超时丢弃/关闭）
hybrid/go_scheduler/proc_windows.go / proc_unix.go   进程树回收（taskkill /T /F 或 POSIX 进程组）
hybrid/go_scheduler/main_test.go     7 个单测（含 TestRunJobDaemon）+ 2 个 Fuzz（FuzzHash/FuzzPrimes）
hybrid/cpp/cpu_worker.cpp             C++ 参考 native worker（一次性 CLI + --daemon 常驻协议；CUDA/GPU 同一契约；g++ 构建）
hybrid/build.ps1 / build.sh          构建 Go（必需）+ C++ 参考 worker（有 g++ 时；产物 hybrid/bin/ 不入库）
tests/test_runtime.py                55 个用例：幂等/重试/降级/确认/续跑/缓存/锁/needs/并行 DAG/旧格式兼容
tests/test_hybrid.py                 13 个用例：Go 并发/超时/退避/WAITING/顺序并行 key/缓存/背压/校验/协议
tests/test_hybrid_security.py        9 个用例：job 注入/步骤名协议/可变 job/畸形协议/异常结果/坏 UTF-8/代理项/POSIX 锁
tests/test_local_extreme.py          6 个用例：Python/Go 超时、退避/封顶/jitter、version 失效、参数校验
tests/test_py_fallback.py            8 个用例：Python 保底输出、自动回退、并发 sleep、校验/超时、Runner 重试降级、open_scheduler 选择、与 Go 对拍
tests/test_native_jobs.py            7 个用例：JobKind 注册/校验、go/python 双引擎 native worker、超时重试降级、失败模式（非 JSON/非 0/洪泛）、C++ worker 注册、并行/幂等/缓存
tests/test_daemon_native.py          8 个用例：daemon 热池复用/并行/env、超时重起、失败模式（坏 JSON/崩溃/洪泛）、启动超时、worker 身份进 key、进程树回收、C++ daemon 双引擎
tests/test_control_cli.py            5 个用例：on_event 回调、成本预算、任务超时（顺序/并行/job 取消）、运维 CLI
tests/test_fault_injection.py        5 个用例：state.json 损坏/删除恢复、journal 坏行、写失败 fail-fast、worker 崩溃风暴、kill Go 续跑 native daemon
benchmarks/bench.py                  核心运行时基准（基线 commit 6b26899 vs 当前）
benchmarks/hybrid_bench.py           Go hash/primes 扩展、混合 DAG、幂等复跑、编排开销
benchmarks/hybrid_stress.py          Go 压力（吞吐/CPU/大 DAG/超时风暴/长作业/复用/kill Go/背压）
benchmarks/hybrid_cpp_fuzz.py        C++ 参考 worker 参数 fuzz（可配 ASan/UBSan）
benchmarks/hybrid_race_check.py      Go -race 随机并发浸泡
benchmarks/hybrid_security_probe.py  信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
benchmarks/hybrid_soak.py            持续浸泡（8 分钟主 + 2 分钟 chaos）
benchmarks/local_extreme.py          本地极限（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
docs/performance.md · docs/hybrid.md · docs/security.md · docs/architecture.*
examples/demo.py · examples/hybrid_demo.py · examples/native_worker_demo.py · examples/gpu_worker_cupy.py · examples/gpu_worker_torch.py · examples/gpu_worker_demo.py · examples/cuda_worker_demo.py · hybrid/cpp/cuda_worker.cu · docs/gpu_verification.md · docs/verification.md
hybrid/                              Go 并发执行池 + C++ 参考 worker + 构建脚本（产物 hybrid/bin/ 不入库）
```
