# taskflow —— 通用 Agent 运行时（单机版）

> 把「多步任务 + 崩溃恢复 + 重试 + 降级 + 人工确认 + 成本记账 + 轨迹」抽成 **零依赖的公共设施**。
> 约 1,330 行纯 Python（标准库），一个目录就是数据库，不依赖 Temporal / LangGraph / Redis / 数据库。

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

## 特性

- **纯标准库**：`cache.py / state.py / trace.py / runner.py`，约 1,330 行，无第三方依赖
- **状态机极小**：`pending → running → done / waiting / failed`，没有玄学
- **崩溃安全**：`state.json`（任务级小字段）原子写；每步结果追加进 `steps.jsonl` journal（一行 fsync，只追加不重写）；journal 尾部半行忽略，坏 `state.json` 当作没有状态不抛异常
- **幂等**：同输入重跑已完成步骤直接跳过；输入变了自动重跑
- **重试 / 降级**：`Step(name, fn, retries=3, fallback=...)`
- **人工确认**：步骤返回 `WAITING`；`approve(note)` 后从该步继续
- **按需依赖（`Step(needs=[...])`）**：只把指定前序步骤的结果放进 `payload["prior"]`，`needs=[]` 不取前序、`needs=None` 兼容旧行为（全部前序）；key 只依赖声明的 needs + context，payload 更小、无关步骤变化不触发重跑
- **单写者锁**：同一 workdir 同时只允许一个 Runner 运行（OS 文件锁，进程崩溃自动释放）；`lock_timeout=0` 时并发的第二个 Runner 立即抛 `RuntimeError`，设 `lock_timeout>0` 则最多等这么久，不再静默覆盖/丢行
- **单机并行 DAG（`max_workers=N`）**：`Step(needs=[...])` 表达依赖，就绪步骤用 `ThreadPoolExecutor` 并行执行，支持 fan-out / fan-in join；`needs=[]` 无依赖、`needs=None` 仍依赖全部前序（串行）。key 与顺序模式一致（顺序↔并行可互相续跑）；worker 只跑步骤函数，journal/state 仍由主线程单写者落盘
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

## 行为保证（都有测试钉死，55 个用例）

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
| workdir 并发 | 跑的过程中持有 OS 独占锁；第二个 Runner `run()` 立即 `RuntimeError`；完成/WAITING/失败后释放，进程崩溃由 OS 释放 |
| events 裁剪 | `RunStore.trim_events(keep_last=N)` 流式保留最近 N 条并原子重写（可选手动调用，不自动删） |
| 新任务格式（`key_scheme=2`） | `state.json` 只存任务级字段；每步数据追加进 `steps.jsonl`（含 data/data_fp）；加载时重放 journal（尾部半行跳过），增量指纹链 |
| journal 收尾压缩 | 任务 `DONE` 时自动 `compact`（每步只留最后一行；若本来无重复行则跳过重写）；也可手动 `RunStore(workdir).compact()`；运行中断/WAITING 时仍保留完整 journal |
| 旧任务格式（无 `key_scheme`） | 按 scheme=1 处理：旧 key 算法 + 内联 `state.json`，升级不强制重跑；新增步骤照常执行 |

```bash
python -m pytest tests -q      # 55 passed
```

## 性能（2026-12-30 优化前后实测）

同一台机器、同一份 `benchmarks/bench.py`，基线为 `6b26899`（旧格式），优化为 v0.4.1：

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
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → `StepResult` + 成本 |
| `Runner` | 顺序/并行 DAG + 容错 + 持久化 | 负责重试/降级/跳过/暂停/并行调度 |
| `RunStore` | `state.json`（原子写）+ `events.jsonl` | 崩溃后能接着跑的关键 |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |

`Runner(steps, workdir, task_id="task", cache_dir=None, trace_path=None, context=None, fsync=True, cache_max_entries=None, lock_timeout=0.0, max_workers=1)`；`r.run()`；`r.approve(note="")`；`r.result_of(name)`；`r.cost_summary()`。

## 为什么不直接用 Temporal / LangGraph

| 维度 | Temporal | LangGraph | 本包 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state.json） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 1,330 行） |

**判断标准**：单机、一个人维护、成本敏感 → 本包够用；团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已隔离在 `Runner` 后面。

## 边界（明确不做）

- 并行是**单机线程池 DAG**（`max_workers`）：依赖只能用 `Step(needs)` 指向写在前面的步骤（不能前向引用/成环）；`needs=None` 依赖全部前序仍串行；不做多机调度、单步超时/强制取消、优先级/抢占；CPU 密集型步骤请把重活交给子进程/外部服务（GIL）；
- 不支持跨机器调度 —— 需要时换框架，不硬造；
- 不做单步超时 —— 交给 LLM client / 外部任务自己处理；
- `state.json` 不是数据库 —— 单写者、单任务目录；多人并发要换存储。
- 缓存只按“输入指纹”命中，**不含代码版本**：改了步骤实现且输入没变时会命中旧缓存；升级步骤逻辑请换 `cache_dir` 或清掉缓存文件。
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
│  ├─ runner.py       Step / StepResult / Runner / WAITING
│  ├─ state.py        TaskState / RunStore / 原子写 / 状态常量
│  ├─ cache.py        指纹 / Cache
│  └─ trace.py        Trace（JSONL）
├─ tests/test_runtime.py   55 个用例
├─ examples/demo.py        4 步演示（重试/人工/续跑/幂等）
├─ docs/design.md          设计说明（一页讲清）
├─ docs/performance.md     性能优化前后对比 / 上限与边界 / 复现方法
├─ benchmarks/bench.py     同一份基准脚本（基线 vs 优化）
├─ pyproject.toml
├─ LICENSE (MIT)
└─ README.md
```

## 备注

- 包名 `agent-taskflow`（PyPI 上 `taskflow` 是 OpenStack 的旧包名，发布前需确认）；导入名 `taskflow`。
- 与 manju 仓库里的 `src/manju/core/taskflow/` 是同一份代码；后续如果改动，两边同步或让 manju 依赖本包。
- 状态格式（v0.4.1）：新任务 `state.json` 只放任务级字段（`key_scheme: 2`），步骤结果在 `steps.jsonl` 追加 journal，DONE 自动 compact；旧任务（无 `key_scheme`）保持旧格式兼容；Step 支持 `needs`，workdir 单写者锁（可等 timeout），cache 可设上限/淘汰，`Runner(max_workers=N)` 支持单机并行 DAG（有界在途 + O(N+E) 就绪队列）。
- 许可：MIT。
