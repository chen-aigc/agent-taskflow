# -*- coding: utf-8 -*-
"""通用 Agent 运行时：一页讲清为什么这么设计、怎么用、边界在哪。

> 代码在 `src/taskflow/`；普通演示 `python examples/demo.py`，混血演示（Python 编排 → Go 并发池 → C++ CPU）`python examples/hybrid_demo.py`。

---

## 一、要解决的问题

多步 agent 任务的真实痛点不是「模型不够聪明」，而是这四件事：

```
① 跑到一半崩了   → 前面几十次调用白花钱，只能从头再来
② 某步偶发失败   → 整个任务失败，而不是重试一次就好
③ 出问题查不到   → 只有最终结果，没有「哪一步、花了多少、为什么失败」
④ 人工要介入     → 没有「暂停等人确认」的状态，只能靠人盯着
```

这个包就是把这四件事做成**可复用的公共设施**，而不是每个业务重写一遍。

## 二、状态机（刻意保持极小）

```
pending ──run()──> running ──全部步骤完成──> done
                     │  ├─步骤失败且无降级──> failed ──run()──> 重试该步
                     │  └─步骤返回 WAITING──> waiting ──approve()──> running
                     └─done 之后再 run()：从 0 重扫，已完成的靠指纹跳过
```

## 三、核心概念（四个）

| 概念 | 作用 | 一句话 |
|---|---|---|
| `Step` | 一个可重跑的步骤 | 普通函数：输入字典 → 结果 + 成本；支持 `timeout`、`retry_delay/backoff/max_delay/jitter`、`version`（实现变更时主动失效幂等/缓存） |
| `Runner` | 顺序 / 并行 / 混血 DAG + 容错 + 持久化 | 负责重试/降级/跳过/暂停/线程池/Go 并发池调度 |
| `RunStore` | `state.json`（任务级小字段·原子写）+ `steps.jsonl`（每步结果追加 journal）+ `events.jsonl` | 崩溃后能接着跑的关键；每步 O(当前数据量) |
| `Cache` / `Trace` | 动作缓存 + 轨迹 | 贵的调用只花一次；每步都有记录 |

## 四、最小用法

```python
from manju.core.taskflow import Runner, Step, StepResult, WAITING

def draft(payload):
    if not payload.get("prior", {}).get("plan"):
        raise RuntimeError("没有计划不能写")     # 会被重试
    return StepResult(data={"text": "草稿"}, tokens=1200, source="llm")

def review(payload):
    if not payload.get("approved"):
        return WAITING                            # 暂停等人工
    return StepResult(data={"ok": True}, source="manual")

steps = [
    Step("plan", lambda p: StepResult(data={"shots": 4})),
    Step("draft", draft, retries=3, cache=True),  # 失败重试 3 次；cache=True 才走缓存
    Step("review", review),                       # 人工确认
]

r = Runner(steps, workdir="runs/task-1", cache_dir="runs/task-1/cache")
r.run()                    # → waiting
r.approve("内容可以")       # 人工确认
r.run()                    # → done
```

**关键行为（都有测试）**：

```
同输入重跑          已完成的步骤直接跳过（幂等），不重复扣费
输入变了            自动重跑（不会复用过期结果）
步骤抛异常          按 retries 重试；仍失败则走 fallback；没有 fallback → failed
返回 WAITING        状态落盘并退出；approve() 后从该步继续（批准只对这一步生效，不传染后续步骤）
缓存                 Step(cache=True)+cache_dir：同输入跨 workdir 命中，tokens 记 0、source=cache；默认关闭
缓存上限             cache_max_entries=N：FIFO 淘汰最旧条目（写墓碑防重启复活）；墓碑过多自动 compact，也可手动 Cache.compact()
进程被杀            下次 new Runner(...).run() 从 state.json 恢复
恢复（scheme=2）    从 0 重扫：journal 里已有且 key 一致的步骤跳过；journal 尾部半行忽略
收尾压缩（DONE）    自动 compact：每步只留最后一行；无重复行则跳过重写（大结果不重复写）；可手动 RunStore.compact()
性能                 1600 步×1KB：39s → 5.0s（默认）/ 0.29s（快速）；800 步幂等复跑：17s → 0.04s（详见 performance.md）
按需依赖            Step(needs=[...])：只取指定前序结果；needs=[] 不取、None=全部；key 只依赖 needs+context
并发                同一 workdir 同时只允许一个 Runner（OS 文件锁）；第二个 run() 立即 RuntimeError；等待者拿到锁后重新读盘，不重跑已完成步骤
锁等待               Runner(..., lock_timeout=0.0)：默认立即失败；>0 每 50ms 重试，超时仍 RuntimeError
events 裁剪         RunStore.trim_events(keep_last=N)：流式保留最近 N 条并原子重写
并行 DAG            Runner(..., max_workers=N)：按 Step(needs) 依赖就绪即跑（fan-out/fan-in），needs=None 仍依赖全部前序；key 与顺序模式一致
并行失败/等待       有界在途（≤max_workers）；抛异常/WAITING 后停提交、只等在跑收尾并记录已完成，最终 failed/WAITING；approve 后跳过已完成只补跑剩余
混血                 Step(name, fn=None, job={kind: cpp|go|sleep, ...})：job 提交给常驻 Go 池并发执行（C++ 子进程或 Go 原生计算）；Python 仍管 DAG/key/journal/缓存/审批
混血失败/重试         Go 返回 ok=false（C++ 非零退出/超时/坏输出）按 retries 重新提交 → fallback(payload) → failed；有界在途同样不跑排队作业
混血 key             job 规格（规范化后的白名单字段）进 key：改 N/size/rounds 会重跑；max_workers=1 与 >1 key 一致；纯 Python 步骤 key 与并行模式一致
状态损坏/类型不对    当作没有状态；步骤 data 不可 JSON 化记 failed（不把状态留在 running）
```

## 五、演示脚本的输出（真实跑出来的）

```
① 第一次跑：draft 故意失败两次（演示重试），然后卡在人工确认
   [run1] 状态=waiting  cursor=2 成本=1200 tokens     draft 实际调用次数: 3
② 人工确认后继续（模拟进程重启：新建 Runner 从磁盘恢复状态）
   [run2] 状态=done     cursor=4                     plan 调用次数仍为 1
③ 再跑一遍完整流程：所有步骤已完成 → 零业务调用
   本次新增调用: {'draft': 0, 'plan': 0}
```

## 六、和现成框架的区别（为什么不用 Temporal / LangGraph）

| 维度 | Temporal | LangGraph | 本模块 |
|---|---|---|---|
| 定位 | 分布式工作流 | LLM 图编排 | **单机 + 文件持久化** |
| 部署 | 需要服务端/集群 | 库 | 零部署（一个目录） |
| 崩溃恢复 | ✅ 强 | ✅（checkpoint） | ✅ 够用（state.json） |
| 跨机调度 | ✅ | ❌ | ❌（明确不做） |
| 成本核算 | 需自己接 | 需自己接 | ✅ 每步 tokens/cost 内建 |
| 人工介入 | signal | interrupt | ✅ WAITING + approve |
| 学习/维护成本 | 高 | 中 | 低（约 2,170 行 + 可选 Go/C++） |

**判断标准**：单机、一个人维护、成本敏感 → 这个够用；
团队 >2 人、要跨机、要可视化编排 → 换 Temporal，接口已经隔离在 Runner 后面。

## 七、边界（明确不做）

```
· 并行是单机线程池 DAG（max_workers）：needs 只能指向写在前面的步骤（无环）；needs=None 仍串行；不做多机/单步超时/抢占；CPU 密集重活交给子进程/外部服务
· 混血是单机常驻 Go 池 + 每作业一个 C++ 子进程：需要本机 g++/go 构建 hybrid/bin/（产物不入库）；GoScheduler 由调用方管理、同时只服务一个 Runner；job 只支持白名单 primes/hash/sleep（不接受任意 argv/shell）；C++ 超时由 Go 侧 job_timeout_ms 控制；Python 步骤仍受 GIL；协议为内部 JSON Lines，无版本协商
· 安全边界（v0.6.0）：workdir/状态/审批/缓存按受信本地文件处理（无签名/MAC，有写权限者可伪造 approval、伪造 journal/cache 或预置硬链接写穿 journal）；GoScheduler.submit()/Go stdin 是低层执行原语（任意 bin+args），仅 Step(job=...) 走白名单；worker stdout 1MiB / stderr 64KiB 上限、job 分发时重新校验；坏的 UTF-8 行只跳过该行，孤立代理项初始化即拒绝；POSIX 删除 .lock 可绕过单写者（Linux CI 实测），锁不是安全边界；C++/Go 参数 fuzz、race 浸泡与 20 分钟 soak 见 docs/security.md 第 10/11 节
· 每步超时（v0.6.0）：job 步骤由 Go 硬超时（cpp 杀进程 / go hash 可中断 / sleep 可取消，Step.timeout 覆盖 job_timeout_ms）；Python 步骤是软超时（线程无法强杀，后台线程可能跑完并继续产生副作用）；超时走 retries → fallback → failed
· 不支持跨机器调度 —— 需要时换框架，不硬造
· 不做单步超时 —— 交给 LLM client / 外部任务自己处理
· state.json 不是数据库 —— 单写者、单任务目录；多人并发要换存储
· 新任务（key_scheme=2）用 steps.jsonl 追加 journal + 增量指纹链；旧任务保持旧格式兼容（旧格式仍 O(N²)）
· journal 只追加：同一步重跑追加新行、加载最后一行生效；DONE 自动 compact 压回每步一行，运行中途可手动 compact
· fsync 可选：Runner(..., fsync=True) 默认掉电安全；fsync=False 去掉 os.fsync（进程被杀可恢复，掉电可能丢尾部/重跑）
· scheme=2 跳过已完成步骤时只算 key/链，不构造 prior payload；step 结果只序列化一次（同一份 JSON 文本算 data_fp + 写 journal）
· 并发写同一 workdir 由 workdir 锁强制单写者：默认立即拒绝；可设 lock_timeout 等待（仍不排队/不落任务），要并发拆 workdir 或换存储/调度
· events.jsonl 不自动裁剪，可手动 trim_events(keep_last=N)；cache 默认无上限，设 cache_max_entries 才淘汰，可手动 Cache.compact()
```

## 八、已接过的业务（示例）

### 狼人杀（已接）

```
game/runtime.py 是兼容层：ActionCache / Trajectory → 底层用 Cache / Trace
game/engine.py 的 _ask：命中缓存直接返回、空返回重试一次
cli.py --cache-dir：同一局重放 → 零调用、结果一致（实测 28 次调用 → 0）
```

### 漫剧管线（下一步）

```
把 orchestrator 的「出图 / 出视频 / 配音 / 配乐 / 剪辑」各段包成 Step：
  · 每段返回 StepResult(tokens=..., cost_si=...) —— 成本账本自动汇总
  · 已有的断点续跑逻辑可以换成 Runner 的幂等跳过（减少一套状态码）
  · 「人工审核通过再继续」→ 一个 WAITING 步骤，不用前端轮询自己判断
风险：管线的状态文件格式已固定，迁移要写兼容层（先双写再切换）
```

## 九、文件清单

```
src/taskflow/__init__.py   导出
src/taskflow/runner.py     Step / Runner / StepResult / WAITING
src/taskflow/hybrid.py     GoScheduler / job 规格校验与协议翻译
src/taskflow/state.py      TaskState / RunStore（state.json 原子写 + steps.jsonl 追加 journal）
src/taskflow/cache.py      Cache（含旧格式兼容）
src/taskflow/trace.py      Trace（JSONL 轨迹）
tests/test_runtime.py                55 个用例：幂等/重试/降级/确认（多关卡隔离）/续跑/输入变更/状态校验/缓存（含上限淘汰）/journal/compact/fsync/深嵌套/needs/并发锁（含 timeout）/events 裁剪/并行 DAG（含有界在途）/旧格式兼容
tests/test_hybrid.py                 13 个用例：端到端 DAG/哈希对拍/Go 池与 C++ 并发/重试降级/有界失败/规格变更重跑/WAITING/顺序并行 key/缓存/超额提交背压/校验/协议失败
tests/test_hybrid_security.py        11 个用例：job 字段注入/步骤名协议注入/shell 元字符路径/可变 job 分发再校验/输出上限/畸形 Go 协议/异常结果 fail-closed/坏 UTF-8 行/孤立代理项/POSIX 锁边界（Windows skip）
tests/test_local_extreme.py          6 个用例：Python/job 超时与 fallback、Python/job 退避/封顶/jitter、version 失效（顺序↔并行 key、cache、job）、参数校验
benchmarks/bench.py                  同一负载基准（基线 commit 6b26899 vs 当前）
benchmarks/hybrid_bench.py           混血基准（顺序 vs Python 线程池 vs Go 池；Go 原生扩展；幂等复跑；编排开销）
benchmarks/hybrid_stress.py          混血压力测试（吞吐/CPU 饱和/大 DAG/超时风暴/长作业/复用泄漏/kill Go/背压）
docs/hybrid_stress_results.json      最近一次压力测试结果（可复现）
benchmarks/hybrid_security_probe.py  安全探针（输出洪泛内存 + 信任边界 PoC）
benchmarks/hybrid_race_check.py      Go race detector 并发检查（140 作业）
benchmarks/hybrid_cpp_fuzz.py        C++ 参数 fuzz（36 边界 + 200 随机；可配合 ASan/UBSan）
hybrid/go_scheduler/main_test.go     Go 单测（5 个）+ Fuzz（2 个）
benchmarks/hybrid_soak.py            持续浸泡（混合 DAG/重试/审批/缓存/chaos/资源采样）
benchmarks/local_extreme.py          本地极限基准（10 万步/深链/宽 DAG/大结果/混血高吞吐）
docs/local_extreme_results.json      本地极限基准结果
docs/hybrid_soak_results.json        20 分钟主浸泡结果
docs/hybrid_soak_chaos_results.json  3 分钟高频 chaos 专项结果
docs/hybrid_security_results.json    最近一次安全探针结果
docs/security.md                     安全测试报告（威胁模型/测试矩阵/已修/残余风险）
docs/performance.md                  优化前后对比、剩余上限、复现方法
docs/hybrid.md                       混血架构/协议/安全/基准/边界
examples/demo.py                     4 步任务的完整演示
examples/hybrid_demo.py              混血演示
hybrid/                              Go 并发执行池 + C++ CPU worker + 构建脚本（产物 hybrid/bin/ 不入库）
```
