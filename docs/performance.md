# 性能与上限（2026-12-30 优化前后对比）

> 基线：v0.1.1（commit `6b26899`，旧格式：步骤数据内联在 `state.json`，每步整份重写；key 每次对全部 prior 做 JSON 指纹）
> 优化：v0.6.0（上一行全部 + 本地极致增强（Step 超时/重试退避抖动/version 失效）+ 本地极限基准（10 万步/2 万 Go 作业/1000 C++ 作业），见 `docs/hybrid.md`、`docs/security.md`）
> 环境：Windows 11 / Python 3.12 / 本地 SSD / 单进程；同一台机器、同一份基准脚本（`benchmarks/bench.py`）跑。
> 时间绝对值随机器变化；看同一行的倍数即可。

## 一、总览

| 负载 | 优化前 | 优化后·默认（fsync=True） | 极致档（fsync=False） | 默认提速 / 极致提速 |
|---|---:|---:|---:|---:|
| 200 步 × 1KB | 1.278s | 0.597s | **0.027s** | 2.1× / 47× |
| 400 步 × 1KB | 3.557s | 1.166s | **0.043s** | 3.1× / 83× |
| 800 步 × 1KB | 11.256s | 2.402s | **0.103s** | 4.7× / 109× |
| **1600 步 × 1KB** | **39.004s** | **4.962s** | **0.288s** | **7.9× / 135×** |
| 200 步 × 100KB | 18.548s | 0.759s | **0.139s** | 24.4× / 133× |
| 800 步已完成、幂等复跑 | 17.171s | 0.038s | **0.029s** | 452× / 592× |
| 单步 50MB 结果（run / 幂等复跑） | 0.598s / 0.762s | 0.444s / 0.309s | 0.416s / **0.290s** | 1.3× / 2.5×（JSON 主导） |
| 200 个串行 WAITING gate（approve+run） | 5.696s | 4.067s | **1.333s** | 1.4× / 4.3× |
| 1600 步 `RunStore.load()` | 0.012s | 0.019s | 0.019s | 0.6×（略慢：要扫 journal） |

- 优化前 1600 步耗时是 800 步的 3.5 倍（超线性，O(N²)）；优化后默认档约 2.1 倍，**接近线性**（每步一次 journal fsync ≈ 3ms，本机）。
- `fsync=False` 快速档去掉逐步 fsync：1600 步约 **0.29s**（每步约 0.18ms）。
- 800 步「零调用复跑」从 17s 降到 **0.04s**（默认）/ 0.03s（快速）。
- 总磁盘占用基本不变（1600 步 ×1KB ≈ 2.15MB），只是从「一个不断重写的大 `state.json`」变成「小 `state.json` + 只追加的 `steps.jsonl`」。
- 200 gate 默认档仍 4.1s（每次 approve+run 仍写几次小文件）；快速档 1.3s。正常几十个 gate 无感。

## 二、优化前瓶颈（800 步 cProfile）

| 热点 | 占比（cProfile 含开销） | 原因 |
|---|---:|---|
| `RunStore.save()` | ~24.5s / 26.8s | 每步 `dataclasses.asdict` 深拷贝全部步骤 + `json.dumps` 整份状态 + fsync + 原子替换 |
| `fingerprint()` | ~1.45s | 每步把前面所有结果重新 JSON 序列化 |

即：**写入量 = 数据量 × 步数 ≈ O(N²)**；1600 步 ×1KB 时累计序列化/写盘约 1.3GB。

## 三、优化做法（`key_scheme=2`，新任务自动启用）

1. **`state.json` 变小**：只存 `task_id / status / cursor / waiting_* / approved_* / error / created / updated / key_scheme`（< 1KB），只在 run 开始、WAIT、failed、approve、done 等状态切换时写。
2. **`steps.jsonl` 追加式 journal**：每完成一步追加一行 `{"name": 步骤名, "state": {key, ok, data, data_fp, tokens, cost_si, attempts, source, ts, error}}`；只追加不重写，单步成本 = 该步数据量；同一步重跑会再追加一行，加载时「最后一行生效」。
3. **增量指纹链**：`data_fp = fingerprint(该步结果)`；`chain = H(chain, step_name, data_fp)`；当前步 key = `fingerprint({step, ctx_fp, prior_chain})`。前序结果/输入变化 → 链变 → 后续 key 全变，语义与旧「全量 prior 指纹」一致，但每步 O(1)。
4. **恢复**：scheme=2 的任务每次 `run()` 从 0 重扫——journal 里已有且 key 一致的步骤直接跳过（不执行、不写盘），所以 `state.json` 不必每步更新 cursor；journal 尾部半行被忽略，被杀时正在执行的那一步最多重跑一次（at-least-once）。
5. **旧任务不强制迁移**：`state.json` 没有 `key_scheme` 的旧任务按 scheme=1 处理（旧 key 算法 + 内联数据格式），升级后照常跳过已完成步骤；只有新任务用新格式。
6. **DONE 自动 compact（v0.2.1）**：任务完成时把 journal 压成「每步只留最后一行」；如果本来就没有重复行（首次完成 / 幂等复跑）则跳过重写，所以 50MB 大结果不会每次 DONE 都重写整份数据。也可手动 `RunStore(workdir).compact()`。

## 三·五、极致档（v0.2.2/v0.2.3；v0.3.0 增加 needs/锁）

| 优化 | 内容 | 效果 |
|---|---|---|
| **`fsync` 可选** | `Runner(..., fsync=True)` 默认保留掉电安全；`fsync=False` 只做原子写/追加（flush 到 OS 页缓存），由系统刷盘 | 长链路 1600 步 4.96s → 0.29s（约 17×） |
| **句柄复用** | `steps.jsonl` / `events.jsonl` 在 Runner 生命周期内保持打开（原来每步/每条事件 open+close+flush） | 去掉每步 2 次 open/close，事件写入快一倍 |
| **跳过步骤不构造 payload** | scheme=2 时 key 只依赖 `(step, ctx_fp, chain)`；先判断跳过/缓存命中，只有真正执行或 WAIT 时才调 `_step_input` 构造 prior dict | 800 步幂等复跑 0.10s → 0.038s；200 gate 4.58s → 4.07s（默认档） |
| **数据只序列化一次** | dict/list 结果用同一份 `json.dumps(sort_keys)` 文本同时算 `data_fp` 与拼 journal 行（原先 校验/指纹/写 journal 三次 dumps） | 50MB 单结果 run 0.76s → 0.44s；200×100KB 1.11s → 0.76s |

### 快速档 `fsync=False` 的一致性边界（已实测）

- **进程被 kill**（段错误/任务管理器结束，OS 页缓存还在）：`steps.jsonl` 已写行 / `state.json` 原子替换都在；kill 测试两次（0.4s / 1.0s）恢复后 30/30 步齐全，只是**正在执行的那一步重跑一次**（at-least-once，与 fsync=True 一致）。
- **掉电 / OS 崩溃**：页缓存里未刷盘的数据可能丢失；`state.json` 若未刷盘可能损坏 → `RunStore.load()` 当没有状态，从第 0 步重跑（journal 半行/坏行跳过）；不会把数据写坏，但会多花重跑的钱。要求掉电零重复就保持默认 `fsync=True`。
- `compact` 重写 journal 也遵守 `fsync` 选项；`fsync=False` 时同样建议任务 DONE 后再归档备份。

## 四、收尾压缩效果（200 步 × 1KB，改 context 反复重跑）

| 时机 | 目录大小 |
|---|---:|
| 首次跑完 | 268 KB |
| 改 context 重跑第 2 次后（自动 compact） | 291 KB（不压缩约 538 KB） |
| 再跑第 3 次后 | 315 KB（增长来自 `events.jsonl` 每次 200 条事件，约 +24KB/次；journal 保持每步一行） |

## 五、当前状态与边界（优化后仍在）

| 项 | 现状 | 缓解方式 |
|---|---|---|
| 长链路 | **≈线性**：默认每步一次 journal fsync（1600 步约 5s）；`fsync=False` 约 0.3s | 换 Linux SSD 一般更快；要极致用快速档（接受掉电丢尾部） |
| 每步 payload | 默认仍拿**前面所有结果**的 `prior`（引用，不深拷贝）；`Step(needs=[...])` 可只取指定前序结果（needs=[] 不取），payload 与 key 都只依赖声明的依赖 | 对大 prior 的步骤显式写 `needs=[...]`；注意 context 变化仍会重跑所有步骤 |
| 大结果 | 数据仍在 journal 内联；50MB 单结果/幂等复跑约 0.42~0.44s/0.29~0.31s（JSON 主导），内存峰值约 2.5×；DONE 无重复行跳过 compact 重写 | 约定大产物只存路径/URL，不把二进制/大 JSON 放 `StepResult.data` |
| 并发写同一 workdir | **已强制单写者**：Runner.run() 持 OS 文件锁；默认第二个立即 `RuntimeError`，`lock_timeout>0` 可等（跨进程实测 A 被拒、B 正常完成 20 步、无丢行）；完成/WAITING/失败/崩溃自动释放；不排队 | 要并发拆 workdir 或换存储/调度；可用 `lock_timeout` 容忍短暂占用 |
| 崩溃语义 | at-least-once：正在执行的一步可能重跑一次；`fsync=False` 掉电可能丢尾部（重跑补齐，不写坏） | 步骤副作用做幂等；要掉电零重复用 `fsync=True`（默认） |
| events.jsonl | 每条事件写入后 flush（无 fsync）；句柄复用后写入很快；50k 条前测读 0.13s | 长期高频重跑可定期归档 events |
| 内存峰值 | `load()/events()/Cache._load()/compact()` 已流式逐行；内存上限 = 全部步骤结果之和（`prior` 引用全部前序数据）+ 当前步数据；50MB 单结果约 2.5× | 大产物存路径；超大任务拆多个 Runner/子任务 |
| 溢出风险 | 计数用 Python 整数（无上限）；data_fp 为 80-bit 截断哈希；超深嵌套 JSON 的 `RecursionError` 已捕获 → 步骤 failed / context 初始化 ValueError | 不需要额外防溢出；注意 Python 默认递归深度与内存上限 |
| events/cache 增长 | 只追加不淘汰（steps.jsonl 已由 DONE compact 压住）；单步结果无大小上限 | 长期高频重跑归档 events；大结果不要放 data；需要时可加轮转/上限 |
| 缓存 | 仅 `Step(cache=True)` + `cache_dir`；按键命中不含代码版本；fallback/manual 不缓存；`cache_max_entries=N` 启用 FIFO 淘汰（墓碑 + 自动/手动 compact），默认无上限 | 改步骤实现时清缓存/换 cache_dir；长期运行设上限 |
| 旧任务（scheme=1） | 仍用旧格式（O(N²) 慢），兼容优先 | 如需变快可新建任务目录重跑，或后续写离线迁移脚本 |
| journal 重复行 | DONE 自动 compact；运行中途手动 `RunStore.compact()`；events.jsonl 仍随每次运行追加（很小） | 长期高频重跑可定期归档 events |

## 五·五、分支 feat/needs-and-lock 极限测试（v0.3.1）

| 场景 | 结果 |
|---|---|
| 1600 步链，每步 `needs=[上一步]` | 默认档 4.504s / 快速档 0.095s；最后一步 `payload["prior"]` 只有 `['s1598']`（不再是全部 1599 个前序） |
| 5000 步 `needs=[]`（无 prior） | 快速档 0.217s；5000 步全部 `prior` 为空；索引查找 O(len(needs)) |
| `Cache(max_entries=1000)` 写入 20000 条（每条 200B+载荷） | put 0.46s，淘汰 19000 条，活跃 1000 条；文件自动 compact 到 2964 行 / 0.6MB；重载 0.01s；最旧 key 未复活、最新 key 可读 |
| 30000 条 events → `trim_events(1000)` | 写入 0.26s（句柄复用）；裁剪 0.02s；2.51MB → 0.08MB；保留最后 1000 条（末条 `s29999`） |
| 3 个进程抢同一 workdir（`lock_timeout=10`，各 10 步 × 0.02s） | 3 个进程全部 rc=0；只有第一个执行 10 步（日志 tag 只有 a，共 10 行）；其余拿到锁后重读 state=done 幂等跳过；总耗时 0.44s；最终 state done/10 步 |
| 崩溃 + 锁（默认 / 快速档各两次 kill） | 恢复后 30/30 步齐全，仅被杀时在途步骤重跑一次；OS 自动释放被 kill 进程的锁，`.lock` 文件残留不影响恢复 |
| 全局回归 | 44 条测试全过；demo 通过；1600 步常规基准无回退 |

> 这轮极限测试中修掉一个真问题：`lock_timeout>0` 的等待者原来在 `__init__` 就读了旧 state，等锁成功后会用旧状态重跑已完成步骤；现在 `Runner.run()` 拿到锁后重新 `load()`，等待者直接按 done/幂等跳过（3 进程实测只执行一遍）。

## 五·六、单机并行 DAG 基准（v0.4.1，feat/parallel-dag）

| 场景 | 结果 |
|---|---|
| 16 个独立步骤（needs=[]，每步 sleep 0.2s），`max_workers` = 1 / 2 / 4 / 8 | 3.23s / 1.62s / 0.82s / **0.42s**（接近线性加速） |
| fan-out 50 步（各 0.05s）→ join 1 步，`max_workers=8` | 0.37s（串行约 2.5s+）；join 步骤 `prior` 拿到全部 50 个结果 |
| 1000 个独立小步骤（needs=[]，`max_workers=8`，fast 档 / 默认档） | fast 0.07s / 默认 2.88s（默认仍是每步 journal fsync 主导）；journal 1000 行完整 |
| 混合 needs=None 步骤 | 仍严格串行（依赖全部前序），与 needs 步骤混用正常 |
| 并行→顺序 / 顺序→并行 续跑 | key 完全一致，已完成步骤全部幂等跳过（测试覆盖） |
| 并行失败恢复 / 并行 WAITING | 有界在途：50 个独立步、workers=4、第 0 步失败时首次只执行 5 次调用（0 的 2 次尝试+1,2,3），未开始排队的步骤一个都没跑；恢复后只补跑剩余。WAITING 时首次只执行 4 步（在途上限），approve 后补跑剩余 47 步（测试覆盖） |
| 并行极限 | 10000 独立步（workers=16，fast）0.67s，幂等复跑 0.25s；2000 步纯串行链（needs=prev）并行模式 0.24s vs 顺序模式 0.11s（纯串行链用 max_workers=1 更快）；5 层 ×10 步全连接 DAG 0.124s；64 workers × 100 步 × 0.05s → 0.12s |
| 并行 trace/events 线程安全 | 3 worker 并发 retry/step_ok 写 trace/events，JSONL 全部可解析（测试覆盖） |
| 并行缓存 | 并发 DAG + `cache=True` 跨 workdir 全部命中，tokens 记 0（测试覆盖） |

> 并行边界：`max_workers>1` 仅支持新格式任务（key_scheme=2）；`needs` 只能引用写在前面的步骤（无环）；不做多机、单步超时/强制取消、优先级抢占；CPU 密集步骤应把重活交给子进程/外部服务（Python GIL）。结果落盘（journal/state/cache）仍由主线程单写者完成，worker 只执行 `step.fn` 与写线程安全的 trace。

## 五·七、混血基准（v0.5.0，feat/hybrid-go-cpp，2026-12-31）

环境：Windows / 16 核 / g++ 16.2.0 `-O3 -std=c++17` / Go 1.23.4；`python benchmarks/hybrid_bench.py --repeat 3`（中位数，`fsync=False`）。同一批 C++ 重活对比三种跑法：

| 场景 | Python 顺序调 C++ | Python 线程池 | 混血 Go 池 | 混血 vs 顺序 |
|---|---:|---:|---:|---:|
| C++ primes 40M × 4（4 workers） | 0.647s | 0.334s | **0.423s** | 1.53× |
| C++ hash 10M×10 × 8（8 workers） | 0.852s | 0.124s | **0.203s** | 4.20×（vs 线程池 0.61×） |
| Go 原生 hash 10M×10 × 8，workers 1/2/4/8 | — | — | 0.817 / 0.447 / 0.258 / **0.167s** | Go 池 8 vs 1 = 4.9× |
| 混合 DAG：plan → 4 C++ primes(20M) + 4 Go hash → join | — | — | **0.196s** | 结果 8 作业、C++/Go hash 一致 |
| 幂等复跑（8 步已完成任务） | — | — | **0.072s**，提交 0 次 | 零执行 |
| 编排开销：200 个 Go sleep(0) vs 200 个 Python 空步骤 | — | — | 0.101s（0.50ms/个） vs 0.029s（0.14ms/个） | Go 路径多约 0.36ms/个 |
| 端到端 demo（4 C++ primes + C++ hash + Go hash + 2 Python 步） | — | — | **0.136s**；复跑 0.058s / 0 提交 | `total_primes=997408`，hash 都是 `f64cb7694993ff25` |

结论与边界：
- C++ CPU 并行有效：hash（CPU 密集）8 并发约 4.2×；primes（筛法更吃内存带宽）4 并发约 1.5×。Go 原生 hash 在池内 1→8 workers 约 4.9×，且与 C++ 版结果逐位一致（测试对拍）。
- **纯 subprocess 编排场景，混血不比 Python 线程池快**（hash 8 作业：0.203s vs 0.124s）：Go 启动约 40–60ms + 多一跳 JSON 协议；混血价值在统一并发池、Go 原生计算与 C++ 重活、Python 状态/幂等/审批的分工，不是替代线程池调子进程。
- 并发上限：Python 步骤 + Go 作业合计 ≤ `max_workers`；Go 池容量 `GoScheduler(workers=N)`（默认 CPU 核数）；C++ 每个作业一个子进程，超时 `job_timeout_ms`（默认 10 分钟）由 Go 杀掉进程。
- 失效语义：C++ 非零退出/超时/输出非 JSON → `retries` 重新提交 → `fallback` → `failed`；失败/WAITING 后不提交排队作业（FakeScheduler 精确测试：10 步 workers=2、首步失败只提交 2 个）。
- 幂等：job 规格进 key；已完成任务重跑不调 Go/C++；`cache=True` 跨 workdir 命中；顺序（max_workers=1）与并行（>1）混血 key 一致。
- 协议/安全：JSON Lines，stdout 只写协议、stderr 只留日志；job 白名单 primes/hash/sleep，C++ 二进制绝对路径，Go 直接 exec 不经 shell、不传任意 argv。
- 仍未做：多机/分布式、Go 池跨 Runner 共享/自动重启、Python 步骤单步超时、二进制入库、C++ 二进制版本进 key。

## 五·八、混血压力测试（v0.5.1，feat/hybrid-go-cpp，2026-12-31）

命令：`python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`（Windows 16 核，已构建 `hybrid/bin/`；每项断言状态/计数/哈希/无残留/线程与事件队列归零，结果 JSON 入库）。

| 场景 | 结果 |
|---|---|
| 吞吐 2000 × Go sleep(0)，workers 4/8/16/32/64 | 0.308 / 0.312 / 0.291 / 0.324 / 0.306s（6.2k–6.9k jobs/s）；journal 2000 行；q=0、pump=0 |
| 吞吐 10000 × Go sleep(0)，workers=64 | **1.263s（7,916 jobs/s）**；journal 10000 行；Go RSS 6.9→12.7MB |
| CPU 饱和 200 × C++ hash(5M×5)，workers 8/16/32 | 1.288 / 1.143 / 1.016s（155 / 175 / 197 jobs/s；3.9 / 4.4 / 4.9 GB FNV/s）；hash 全部 `746ea2f6011bf625`；Go RSS ≤17MB |
| 长作业 16 × C++ hash(50M×10)，workers=8 | **1.098s**；hash 全部 `71ec72cd48b2b325`；Go RSS 6.3→11.7MB |
| 大 DAG plan → 500 × Go sleep(2ms) → join，workers=32 | 首次 0.171s 提交 500；改 1 个作业规格后重跑 0.081s，仅重提 1 个、join 重算第 2 次；journal 502 行 |
| 混合 DAG 6 Python(50ms) + 300 Go sleep(2ms) + 100 C++ hash(0.5M×5) → join，workers=32 | **0.418s**；407 步、提交 400；join prior 406 项、100 个 hash 全对；journal 407 行 |
| 超时风暴 24 × C++ primes(80M)，`job_timeout_ms=40`，workers=8 | 首次 0.152s `failed`，只提交 8 个，error=`p00: cpp 超时（40ms）`，0.4s 后残留 0；正常超时恢复 4.325s `done`、提交 24、24 步齐全 |
| 调度器复用 100 轮 × 100 sleep(0)（同一 GoScheduler，workers=16） | 提交 10000；每轮中位 90.86ms；Go RSS 7.0→12.1MB，约 1 万作业后稳定在 ~12MB（另测 200 轮/2 万作业 11.9–12.4MB，无泄漏）；线程：基线 1 → 运行中 3（2 个 Go 读线程）→ close 后 1；每轮 q=0、pump=0 |
| kill Go 中途（16 workers，64 × C++ hash 50M×10 长作业） | Runner 0.28s 返回 `failed`（`Go 调度器意外退出：进程已退出`）；强杀时在跑的 16 个 C++ 子进程成孤儿但自然跑完，1.5s 后残留 0 |
| 超额提交背压：Go workers=4，Runner `max_workers=1500`，1300 × sleep(2ms) | **0.834s**、`done`、1300 步/提交/journal 齐全 |

**压力测试发现并修复的问题（v0.5.1）**：旧实现中 Go `jobs` channel（容量 1024）满时直接返回 `ok=false, error="提交队列已满"`，当 `Runner.max_workers` 远大于 Go 池时会误判作业失败。A/B 实测：旧二进制 `1300 × sleep(1ms), workers=1, max_workers=1500` 在约 `b1035` 处 `failed`，`1300 × sleep(2ms), workers=4, max_workers=1500` 在约 `b1056` 处 `failed`；改成**阻塞提交（背压）**后两场景分别在 1.85s / 0.83s 全部 `done`。新增回归测试 `test_hybrid_backpressure_when_max_workers_exceeds_pool`（1200 作业、1 worker、`max_workers=1500`），测试 67 → **68**。

**仍是边界**：强杀 Go 时在跑 C++ 子进程不会自动回收（会跑完自然结束）；Go 侧阻塞提交依赖 Python 的 pump 线程持续读 stdout（Runner 路径满足；低层手写协议需自行读取结果）。

**v0.5.2 安全加固（不计入吞吐）**：worker 输出上限 stdout 1MiB / stderr 64KiB；64MiB stdout 洪泛从旧 Go 峰值 RSS **457.6MB** / 0.81s `ok=true`，降到 **11.4MB** / 0.17s 失败；`job_to_wire` 分发时重新规范化可变 `Step.job`。安全测试 7 条、威胁模型与残余风险见 `docs/security.md`。

**v0.5.3 健壮性加固**：journal/events/cache 逐行解码，非法 UTF-8 行只跳过该行（不再整份状态丢失或抛异常）；步骤名/task_id/context 的孤立代理项初始化即拒绝。安全测试 10 条（全量 78），详见 `docs/security.md` 第 7 节。

**v0.5.4 跨平台/竞态验证（不计入吞吐）**：GitHub Actions `ubuntu-latest` 全绿（run `52801877476`；最终提交 `342b367` run `52802353375` 同样全绿）：`go vet`、Go `-race`（140 个混合并发作业，0 DATA RACE）、C++ ASan/UBSan 冒烟、全量 79 测试、GLIBCXX 加固构建 23 测试；`test_deep_nested_json_fails_gracefully` 改为解释器自适应（修复自 v0.2.3 起 Linux CI 一直失败的问题）；actions 固定 commit SHA。安全测试 11 条（全量 79：Linux 79 passed / Windows 78 passed + 1 skipped），详见 `docs/security.md` 第 9 节。

**v0.5.5 补充验证（不计入吞吐）**：C++ ASan/UBSan 下 236 例参数 fuzz（36 固定边界 + 200 随机）、Go 5 个单测 + 2 个 fuzz target（`go test -race` + 各 5s fuzz）、随机 race 浸泡 3 轮×160=480 作业（0 DATA RACE）、加固构建 236 例 fuzz + 23 测试；CI run `52803141640` 全部 success；Windows 无 sanitizer 工具链，本地用 GLIBCXX debug/assertions 跑 236 例 fuzz（bad=0）。详见 `docs/security.md` 第 10 节。

## 五·九、混血持续浸泡（v0.5.6，2026-12-31，本机 16 核）

`benchmarks/hybrid_soak.py`：每周期 fresh workdir + 共享 cache，混合 Python 步骤（重试、缓存、join）、16 个 Go/C++ 作业（sleep/Go hash/C++ hash/C++ primes）、周期 WAITING+approve、周期 fsync=True、周期 kill Go + 恢复；每 5 秒采样 Go/Python RSS 与线程数。

| 浸泡 | 规模 | 结果 |
|---|---|---|
| 20 分钟主浸泡（workers=8；每 7 周期 gate、每 20 周期 fsync、每 2500 周期 kill Go） | 10,502 周期 / 211,508 步 / 168,048 作业 | **0 失败**；1,500 个 WAITING/approve 周期、10,497 次缓存命中、4/4 次 kill Go 恢复；周期 p50 94.4ms / p95 186.7ms / max 858ms / avg 112.4ms；176.25 steps/s；Go RSS 6.3→峰值 19.8→末 18.1MB；Python RSS 24.1→25.6MB（峰值 25.8）；线程 4–7 |
| 3 分钟高频 chaos 专项（每 40 周期 kill Go，seed 99） | 1,310 周期 / 26,173 步 / 21,088 作业 | **0 失败**；**32/32 次 kill Go 恢复**；p50 98.4ms / p95 251.2ms / max 870.8ms；Go RSS 6.3→峰值 14.3MB；Python RSS 24.1→25.2MB |

说明：CI 保留短 race 浸泡（480 作业）做每次提交的快速回归；20 分钟 soak 适合本地/夜间长跑，不放进每次 push 的 CI。限制：单机、Windows、workers=8、fsync 仅 1/20 周期，未覆盖磁盘满/断电/权限错误/Python 被杀/24h 长稳；详见 `docs/security.md` 第 11 节。结果 JSON：`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。

## 五·十、本地极限基准（v0.6.0，2026-12-31，本机 16 核）

`python benchmarks/local_extreme.py --out docs/local_extreme_results.json`（全部 `fsync=False`；7 场景 0 失败；Windows / Python 3.12.10）：

| 场景 | 结果 |
|---|---|
| 100,000 独立步骤（max_workers=1，顺序路径） | **4.685s（21,347 步/秒）**；journal 100,000 行；Python RSS 75.0→161.6MB（含 10 万步 trace.rows/状态对象） |
| 20,000 独立步骤（max_workers=32，并行调度） | **1.364s（14,666 步/秒）**；RSS 159.2→161.0MB |
| 5,000 步串行依赖链（needs=[prev]，顺序） | **0.232s（21,509 步/秒）** |
| 20 层×50 全连接 DAG + join（1001 步，max_workers=32） | **0.118s（8,507 步/秒）**；join 的 prior 正好 50 项（O(N+E) 就绪队列） |
| 100 步×1MB 结果（约 100MB journal，顺序） | **0.807s**；100 行（无重复行时 DONE 不重写） |
| 20,000 个 Go sleep(0) 作业（workers=64） | **2.452s（8,156 jobs/s）**；提交 20,000、journal 20,000 行、q=0/pump=0；Go RSS 6.9→12.4MB |
| 1,000 个 C++ hash(200k×2) 作业（workers=32） | **2.828s（353.6 jobs/s）**；hash 全部 = `4ce4713a407b2125`；Go RSS 6.6→22.3MB |

说明：
- 10 万步场景接近线性：约 21k 步/秒（顺序）、14.7k 步/秒（32 线程并行，线程调度开销大于小步骤本身），未出现 O(N²) 回退；内存峰值约 162MB（其中 trace.rows 保留全部轨迹；不需要轨迹可自行清空/不传 trace_path，但内存结构仍在）。
- 与 v0.5.6 新增的 Step 超时/退避/version 默认关闭（timeout=None、retry_delay=0、version=None），对上述吞吐无影响；默认 key 与旧版一致。
- 100k/20k 是单机、`fsync=False` 的数字；`fsync=True` 默认档仍以每步落盘为主（1600 步×1KB 约 5s）。大结果 100×1MB 证明 journal 无重复写时不会二次落盘。
- 原始数据（含 RSS/耗时）在 `docs/local_extreme_results.json`。

## 六、复现

```bash
# 旧版基线（在临时目录 checkout 6b26899）
git worktree add /tmp/taskflow-old 6b26899      # 或 git archive 导出
python benchmarks/bench.py /tmp/taskflow-old/src baseline /tmp/before.json
python benchmarks/bench.py src optimized /tmp/after.json
python benchmarks/bench.py src fast /tmp/fast.json fast   # fsync=False 极致档

# 混血基准（先构建 Go/C++）
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # 或 sh hybrid/build.sh
python benchmarks/hybrid_bench.py --repeat 3
python examples/hybrid_demo.py
python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json
python benchmarks/hybrid_security_probe.py --out docs/hybrid_security_results.json

# 持续浸泡（本地/夜间；20 分钟主浸泡 + 3 分钟 chaos 专项）
python benchmarks/hybrid_soak.py --minutes 20 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 2500 --fsync-every 20 --out docs/hybrid_soak_results.json
python benchmarks/hybrid_soak.py --minutes 3 --workers 8 --seed 99 --gate-every 5 --chaos-every 40 --fsync-every 10 --out docs/hybrid_soak_chaos_results.json

# 本地极限基准（10 万步/深链/宽 DAG/大结果/混血高吞吐）
python benchmarks/local_extreme.py --out docs/local_extreme_results.json
```
