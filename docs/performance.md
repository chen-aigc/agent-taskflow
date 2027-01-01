# 性能与上限（2026-12-30 优化前后对比）

> 基线：v0.1.1（commit `6b26899`，旧格式：步骤数据内联在 `state.json`，每步整份重写；key 每次对全部 prior 做 JSON 指纹）
> 优化：v0.15.0（上一行全部 + CUDA C++ worker 真机验证：nvcc 12.4.131，Docker Linux + RTX 3060，PyScheduler 0.546s / Go 池 0.492s，幂等复跑 0 提交；ASan/UBSan 用 Docker Linux g++ 14.2 验证 236 例 bad=0）
> 优化：v0.14.0（上一行全部 + PyTorch CUDA 后端真机验证：torch 2.9.1+cu126，Go 池 2.259s / Python 保底 2.238s，幂等复跑 0 提交；GPU 测试扩到 5 条；全量验证见 `docs/verification.md`）
> 优化：v0.13.0（上一行全部 + CuPy GPU worker 真机验证：本机 RTX 3060，Go 池 0.723s / Python 保底 0.704s，6 job×2 workers 0.698s，幂等复跑 0 提交；详见 `docs/gpu_verification.md`）
> 优化：v0.12.0（上一行全部 + 故障注入与恢复（state.json 丢失从 journal 重放已完成步骤、写失败 fail-fast、worker 崩溃风暴、kill Go 续跑 native daemon）+ 长稳浸泡补充（12 分钟主 + 2 分钟 chaos）；吞吐/基准数字沿用 v0.10.0 实测），见 `docs/hybrid.md`、`docs/security.md`）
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
5. **旧任务不强制迁移**：`state.json` 没有 `key_scheme` 的旧任务按 scheme=1 处理（旧 key 算法 + 内联数据格式），升级后照常跳过已完成步骤；只有新任务用新格式。需要新格式性能/并行能力时可用 `scripts/migrate_state_v1_to_v2.py` 离线迁移（见 state-and-recovery.md §6）。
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
- **掉电 / OS 崩溃**：页缓存里未刷盘的数据可能丢失；`state.json` 若未刷盘可能损坏 → `RunStore.load()` 先尝试 `state.json.bak`，再退回 journal；备份也缺失/损坏时只剩步骤结果（任务级字段丢失，从第 0 步重扫跳过已完成）；journal 半行/坏行跳过；不会把数据写坏，但会多花重跑的钱。要求掉电零重复就保持默认 `fsync=True`。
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
| 缓存 | 仅 `Step(cache=True)` + `cache_dir`；按键命中不含代码版本；fallback/manual 不缓存；`cache_max_entries=N` + `cache_policy`（FIFO 默认/LRU）淘汰（墓碑 + 自动/手动 compact）；可选 `cache_ttl_seconds`、`cache_max_entry_bytes`；默认无上限/无 TTL | 改步骤实现时清缓存/换 cache_dir；长期运行设上限/TTL 或 `cache-prune` |
| 旧任务（scheme=1） | 仍用旧格式（O(N²) 慢），兼容优先 | 如需变快可新建任务目录重跑，或用 `scripts/migrate_state_v1_to_v2.py` 离线迁移到 scheme=2 |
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

## 五·七、Go 原生并发基准（v0.7.0，2026-12-31，本机 16 核 Windows / Python 3.12 / Go 1.23.4）

`python benchmarks/hybrid_bench.py --repeat 2`（中位数，`fsync=False`；内置算子在 Go 内实现，无子进程；自定义 native worker 见下）：

| 场景 | 结果 |
|---|---|
| Go hash 10M×10 ×8，workers 1/2/4/8 | 0.813 / 0.448 / 0.260 / **0.184s**（8 vs 1 = 4.4×；hash 全 = `e481fdedff14a325`） |
| Go primes 40M ×4，workers 1/2/4 | 0.312 / 0.194 / **0.131s**（4 vs 1 = 2.38×；count 全 = 2433654） |
| 混合 DAG：plan → 4 primes(20M) + 4 hash(10M×5) → join，workers=8 | **0.127s**；8 个作业、hash 全部一致（`cb913a1c205b6325`）、hash_bytes=200,000,000 |
| 幂等复跑 8 个 hash 作业 | **0.070s**；Go 提交 **0** 次 |
| 编排开销：200 Go sleep(0) vs 200 Python 空步骤 | 0.113s（**0.57ms/个**） vs 0.028s（0.14ms/个） |

> 与 v0.5.x 的“每作业一个 C++ 子进程”对比：C++ worker 模型下 1000 个小 hash 作业需 2.828s（进程启动开销主导）；Go 内置实现 **0.223s**（见五·十），约 12.7×——内置算子不需要子进程。v0.9.0 恢复 C++ 作为**通用 native worker 层**（C++/CUDA/GPU 等行业算子）：经 Go 池执行时同样有进程启动开销，但 GPU/重活的价值在于 worker 内部，启动开销可忽略。

### Native worker（C++ 参考 worker 注册为 `cpp_primes`/`cpp_hash`，经 Go 池；v0.9.0–v0.10.0，2026-12-31，本机 16 核）

| 场景 | Go 内置 | C++ worker | 说明 |
|---|---:|---:|---|
| hash 10M×10 ×8，workers=8 | 0.193s | 0.196s | 每作业起子进程，吞吐基本持平 |
| primes 40M ×4，workers=4 | 0.128s | 0.414s | 参考 worker 用 `vector<bool>` + 每作业进程，约 3.2× |
| `examples/native_worker_demo.py`（primes 2M/3M + hash 5M×4，3 jobs） | — | Go 池 0.106s（复跑 0.079s，提交 0）/ Python 保底 0.110s（复跑 0.072s，提交 0） | 输出一致，source=native:* |
| 200 × primes(1000) 一次性，w=1 / w=4 | — | 2.969s / 1.047s | 每 job 起进程 |
| 200 × primes(1000) 常驻 daemon，w=1 / w=4 | — | **0.160s / 0.127s** | 热池复用：**18.6× / 8.3×** |
| `examples/gpu_worker_demo.py --device cuda --backend cupy`（CuPy，2 jobs，本机 RTX 3060） | — | **Go 池 0.794s / Python 保底 0.742s**；幂等复跑提交 0；6 job×2 workers 0.698s | **GPU 真机已验证**（结果与 CPU 公式一致；含 CuPy 导入/启动/NVRTC 首次编译；见 gpu_verification.md） |
| `examples/gpu_worker_demo.py --device cuda --backend torch`（PyTorch CUDA，2 jobs，本机 RTX 3060） | — | **Go 池 2.259s / Python 保底 2.238s**；幂等复跑提交 0 | **GPU 真机已验证**（torch 2.9.1+cu126；结果与 CPU 公式一致） |
| `examples/cuda_worker_demo.py`（CUDA C++，2 jobs，Docker Linux + RTX 3060） | — | **Python 保底 0.546s / Go 池 0.492s**；幂等复跑提交 0 | **GPU 真机已验证**（nvcc 12.4.131；`backend=cuda-cpp`；结果与 CPU 公式一致） |
| `examples/gpu_worker_demo.py --device cpu`（PyTorch CPU，2 jobs） | — | Go 池 3.226s（含 torch 导入与 worker 启动）；幂等复跑提交 0 | 无 GPU 协议 smoke；PyTorch CUDA 路径已在 GPU venv 验证（2.259s / 2.238s） |

> 结论：内置轻量算子用 Go 原生最省（无子进程）；行业重活/GPU 用 native worker（C++/CUDA/GPU 同一 argv → 一行 JSON 契约）。worker 是受信代码，参数校验/白名单由注册的 `normalize` 负责。

### Python 保底执行器 vs Go（v0.8.0 起，2026-12-31，本机 16 核）

无 Go 二进制/工具链时 job 步骤自动走 `PyScheduler`（同输出/同校验/同超时，线程池受 GIL 限制）。同一批 job、同一台机器的对照（`fsync=False`，单作业除注明外；`D:\tmp\py_fallback_bench.py` / `py_fallback_bench2.py` 临时脚本）：

| 场景 | Go 池 | Python 保底 | 差距 |
|---|---:|---:|---:|
| 单作业 primes 1M | 0.084s | 0.110s | 1.3× |
| 单作业 hash 1M×2 | 0.087s | 0.237s | 2.7× |
| 单作业 primes 40M | 0.125s | 1.378s | 11× |
| 单作业 hash 10M×10 | 0.164s | 8.137s | 49.5× |
| 4 × hash 10M×10，workers=4 | 0.163s | 32.913s | 202×（GIL 串行化） |
| 8 作业混合（4 primes 1M + 4 hash 1M×2），workers=8 | 0.071s | 0.843s | 11.9× |
| 200 × sleep(0)，workers=8 | 0.102s | 0.091s | 固定开销相近 |
| Runner 不传 scheduler（自动 PyScheduler，默认 max_workers=1；primes 1M + hash 1M×2） | — | 0.269s（done，source=python:*） | 保底路径冒烟 |

> 结论：小作业/等待型作业保底够用；内置算子受 GIL 限制慢 1–2 个数量级（4 并行 hash 时 Python 线程实际串行）；自定义 native worker 在 Python 保底里是独立子进程，可并行（测试：4 并发 0.4s worker 墙钟 <1.35s）。结果 JSON、key、协议事件与 Go 一致（`tests/test_py_fallback.py` 8 条 + `tests/test_native_jobs.py` 7 条）。要吞吐请构建 Go 池。

## 五·八、Go 原生压力测试（v0.7.0，2026-12-31）

`python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json`（7+ 场景全部通过；`fsync=False`）：

| 场景 | 结果 |
|---|---|
| 2000 × sleep(0)，workers 4/8/16/32/64 | 0.338 / 0.319 / 0.325 / 0.336 / 0.318s（约 5.9k–6.3k jobs/s）；Go RSS 6.2→10.7~12.0MB |
| 10000 × sleep(0)，workers=64 | **1.267s（7,893 jobs/s）**；journal 10000 行；Go RSS 6.9→14.2MB |
| 200 × hash(5M×5)，workers 8/16/32 | **0.759 / 0.577 / 0.585s**（263/347/342 jobs/s；6.6/8.7/8.5 GB FNV/s）；hash 全 = `746ea2f6011bf625`；Go RSS ≤9.3MB |
| 大 DAG：plan → 500 × sleep(2ms) → join，workers=32 | 首次 0.142s 提交 500；改 1 个规格后 0.085s 仅重提 1 个；join 重算 2 次；journal 502 |
| 超时风暴：24 × primes(80M)，`timeout=0.04`，workers=8 | 首次 0.129s `failed`，只提交 8 个（`p01: primes 超时（40ms）`）；去掉 timeout 恢复：1.338s `done`、24 步/24 提交 |
| 长作业：16 × hash(50M×10)，workers=8 | **1.189s**；hash 全 = `71ec72cd48b2b325`；Go RSS 6.2→7.9MB |
| 混合 DAG：6 Python(50ms) + 300 sleep(2ms) + 100 hash(0.5M×5) → join，workers=32 | **0.141s**；407 步、提交 400；join 100 个 hash 全对；journal 407 |
| 同一 GoScheduler 复用 100 轮 ×100 sleep(0) | 提交 10000；每轮中位 91.35ms（首 88.34 / 末 91.08）；Go RSS 7.5→约 12.5MB 后稳定；线程 1→3（2 个 Go 读线程）→ close 后 1；q=0/pump=0 |
| kill Go 中途（16 workers，64 × hash 50M×10；P2-5 之前历史数据） | 旧行为：0.256s 返回 `failed`（`Go 调度器意外退出`）；新调度器恢复 3.31s `done`、64 步。P2-5 起首次 kill 改为自动回退 PyScheduler 并在同次 run 续跑（至少一次语义），旧数据仅作对照 |
| 超额提交背压：Go 4 workers、`Runner.max_workers=1500`、1300 × sleep(2ms) | **0.843s** `done`、1300 步/提交/journal |

## 五·九、Go 持续浸泡（v0.7.0，2026-12-31，本机 16 核）

`benchmarks/hybrid_soak.py`：每周期 fresh workdir + 共享 cache；Python 步骤（`py_a`、`py_flaky` 首失败重试、`cached` 缓存、`join` 校验）+ 16 个 Go 作业（10 sleep + 5 hash + 1 primes）；每 7 周期 `WAITING`/approve；每 20 周期 `fsync=True`；周期 kill Go + 恢复；每 5 秒采样 RSS/线程。

| 浸泡 | 周期 | 步 / 作业 | 结果 |
|---|---|---|---|
| **8 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 1500，fsync-every 20） | 4,878（normal 4,875 / waiting 696 / chaos 3） | 98,232 步 / 78,060 个 Go 作业 | **0 失败**；kill Go 3/3 恢复；缓存命中 4,874；204.65 步/秒；周期 p50 78.3ms / p95 170.6ms / max 856.6ms / avg 95.8ms；Go RSS 6.3→12.3MB（峰 13.1）；Python 25.2→26.1MB；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 941（normal 910 / waiting 157 / chaos 31） | 18,729 步 / 15,180 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 909；155.85 步/秒；周期 p50 79.6ms / p95 232.6ms / max 868.6ms / avg 122.8ms；Go RSS 6.3→7.1MB（峰 10.7）；Python 24.3→25.0MB；线程 2–7 |

- 每个正常周期：Python 步骤 `py_a` / `py_flaky`（首失败重试）/ `cached`（cache=True）/ `join`（校验全部结果）+ 16 个 Go 作业（10 × sleep + 5 × hash + 1 × primes(1M)）；`gate-every` 周期先 WAITING → approve → 继续（主浸泡 696 次、chaos 157 次）。
- chaos（P2-5 之前历史数据）：跑到一半 kill Go，旧行为下 Runner 返回 `failed`；换新 Go 调度器重跑同 workdir，补齐 12 步（约 0.85s）恢复 `done`；主浸泡 3/3、chaos 31/31 全部恢复。P2-5 起同一 run 内首次 kill 会先自动回退 PyScheduler 续跑。
- 期望值对拍：`hash_small=4ce4713a407b2125`、`hash_big=58c16223072b1225`、`primes(1M)=78498`。结果 JSON：`docs/hybrid_soak_results.json`、`docs/hybrid_soak_chaos_results.json`。

限制：单机 Windows、workers=8、作业规模偏小、fsync 仅约 1/20 周期；未覆盖磁盘满/断电/权限错误/Python 被杀/24h 长稳；不是生产级 24h soak。

### 长稳补充（v0.12.0，2026-12-31，本机 16 核；期间同机有少量编辑/构建操作）

| 浸泡 | 周期 | 步 / 作业 | 结果 |
|---|---|---|---|
| **12 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 2000，fsync-every 20） | 7,393（normal 7,390 / waiting 1,056 / chaos 3） | 148,892 步 / 118,300 个 Go 作业 | **0 失败**；kill Go 3/3 恢复；缓存命中 7,389；206.78 步/秒；周期 p50 78.0ms / p95 170.6ms / max 858.9ms / avg 95.4ms；Go RSS 6.4→12.1MB（峰 13.2）；Python 25.9→26.1MB（峰 26.7）；线程 4–7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 933（normal 902 / waiting 155 / chaos 31） | 18,567 步 / 15,052 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 901；154.68 步/秒；周期 p50 82.6ms / p95 235.9ms / max 861.6ms / avg 123.9ms；Go RSS 6.3→10.8MB（峰 10.9）；Python 24.3→24.7MB；线程 2–7 |

结果：`docs/hybrid_soak_long_results.json`、`docs/hybrid_soak_long_chaos_results.json`。仍为单机本地长跑（12+2 分钟），不是 24h；断电/磁盘满/权限错误未做长跑故障注入。

### 更长浸泡（2027-01-01，本机 16 核 Windows）

| 浸泡 | 周期 | 步 / 作业 | 结果 |
|---|---|---|---|
| **20 分钟主浸泡**（workers=8，seed=20261231，gate-every 7，chaos-every 2000，fsync-every 20） | 12,211（normal 12,205 / waiting 1,744 / chaos 6） | 245,916 步 / 195,400 个 Go 作业 | **0 失败**；kill Go **6/6 恢复**；缓存命中 12,204；restarts 6；**204.92 步/秒**；周期 p50 78.7ms / p95 171.1ms / max 863.4ms / avg 96.1ms；Go RSS 6.3→12.4MB（max 13.1）；Py RSS 25.9→26.2MB（max 26.5）；线程 2..7 |
| **2 分钟高频 chaos**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 936（normal 905 / waiting 156 / chaos 31） | 18,628 步 / 15,100 个 Go 作业 | **0 失败**；**kill Go 31/31 恢复**；缓存命中 904；restarts 31；**155.22 步/秒**；周期 p50 86.2ms / p95 215.6ms / max 867.6ms / avg 124.4ms；Go RSS 6.4→9.3MB（max 11.0）；Py RSS 24.5→25.0MB（max 25.1）；线程 2..7 |

结果：`docs/hybrid_soak_20min_results.json`、`docs/hybrid_soak_20min_chaos_results.json`。仍为单机本机（Windows 16 核）运行，**不是 24h**；断电/真实磁盘满/真实权限错误的长跑故障注入仍未做（已增加 `state.json` 模拟 ENOSPC 写失败的单元故障注入，见 `test_fault_injection.py`）。

## 五·十、本地极限基准（v0.7.0，2026-12-31，本机 16 核）

`python benchmarks/local_extreme.py --out docs/local_extreme_results.json`（`fsync=False`；7 场景 0 失败）：

| 场景 | 结果 |
|---|---|
| 100,000 独立步骤（max_workers=1，顺序路径） | **4.535s（22,050 步/秒）**；journal 100,000 行；Python RSS 75.3→162.2MB（含 10 万步 trace.rows/状态对象） |
| 20,000 独立步骤（max_workers=32） | **1.357s（14,743 步/秒）**；RSS 159.9→161.4MB |
| 5,000 步串行依赖链（needs=[prev]） | **0.250s（19,976 步/秒）** |
| 20 层×50 全连接 DAG + join（1001 步，workers=32） | **0.123s（8,121 步/秒）**；join prior 50 项 |
| 100 步×1MB 结果（约 100MB journal） | **0.789s**；100 行（无重复行时 DONE 不重写） |
| 20,000 个 Go sleep(0) 作业（workers=64） | **2.530s（7,904 jobs/s）**；Go RSS 6.9→14.0MB；journal 20000 行 |
| 1,000 个 Go hash(200k×2) 作业（workers=32） | **0.223s（4,475 jobs/s）**；hash 全 = `4ce4713a407b2125`；Go RSS 6.4→10.9MB |

说明：10 万步接近线性（约 22k 步/秒顺序、14.7k 步/秒 32 线程并行），未见 O(N²) 回退；内存峰值约 162MB（含 trace.rows 全量轨迹）。100k/20k 是 `fsync=False` 快速档；`fsync=True` 默认档仍以每步落盘为主（1600 步×1KB 约 5s）。Step 超时/退避/version 默认关闭，对吞吐无影响；默认 key 与旧版一致。

## 五·十一、P2 特性综合浸泡（2027-01-01，本机 16 核 Windows）

`benchmarks/p2_soak.py`：每周期 `seed` → `fanout`（4 items，source=fanout）→ `subflow`（2 子步骤，source=subflow）→ 1 个 Go `primes(2000)` → `join` 校验；每 5 周期插入 gate（WAITING → 本地 webhook 收到 wait/approve → approve(by=soak) 完成）；每 15 周期 kill Go 验证 P2-5 自动回退（同一次 run 完成并写 scheduler_fallback 事件）；每 20 周期 fsync=True。每周期校验 fan/sub/job 来源、join 数据、journal 行数、metrics_prometheus tokens=4/cost_si=8/steps_planned。

| 浸泡 | 周期 | 步 / 提交 | 结果 |
|---|---|---|---|
| **3 分钟 P2 综合浸泡**（workers=4，seed=20270101，gate-every 5，chaos-every 15，fsync-every 20） | 1,241（normal 1,159 / gate 166 / chaos 82） | 6,535 步 / 1,159 个 Go 提交 | **0 失败**；kill Go 自动回退 **82/82 成功**；webhook wait 166 / approve 166；metrics 校验 1,159/1,159；p50 84.1ms / p95 703.1ms / max 734.9ms；36.27 步/s；Py RSS 29.9→32.2MB（峰 32.8）；线程 3..9 |
| **2 分钟 chaos 复跑（P2-5 新语义）**（workers=8，seed=99，gate-every 5，chaos-every 30，fsync-every 10） | 875（normal 846 / waiting 145 / chaos 29） | 17,413 步 / 13,768 个 Go 提交 | **0 失败**；kill Go 自动回退 **29/29 成功**；缓存命中 845；p50 84.1ms / p95 279.7ms / max 866.6ms；145.04 步/s；Py RSS 27.7→28.8MB（峰 28.9）；Go RSS 6.3→9.5MB（峰 11.0）；线程 2..12 |

结果：`docs/p2_soak_results.json`、`docs/hybrid_soak_p2_chaos_results.json`。旧 `hybrid_soak.py` 的 chaos 分支已同步 P2-5 语义（同一次 run 自动回退完成并检查 scheduler_fallback 事件）。仍为单机本机短/中时长浸泡，**不是 24h**；断电/真实磁盘满/真实权限错误长跑仍未做（已补 state.json.bak 模拟 ENOSPC 单元注入）。

## 六、复现

```bash
# 旧版基线（在临时目录 checkout 6b26899）
git worktree add /tmp/taskflow-old 6b26899      # 或 git archive 导出
python benchmarks/bench.py /tmp/taskflow-old/src baseline /tmp/before.json
python benchmarks/bench.py src optimized /tmp/after.json
python benchmarks/bench.py src fast /tmp/fast.json fast   # fsync=False 极致档

# Go 并发组件（只需要 Go）
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # 或 sh hybrid/build.sh
python examples/hybrid_demo.py
python benchmarks/hybrid_bench.py --repeat 2
python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json
python benchmarks/hybrid_security_probe.py --out docs/hybrid_security_results.json

# P2 特性综合浸泡（fanout/subflow/webhook/metrics/Go 回退）
python benchmarks/p2_soak.py --minutes 3 --workers 4 --gate-every 5 --chaos-every 15 --fsync-every 20 --out docs/p2_soak_results.json
python benchmarks/hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs/hybrid_soak_p2_chaos_results.json

# 持续浸泡（本地/夜间；8 分钟主 + 2 分钟 chaos）
python benchmarks/hybrid_soak.py --minutes 8 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 1500 --fsync-every 20 --out docs/hybrid_soak_results.json
python benchmarks/hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs/hybrid_soak_chaos_results.json

# 本地极限基准（10 万步/深链/宽 DAG/大结果/Go 高吞吐）
python benchmarks/local_extreme.py --out docs/local_extreme_results.json

# native worker（C++ 参考 worker 注册为 job kind；Go 池 / Python 保底）
python examples/native_worker_demo.py
python examples/native_worker_demo.py --no-go
python benchmarks/hybrid_cpp_fuzz.py --bin hybrid/bin/cpu_worker --iterations 200 --seed 20261231

# GPU 常驻 worker（本机 RTX 3060 已验证；需 pip install cupy-cuda12x nvidia-cuda-nvrtc-cu12 nvidia-cuda-runtime-cu12 nvidia-cublas-cu12）
python examples/gpu_worker_demo.py --device cuda --backend cupy
# PyTorch CUDA（需 CUDA 版 torch + GPU）
python examples/gpu_worker_demo.py --device cuda --backend torch
# CUDA C++ 参考 worker（需 nvcc + GPU）
nvcc -O2 -std=c++17 -arch=sm_86 -o hybrid/bin/cuda_worker hybrid/cpp/cuda_worker.cu
python examples/cuda_worker_demo.py --bin hybrid/bin/cuda_worker
# 无 GPU 时的协议 smoke（PyTorch CPU 版）
python examples/gpu_worker_demo.py --device cpu --backend torch
# GPU 自动化测试（5 条；缺 CuPy / CUDA torch 时各自 skip）
python -m pytest tests/test_gpu_worker.py -q

# Linux race 检查
go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160 --seed 20261231
```
