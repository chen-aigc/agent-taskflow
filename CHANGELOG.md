# 更新日志（CHANGELOG）

本项目遵循「一个版本一个可验证主题」：每个版本都有对应测试、实测数据与边界说明；数字/复现方式见 `README.md`、`docs/performance.md`、`docs/security.md`。

## 未发布（main 内核审查修复）

- **子工作流（P2-3）**：`Step(..., subflow=Step 列表或 spec(payload)->list[Step])` 在父步骤内运行嵌套 Runner（目录 `<workdir>/subflows/wf-<sha1(step.name)[:12]>/`，独立 state/state.bak/steps.jsonl/events/trace/cache/锁）；子 Runner context = 父 payload 去掉 `approved`/`note`/`override`（父 context + prior），子步骤可读父依赖结果；父步骤结果 `data={子步骤名: data}`、`tokens`/`cost_si` 为子任务累计、`source="subflow"`；子工作流 `WAITING` 向上传播，父步骤 `approve(note, by)` 后重入时把审批转发给子 Runner（子 trace 记录 by）；子失败抛异常按父步骤 `retries`/`fallback` 重试/降级；父步骤幂等复跑不再执行子工作流；子 job 步骤由子 Runner 自动 PyScheduler 运行；`Step.timeout` 作为子任务 `task_timeout`；列表校验非空/≤1000/Step 对象/名称唯一，不能与 fn/job/fanout 同用。顺序/并行/混血三路径均支持。回归断言并入 `test_runtime.py::test_runner_runs_steps_in_order`、`test_runner_human_in_the_loop`、`test_control_cli.py::test_task_timeout_sequential_and_parallel` 与 `test_task_timeout_hybrid_cancels_inflight_jobs`（测试函数数仍 121）。
- **动态 fan-out（P2-2）**：`Step(..., fanout=items_fn, fanout_workers=N)` 在运行时按 payload 展开 `list/tuple` items，并对每个 item 并发调用 `fn`（item 级 payload 附 `item`/`index`/`total`）；结果按 items 顺序聚合为 `data` 列表，`tokens`/`cost_si` 求和，`source="fanout"`；空 items → `data=[]`；items 上限 10000；任一 item 异常或返回 `WAITING` 使整个步骤按 `retries` 重试、再走 `fallback`/失败；整批仍是单个幂等/缓存单元（key/journal/cache 原子覆盖）；仅 Python 步骤（与 `job` 互斥），默认并发 `min(len(items), max(1, os.cpu_count()))`。顺序/并行/混血三路径均支持。回归断言并入 `test_runtime.py::test_runner_runs_steps_in_order`、`test_control_cli.py::test_task_timeout_sequential_and_parallel` 与 `test_task_timeout_hybrid_cancels_inflight_jobs`（测试函数数仍 121）。
- **人工审批修改输入（P2-1）**：`Runner.approve(note, by, data=..., source="manual")` 支持批准时带人工修订结果：下一次 `run()` 不执行该步 fn/job，直接以 `data` 作为该步结果落盘（`source=manual`，条目附 `manual=True`/`manual_by`/`manual_note`，写 `manual_override` 事件与 trace），下游 `prior` 读到修订值；人工覆盖优先于缓存且不写缓存；`data` 须可 JSON 序列化（否则 `ValueError`），不带 `data` 保持原行为。顺序/并行/混血三路径均支持；CLI `approve` 新增 `--data JSON` / `--data-file FILE`（互斥）/ `--source`（坏 JSON 返回 2 且不改状态）。回归断言并入 `test_runtime.py::test_runner_human_in_the_loop`、`test_control_cli.py::test_cli_inspect_approve_events_trim_compact`、`test_task_timeout_sequential_and_parallel` 与 `test_task_timeout_hybrid_cancels_inflight_jobs`（测试函数数仍 121）。
- **预算失败粘性**：`Runner.run()` 在调度前先检查已累计的 `tokens`/`cost_si`；已超预算时直接 `failed`，不再重扫跳过全部步骤后误标 `done`。同一预算重跑仍失败；新建 Runner 提高预算后可恢复。覆盖顺序与并行模式（`tests/test_control_cli.py` 现有预算测试扩展）。
- **`Runner.approve()` 并发/过期状态**：改为获取 workdir 单写者锁并重读磁盘状态后再判断/写入；避免在 waiting 之前构造的 Runner 使用旧 state 静默返回 False，或与其他写者竞争覆盖状态。回归断言并入 `test_runtime.py::test_runner_human_in_the_loop`（含 workdir 被占用时抛 `RuntimeError`、释放后可批准）。
- **`state.json` 汇总字段**：`RunStore.save()` 在 `key_scheme=2` 时把 `tokens`/`cost_si` 从步骤重新汇总后写入，修复任务级字段长期为 0/旧值的问题。
- **内核代码注释**：为 CLI 子命令、Cache/Trace/JobKind 公共方法、Runner 运行控制/并行 key/查询方法与内部闭包、RunStore 存储与恢复方法、GoScheduler/PyScheduler 关键方法与内部辅助函数补充 docstring（核心 10 个模块函数/类 docstring 已全覆盖）；`docs/development.md` 增加注释与 docstring 约定。
- **架构图同步**：`docs/architecture.{html,png}` 与 `docs/hybrid_architecture.{html,png}` 重渲染，同步最新源码行数（共 3,813 行；runner 1,365、state 499、cache 191、trace 61、jobs 304、hybrid 318、py_scheduler 738、cli 287）；主架构图第 ④ 节标题缩短为“核心四模块 + 执行层”以消除与右侧说明的重叠，并更新预算粘性/approve 持锁重读等语义；`design.md`/`hybrid.md` 文件清单行数同步。
- **损坏数据容错补强**：`Cache._load()` 跳过合法 JSON 但非对象/不可哈希 key 的行（原会在 `TypeError` 处让 Runner 初始化失败）；`TaskState.total_tokens()/total_cost_si()` 对损坏的非数值字段按 0 跳过（原会在任务收尾/预算检查时抛 `ValueError`）；`RunStore.events()`/`trim_events()` 只接受 JSON 对象事件行；`Runner.approve()` 在磁盘状态已被删除/清空时不再凭内存旧 waiting 状态批准并重建 `state.json`。回归断言并入 `test_runtime.py::test_state_atomic_roundtrip`、`test_runner_human_in_the_loop` 与 `test_hybrid_security.py::test_security_invalid_utf8_events_and_cache_are_skipped`。
- **推送前检查脚本完善**：`scripts/prepush_check.py` 的摘要单列 `SKIPPED`（未运行的 pytest/Go 不再看起来像全过）；文档链接检查跳过围栏/行内代码，支持 `<路径>` 与带标题链接，忽略 `mailto:`/`tel:`。
- **运维控制面补全（P0）**：新增 CLI `cancel`（运行中任务写 `.cancel` 请求，Runner 在顺序步骤间、并行/混血调度循环以 ≤50ms 轮询检测并收尾为 `failed`、错误 `任务已取消[：note]`；`waiting` 任务在锁空闲时直接置 `failed`；未运行且非 waiting 返回 1）与 `list`（只读扫描 runs 目录，`--json` 或文本输出）；`RunStore` 新增 `cancel_path`/`request_cancel()`/`cancel_requested()`/`clear_cancel()`；外部取消写 `cancelled` + `failed` 事件并清理 `.cancel`；回归断言并入 `test_control_cli.py` 现有 5 个用例（测试函数数仍 121）。
- **可观测性与保留策略（P0）**：`Runner(events_max=N)` 自动把 `events.jsonl` 裁剪到最近 N 条（每累计 N 条触发，最多约 2×；失败只写 trace `events_trim_error`）；`Runner(trace_max_rows=N)`/`Trace(max_rows=N)` 限制内存 `trace.rows` 最近 N 条（文件仍完整，`summary()` 基于保留 rows）；`Runner(on_event_async=True)` 让 `run()` 内事件回调在后台线程按序派发、不阻塞步骤调度，结束/关闭前排队并排空（异常隔离同同步）；回归断言并入 `test_control_cli.py::test_on_event_callback_and_error_isolation` 与 `test_runtime.py::test_cache_and_trace`（测试函数数仍 121）。
- **Worker 协议增强（P1-7）**：daemon worker 可在 `result` 前输出 0..N 条 `{"op":"progress","id":"<job id>","data":<任意 JSON>}`；Go 调度器在 runDaemonJob 循环中校验 id/data 并经 `write` 转发 `{"op":"progress","id","kind","data"}`，Python `_DaemonPool.run` 同样校验并回调 PyScheduler 事件队列；`GoScheduler`/`PyScheduler.get_event()` 外形一致；Runner 混血事件循环收到 progress 后写 `step_progress` 事件（含 step/data）+ trace；progress 不替代 result、不重置超时，id 不匹配/非法 data 丢弃 worker 并报错；oneshot 仍只支持一行结果。回归断言并入 `test_daemon_native.py::test_daemon_worker_reuse_parallel_and_env`（Go/Python 调度器 progress 事件顺序 + Runner step_progress trace；测试函数数仍 121）。
- **执行边界增强（P1-5）**：daemon 热池新增空闲回收 `daemon_idle_ms`（`GoScheduler` / `PyScheduler` / `open_scheduler`，默认 0 关闭；Go 侧新增 `-daemon-idle-ms` 启动参数与 `daemonIdleTimeoutMs`，池锁下用 time.AfterFunc 判定仍空闲才回收；Py 侧 `_DaemonPool` 用 daemon Timer 判定仍空闲后 graceful shutdown：shutdown→等 1s→杀进程树）。空闲超时 worker 被关闭，下次 job 自动重起（PID 变化），避免长期占用显存/进程。回归断言并入 `test_daemon_native.py::test_daemon_worker_reuse_parallel_and_env`（Go/Python 双引擎空闲回收 + 参数校验；测试函数数仍 121）。
- **条件分支（P1-4）**：`Step(..., when=cond)` 新增条件执行：`cond(payload)` 为假时不执行（job 步骤不提交），记录 `ok=True`、`skipped=True`、`source="skipped"`、`data=None`、成本 0 的已完成条目，下游 `prior` 取到 None、依赖照常推进；条件异常按普通步骤/job 异常走 retry/fallback/failed；`when` 不参与 key（幂等复跑按 key 跳过、不再求值；缓存命中时不求值）。顺序/并行/混血（Python + job）均支持；写 `step_skipped` 事件 + trace。回归断言并入 `test_runtime.py::test_runner_runs_steps_in_order`、`test_control_cli.py::test_task_timeout_sequential_and_parallel` 与 `test_task_timeout_hybrid_cancels_inflight_jobs`（测试函数数仍 121）。
- **缓存治理增强（P1-3）**：`Cache` 支持 `policy="fifo"|"lru"`（`get` 命中在 LRU 下移到最近使用）、`ttl_seconds` 过期（新行 `ts` 为浮点时间；过期后 get/has 不命中、加载跳过、写入清理并写墓碑防复活；`stats()["expirations"]`）、`max_entry_bytes` 单条写入上限（超限抛 ValueError，Runner 捕获写 `cache_error` 继续任务）；Runner 透传 `cache_policy` / `cache_ttl_seconds` / `cache_max_entry_bytes`。新增只读预览 CLI `cache-prune <cache_file> [--max-entries N] [--ttl-seconds S] [--apply]`（默认 dry-run，--apply 才原子重写；保留最近写入的 N 条）。回归断言并入 `test_runtime.py::test_cache_and_trace` 与 `test_control_cli.py::test_cli_inspect_approve_events_trim_compact`（测试函数数仍 121）。
- **预算与成本控制增强（P1-2）**：`Step` 新增单步预算 `token_budget` / `cost_budget_si`（非负整数或 None）：该步结果超过预算时任务 `failed`，错误 `步骤 <name> 超预算：tokens X > Y` / `cost_si X > Y`；预算失败具有粘性（同预算重跑在 run 开始前直接 failed，不跳过成 done），新建 Runner 放宽步骤预算后可继续。任务级与步骤级预算超限时，并行/混血不再等待在跑 Python 线程，改为软放弃并在途 job 取消（`scheduler.cancel`），尽快收尾 failed；顺序/并行/混血一致。回归断言并入 `test_control_cli.py::test_cost_and_token_budget` 与 `test_task_timeout_hybrid_cancels_inflight_jobs`（测试函数数仍 121）。
- **状态恢复增强（P1-6）**：`RunStore.save()` 在 `state.json` 写成功后同步原子写同内容 `state.json.bak`（备份写失败 fail-fast）；`RunStore.load()` 三级回退：`state.json` → `state.json.bak`（恢复任务级 status/waiting/审批字段并叠加 journal）→ journal-only；仅当备份也不可用时才退回旧的只恢复步骤语义。`state.json.bak` 与 state 同信任边界。回归断言并入 `test_runtime.py::test_state_atomic_roundtrip`、`test_runner_human_in_the_loop` 与 `test_fault_injection.py::test_corrupt_or_deleted_state_json_recovers_from_journal`。
- **人工审批增强（P1-1）**：新增 `Runner.reject(note="", by="")` / CLI `reject <workdir> --note --by`：持锁且仅 `waiting` 生效，置 `failed`（错误 `人工拒绝[：note]`）、清空 waiting/审批字段，写 `rejected` + `failed` 事件与 trace `rejected`（含 step/note/by）；之后重新 `run()` 可再次进入 waiting。`approve(note="", by="")` / CLI `approve --by` 新增审批人记录 `waiting_input.approved_by` 与事件/trace `by`；`--by` 仅为记录、不是鉴权。回归断言并入 `test_runtime.py::test_runner_human_in_the_loop` 与 `test_control_cli.py::test_cli_inspect_approve_events_trim_compact`（测试函数数仍 121）。
- **pause/resume（P0-1，续）**：新增任务状态 `paused` 与跨进程 `.pause` 请求（`RunStore.request_pause/pause_requested/clear_pause`）；Runner 在顺序步骤间、并行调度循环与混血事件循环检测暂停：停止提交新步骤/新 job，等在途步骤/在途 job 收尾后置 `paused`（写 `paused` 事件 + trace `paused`，保留已完成步骤与审批字段；失败/WAITING 优先于暂停，cancel 优先于 pause）；`paused` 状态直接 `run()` 或 `resume` 后 `run()` 均可续跑。CLI 新增 `pause`（运行中写请求；已 paused 返回 0；未运行/等待返回 1）与 `resume`（paused→running 并写 `resumed` 事件）；`cancel` 现在也能取消 `paused` 任务；`gc --status` 接受 `paused`。回归断言并入 `test_control_cli.py` 现有 5 个用例（顺序 CLI pause/resume + 并行暂停 + 混血 job 暂停；测试函数数仍 121）。
- **运维控制面补全（P0-1，续）**：新增 CLI `gc <runs_dir> [--older-than-days N] [--status done,failed] [--apply]`：默认 dry-run 只输出候选，显式 `--apply` 才删除符合状态与年龄（按 state.updated）的任务目录；逐目录尝试锁，busy/unreadable/不安全路径跳过并写入 `skipped`；输出 JSON（scanned/candidates/deleted/skipped）。回归断言并入 `test_control_cli.py::test_cli_inspect_approve_events_trim_compact`（dry-run 不删、--apply 只删选中状态、持锁 busy 跳过、参数/目录错误返回 2；测试函数数仍 121）。
- **生产级验证补强（P0-3，部分）**：新增 20 分钟主浸泡 + 2 分钟高频 chaos（2027-01-01，本机 16 核 Windows）：主浸泡 20 分钟 12,211 周期（normal 12,205 / waiting 1,744 / chaos 6）/ 245,916 步 / 195,400 个 Go 作业 / **0 失败** / kill Go 6/6 恢复 / 缓存命中 12,204 / 204.92 步/秒 / 周期 p50 78.7ms、p95 171.1ms、max 863.4ms / Go RSS 6.3→12.4MB（max 13.1）/ Py RSS 25.9→26.2MB（max 26.5）；高频 chaos 936 周期（normal 905 / waiting 156 / chaos 31）/ 18,628 步 / 15,100 个 Go 作业 / **0 失败** / 31/31 kill Go 恢复 / 155.22 步/秒。结果落盘 `docs/hybrid_soak_20min_results.json`、`docs/hybrid_soak_20min_chaos_results.json`。`test_fault_injection.py::test_write_failure_fail_fast_then_recover` 增加 `state.json` 模拟 ENOSPC 写失败注入：OSError fail-fast、旧 state 完整、恢复后只补未完成步骤。仍缺 24h、断电/真实磁盘满/真实权限错误长跑与 Windows 原生 nvcc/MSVC 验证。
- **可观测性与保留策略（P0，续）**：`Runner(wait_timeout=秒)` 在 waiting 超过上限后由下一次 `run()`/`Runner.approve()` 收尾为 `failed`（错误 `等待人工确认超时（Ns）`，重读磁盘、清空审批字段、写 `failed` 事件 + trace `wait_timeout`）；`Runner.metrics()` 返回 JSON 可序列化指标快照（状态/计划/已记录/成功步数/tokens/cost_si/duration_s/trace 汇总）；CLI `cache-stats <cache_file> [--json]` 只读查看缓存 entries/bytes/max_entries；回归断言并入 `test_runtime.py::test_runner_human_in_the_loop`、`test_runtime.py::test_cache_and_trace` 与 `test_control_cli.py::test_cli_inspect_approve_events_trim_compact`。
- **旧任务离线迁移（P0）**：新增 `scripts/migrate_state_v1_to_v2.py`，把 `key_scheme=1` 任务迁移为 `state.json` + `steps.jsonl` 的 scheme=2 格式并按需重算已完成步骤的新 key；支持 `--spec`（Step 定义）/`--context-json`/`--dry-run`，先按旧算法校验旧 key（错配拒绝），默认备份 `*.v1.bak`，写入后重新加载校验；迁移后同 context/步骤定义可全部跳过、改 context 会重跑；回归断言并入 `test_runtime.py::test_legacy_state_scheme1_still_skips_and_runs_new_step`。
- 文档同步：architecture / api-reference / state-and-recovery / design / hybrid / security 更新相应语义。

## v0.15.0（2026-12-31）CUDA C++ worker 真机验证 + ASan/UBSan 补验证

- **CUDA C++ worker 真机通过**：新增 `hybrid/cpp/cuda_worker.cu`（常驻 daemon，int64 `atomicAdd` GPU kernel，`ready` 前最小 kernel 预热）与 `examples/cuda_worker_demo.py`（注册 `cuda_sum_sq`，Go 池 / Python 保底）。Docker Desktop Linux 容器（Docker `--gpus all` 透传 RTX 3060；Debian `nvidia-cuda-toolkit` 12.4.131 + g++-13）编译运行：直接协议 `sum_sq` 正确、坏 mode 后 worker 可复用；经 **PyScheduler 0.546s / Go 池 0.492s**，`g1=333332833333500000`、`g2=333333833333500000`、`backend=cuda-cpp`、`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:cuda_sum_sq`，幂等复跑提交 0。
- **ASan/UBSan 补验证**：Windows MSYS g++ 16.2 缺 `libasan`/`libubsan`；改用 Docker Linux 容器（Debian g++ 14.2）以 `-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer` 编译 `cpu_worker.cpp`，`hybrid_cpp_fuzz.py --iterations 200 --seed 20261231` → **236 例（rc0=42 / rc2=194）bad=0**，无 ASan/UBSan/LSan 报告。
- **文档**：`gpu_verification.md` 增加 CUDA C++ 章节；`verification.md` 更新 ASan/UBSan 与 CUDA C++ 结果；README / design / hybrid / performance / security / 两张架构图同步到 v0.15.0。
- **技术文档重组**：新增 `docs/README.md`、`architecture.md`、`state-and-recovery.md`、`worker-protocol.md`、`api-reference.md`、`development.md`；README 精简为技术入口（安装、最小示例、执行模型、持久化目录、边界、文档索引），对比/背景内容保留在 `design.md` 等专题文档中。
- **CI / 发布**：v0.15.0 run `52947106947` 三平台全绿；`agent_taskflow-0.15.0-py3-none-any.whl`（73,173 字节）在全新 venv 安装后运行、CLI、inspect 均通过。
- **仍未做**：24 小时长稳；macOS 本地运行（CI 覆盖）；GPU 显存/多卡配额调度；Windows 原生 nvcc/MSVC 未安装（CUDA C++ 已用 Docker Linux nvcc 验证）。

## v0.14.0（2026-12-31）PyTorch CUDA 真机验证 + 全量验证报告

- **PyTorch CUDA 后端真机通过**：独立 GPU venv 安装 `torch 2.9.1+cu126`（`torch.version.cuda == 12.6`；wheel 2584.5MB，SHA-256 `f2f1c68c...` 校验通过）；`torch.cuda.is_available()==True`，设备 RTX 3060 Laptop GPU。直接计算 `sum(x*x)=333332833333500000`、`1024×1024 ones matmul=1073741824.0`；`gpu_worker_demo.py --device cuda --backend torch` → Go 池 **2.259s** / Python 保底 **2.238s**，结果正确、幂等复跑 0 提交。
- **GPU 测试扩到 5 条**：`tests/test_gpu_worker.py` 增加 PyTorch CUDA 的 Go 池/Python 保底端到端 2 条，并把跳过粒度改为按依赖各自 skip（没装 CuPy 不会连累 PyTorch 用例，反之亦然）。GPU venv 全量 `120 passed + 1 skipped`（5 条 GPU 全过）；主环境 `115 passed + 6 skipped`；CI 无 GPU 时 Linux `116 passed + 5 skipped` / Windows `115 passed + 6 skipped` / macOS `116 passed + 5 skipped`。测试函数总数 **121**；源码仍约 3,643 行。
- **全量验证报告**：新增 `docs/verification.md`，记录本机所有可执行验证——pytest（主环境 115 passed + 6 skipped；GPU venv 全量 120 passed + 1 skipped）、Go vet/test/race/fuzz（480 作业 race soak 0 race）、C++ fuzz（236 例 bad=0）+ 加固构建（136 例 bad=0）、全部示例、CLI、wheel 全新 venv、bench/hybrid_bench/local_extreme（7/7）、hybrid_stress、security probe、当前代码 2+2 分钟浸泡（主：1,170 周期 / 23,551 步 / 0 失败；chaos：920 周期 / 18,313 步 / 0 失败、30/30 kill Go 恢复）以及 CuPy/PyTorch 两个 GPU 后端。
- **文档**：`docs/gpu_verification.md` 更新为双后端（CuPy + PyTorch CUDA），README / design / hybrid / performance / security / 两张架构图同步到 v0.14.0。
- **CI / 发布**：v0.14.0 run `52939769943` 三平台全绿；v0.13.0 main run `52934114429` 全绿；`agent_taskflow-0.14.0-py3-none-any.whl`（72,839 字节）在全新 venv 安装后运行、CLI、inspect 均通过。
- **本机无法验证（如实）**：ASan/UBSan 二进制（MSYS 工具链缺 libubsan/libasan，Linux CI 覆盖）；nvcc 编译的 `.cu`（本机无 CUDA Toolkit/nvcc）；24 小时长稳未跑。

## v0.13.0（2026-12-31）GPU 真机验证（CuPy 后端，无需 nvcc）

- **本机 GPU 真机跑通**：NVIDIA RTX 3060 Laptop（驱动 616.56 / CUDA UMD 13.4）上用独立 venv 装 `cupy-cuda12x 14.3.0` + `nvidia-cuda-nvrtc-cu12 12.9.86` + `nvidia-cuda-runtime-cu12 12.9.79` + `nvidia-cublas-cu12 12.9.2.10`（不需要 CUDA Toolkit/nvcc，不替换主环境 CPU 版 torch）。之前只装 `cupy-cuda12x` 时能识别 GPU 但首次 kernel 编译缺 `nvrtc64_120_0.dll`；补 NVRTC/runtime 后逐元素/规约可用，再补 cuBLAS 后 matmul 可用。
- **新增 CuPy worker + 演示**：`examples/gpu_worker_cupy.py`（daemon 协议，ready 前最小 kernel 预热，int64 `sum_sq`，`ok:false` 后复用）；`examples/gpu_worker_demo.py` 新增 `--backend auto|torch|cupy`（auto 在 cuda 且可导入 CuPy 时选 CuPy）、启动超时 30s、输出统一 UTF-8（修复子进程捕获中文乱码）。
- **实测**：Go 池 `0.723s` / Python 保底 `0.704s`（2 个 job，均 done）；`g1=333332833333500000`、`g2=333333833333500000`；`device=NVIDIA GeForce RTX 3060 Laptop GPU`、`source=native:gpu_sum_sq`；幂等复跑提交 0；6 个 GPU job、2 workers `0.698s` 全对；直接 CuPy 校验 `sum(x*x)=333332833333500000`、`1024×1024 ones matmul=1073741824.0`（空闲显存约 5110/6143.5 MB）。
- **测试**：新增 `tests/test_gpu_worker.py` 3 条（worker 协议/上限/错误后复用、Python 保底端到端、Go 池端到端）；GPU venv 里 **3 passed**；无 CuPy/GPU 的普通环境自动模块 skip（本地 115 passed + 2 skipped；CI 116 passed + 1 skipped）。测试函数总数 **119**；源码行数仍约 3,643 行。
- **修复 CI 偶发测试**：`test_task_timeout_sequential_and_parallel` 原来用 `run(timeout=0.02)` 并断言 `calls == ["slow"]`；Windows CI 上 20ms 可能在第一步启动前就到期 → 偶发 `[] == ['slow']`（`main` run `52933314508` 即此失败）。现改为 0.6s 步骤 + 0.3s/0.25s 超时并放宽总耗时上限，覆盖用例允许截止前未启动首步（核心断言改为不执行 `after`）；本地连跑 8 次全过。
- 文档：新增 `docs/gpu_verification.md`（环境、复现、结果、边界）；README / design / hybrid / performance / security / 两张架构图同步到 v0.13.0。
- CI：三平台矩阵（run `52933782272`）全绿；无 GPU 的 CI 自动 skip `tests/test_gpu_worker.py`，Linux 116 passed + 1 skipped / Windows 115 passed + 2 skipped / macOS 116 passed + 1 skipped；wheel `agent_taskflow-0.13.0-py3-none-any.whl`（约 73KB）在全新 venv 安装后运行、CLI、inspect 均通过。
- 边界：验证的是 **CuPy 后端**；`examples/gpu_worker_torch.py --device cuda`（需 CUDA 版 torch）与 nvcc 编译的 `.cu` 仍未在本机验证；CI 无 GPU；不做显存/多卡配额调度。

## v0.12.0（2026-12-31）故障注入 + state 丢失兜底

- **state.json 损坏/删除恢复**：`RunStore.load()` 在 `state.json` 缺失/损坏时从 `steps.jsonl` 重放已完成步骤（`key_scheme=2`、`status=pending`；tokens/cost_si 从步骤汇总；task_id 由 Runner 补回）；Runner 重扫按 key 跳过已完成步骤、只补未完成步骤（不再整任务重跑/重复扣费）；无有效 journal 行时仍当无状态；只有坏 `state.json` 且无 journal 时 `load()` 仍返回 None。
- **故障注入测试** `tests/test_fault_injection.py` 5 条：state.json 损坏/删除恢复；journal 半行/非法 UTF-8/坏 JSON/结构不对只跳过坏行；journal 只读写失败 fail-fast 抛 `OSError`、权限恢复后只补未完成步骤；worker 崩溃风暴（每次 attempt 重起均崩 → retries→fallback，attempts=3、source=fallback、trace 2 次 retry、后续 kind 正常）；Go 调度器在 native daemon 作业中被杀 → failed（`Go 调度器意外退出`）→ 新调度器同 workdir 恢复 done（`source=native:slow_d`）。
- **测试 116 条**（55 + 13 + 9 + 6 + 8 + 7 + 8 + 5 + 5；Windows 115 passed + 1 skipped；Linux 116 passed）；源码约 3,643 行（runner 1,312 / state 453 / cli 274 等）；Go 7 Test + 2 Fuzz 不变。
- 长稳补充：12 分钟主浸泡 **7,393 周期 / 148,892 步 / 118,300 Go 作业 / 0 失败**（1,056 个 WAITING+approve、7,389 缓存命中、3/3 次 kill Go 恢复；206.78 步/秒；Go RSS 6.4→12.1MB 峰 13.2；Py 25.9→26.1MB）；2 分钟 chaos **933 周期 / 18,567 步 / 0 失败、31/31 恢复**；结果 `docs/hybrid_soak_long_results.json`、`docs/hybrid_soak_long_chaos_results.json`；旧 8+2 分钟结果保留。

## v0.11.0（2026-12-31）运行级控制 + 运维 CLI

- **任务级超时/取消**：`Runner(..., task_timeout=秒)` / `r.run(timeout=秒)`。到点停止提交新步骤并取消在途 job：Go 调度器新增 `cancel` 协议（`GoScheduler.cancel(job_id)`），PyScheduler 每 job 取消事件；内置算子协作检查、native oneshot 杀进程树、daemon 取消当前 job 并丢弃重起；结果 `已取消`；并行/混血在跑 Python 线程软放弃；顺序模式步骤间检查；任务 `failed`，error=`任务超时（Ns）`；同一调度器仍可复用。
- **成本预算**：`Runner(token_budget=..., cost_budget_si=...)`，步骤落盘后累计超限即 `failed`（`成本超预算：tokens X > Y` / `cost_si X > Y`）并停止提交新步骤；不追溯取消在途 job。
- **事件回调**：`Runner(on_event=fn)`，`fn(name, fields)` 同步收到 `run_start/step_ok/wait/retry/fallback/done/failed` 等；回调异常被吞并写 trace（`event_callback_error`）。
- **运维 CLI**：`python -m taskflow` / `taskflow`（console script）：`inspect [--json]`（只读）、`approve --note`（持 workdir 锁）、`events [--tail N] [--follow]`、`trim-events --keep N`、`compact`。不执行步骤代码；错误目录退出码 2、workdir 被占用退出码 3、非 waiting 的 approve 返回 1。
- 测试 111 条（+5 `tests/test_control_cli.py`）；Go 7 Test（取消用例并入 `TestRunJobTimeouts`）+ 2 Fuzz；源码约 3,609 行；CI 矩阵扩展到 Linux / Windows / macOS（Linux 保留 race/fuzz/sanitizer/fuzz 与 race soak）——run `52925468191` 三平台全绿（Linux 111 passed / Windows 110 passed + 1 skipped / macOS 111 passed；CLI smoke 三平台通过）。
- 发布验证：`pip wheel .` 构建 `agent_taskflow-0.11.0-py3-none-any.whl`，在全新 venv `pip install --no-index --no-deps` 后 `taskflow --help` / `python -m taskflow --help` / 运行任务 / `taskflow inspect --json` 均通过；修复 Windows 非 UTF-8 代码页下 CLI 打印中文帮助抛 `UnicodeEncodeError`（`reconfigure(errors="replace")` + `examples/cli_smoke.py`）。

## v0.10.0（2026-12-31）常驻 native worker 热池

- **daemon 热池**：`register_job_kind(..., worker=..., worker_args=..., mode="daemon", env=..., version=..., startup_timeout_ms=...)`；worker 只启动一次（`{"op":"ready"}` → 每 job `{"op":"run","id","spec"}` → `{"op":"result","id","ok","data|error"}` → `shutdown`），同 PID 复用；`ok:false` 后复用；超时/坏 JSON/崩溃/洪泛丢弃重起；Go 池与 Python 保底都实现；热池 vs 一次性：200 × primes(1000) w=1 2.969s → 0.160s（18.6×），w=4 1.047s → 0.127s（8.3×）。
- **进程树回收**：超时/丢弃时 Windows `taskkill /T /F`（+`CREATE_NEW_PROCESS_GROUP`）、POSIX `Setpgid`/`start_new_session` + `kill(-pgid, SIGKILL)`；Go/Python 双引擎；心跳文件测试验证孙进程停止。
- **worker 身份进 key**：`version` 或 `worker` 二进制/命令前缀文件 sha256 前 16 位自动进入 key（`native_identity`）；换 worker 重跑/缓存失效；`Step.version` 可叠加。
- **env / GPU 注入**：`env={...}` 合并注入（含 `CUDA_VISIBLE_DEVICES`）；新增 `examples/gpu_worker_torch.py`（PyTorch 常驻 worker 模板）与 `examples/gpu_worker_demo.py`；本机 RTX 3060 但无 CUDA Toolkit/nvcc、torch 为 CPU 版 → `--device cpu` smoke 通过，`--device cuda` 本机明确报 CUDA 不可用（真机未验证）。
- C++ 参考 worker 新增 `--daemon`（轻量 JSON 解析、primes/hash/sleep）；测试 106 条（+8 `tests/test_daemon_native.py`）；Go 7 Test。

## v0.9.0（2026-12-31）通用 native worker 层

- 恢复 `hybrid/cpp/cpu_worker.cpp` 与 C++ 构建/参数 fuzz/CI ASan+UBSan+GLIBCXX 加固。
- 新增 `register_job_kind(name, normalize, argv|worker, ...)` 代码级注册自定义 job kind；native worker 契约：argv 直接 exec（不经 shell）、硬超时、stdout ≤ max_output（默认 1MiB）/stderr ≤ 64KiB、一行 JSON；`source=native:<kind>`；Go 池与 Python 保底双引擎执行。
- 测试 98 条（+7 `tests/test_native_jobs.py`）；C++ 参考 worker 本地 fuzz 96 例 bad=0。

## v0.8.0（2026-12-31）Python 保底执行器

- `PyScheduler`（`src/taskflow/py_scheduler.py`）：无 Go 二进制/工具链时执行内置 `primes/hash/sleep`（同校验/输出/超时文案）；`Runner` 不传 scheduler 时自动使用；`open_scheduler()` 在 Go 缺失/启动失败时回退；`source=python:<kind>`。
- 测试 91 条（+8 `tests/test_py_fallback.py`）。

## v0.7.0（2026-12-31）Go 原生固定内置并发

- 内置 `primes/hash/sleep` 改为 Go 原生实现，移除 C++ worker/cpp_bin/exec 与 C++ CI；Go 池只做固定内置计算（后在 v0.9.0 重新引入通用 native worker 层）。

## v0.6.0（2026-12-31）本地极致增强

- `Step.timeout`（job 硬超时 / Python 软超时）、`retry_delay/retry_backoff/retry_max_delay/retry_jitter`、`Step.version` 参与 key；`benchmarks/local_extreme.py` 本地极限基准（10 万步、2 万 Go sleep 作业等）；测试 85 条。

## 更早（v0.1.1–v0.5.6）

- v0.1.1 基线（state.json 内联、O(N²) 写盘）→ v0.2.x `key_scheme=2`（原子 state + steps.jsonl journal + 增量指纹链 + DONE compact + fsync 可选）→ v0.3.x `Step(needs)`/单写者锁/缓存上限/events trim → v0.4.1 单机并行 DAG（有界在途、O(N+E) 就绪队列）→ v0.5.x 混血执行（Python 编排 + Go 并发 + C++ CPU worker + 压力/安全/浸泡/CI）。详见 `docs/performance.md`、`docs/hybrid.md`、`docs/security.md`。
