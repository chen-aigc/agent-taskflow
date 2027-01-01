# 安全测试报告（taskflow 单机版，v0.15.0）

> 日期：2026-12-31 · 范围：`feat/hybrid-go-cpp` 分支（Python 编排 + Go 并发池 + 内置 Go/Python 算子 + **代码级注册的 native worker（C++ / CUDA / GPU / 任意可执行）**）。测试仅在本机对本人仓库进行，未对任何外部系统做探测。

## 一、结论摘要

| 项 | 结果 |
|---|---|
| 自动化测试 | Python 全量 **121 条函数**（Linux CI 116 passed + 5 skipped；Windows 115 passed + 6 skipped：POSIX 锁边界 + 5 条 GPU 用例各自 skip；带 CuPy+PyTorch CUDA 的独立 GPU venv 全量 **120 passed + 1 skipped**，其中 `tests/test_gpu_worker.py` **5 passed**）；安全回归 `tests/test_hybrid_security.py` **9 条**；本地增强 `tests/test_local_extreme.py` 6 条；Python 保底 `tests/test_py_fallback.py` **8 条**；native worker `tests/test_native_jobs.py` **7 条**；常驻热池 `tests/test_daemon_native.py` **8 条**；运行控制/CLI `tests/test_control_cli.py` **5 条**；故障注入 `tests/test_fault_injection.py` **5 条**；CuPy + PyTorch CUDA GPU 真机 `tests/test_gpu_worker.py` **5 条**（缺依赖/GPU 时各自 skip） |
| Go 侧 | 7 个单测（含 TestRunJobDaemon）+ 2 个 fuzz（FuzzHash/FuzzPrimes）；`go vet`、`go test -race`、race 随机浸泡（3 轮×160 作业，0 DATA RACE）、Fuzz 各 5s 均通过 |
| C++ 侧 | `hybrid/cpp/cpu_worker.cpp`（参考 native worker）：本地 `hybrid_cpp_fuzz.py` 96 例（bad=0）；CI 跑 ASan/UBSan 参数 fuzz 200 例 + GLIBCXX 加固构建 fuzz 200 例 |
| 输入面 | 内置 job 白名单（多余 `bin/args/cmd/shell` 丢弃）、类型/范围校验、分发再校验；自定义 kind 由注册的 `normalize` 校验、`argv` 分发时重新构造、`argv[0]` 必须存在、NUL 拒绝；步骤名协议注入、畸形 Go 协议、非 JSON 结果/协议错误/EOF 全部 fail-closed |
| native worker | 只执行 `register_job_kind` 给出的受信 `argv`/`worker`（代码级注册，**不是运行期不受信插件**）；直接 exec 不经 shell；硬超时**杀进程树**（Windows `taskkill /T /F`、POSIX 进程组）；stdout/常驻响应 ≤ max_output（默认 1MiB，≤64MiB）/stderr ≤64KiB，超限失败；非 0 退出/非 JSON 输出/启动失败/坏 ready/启动超时只让该 job `ok=false`，不打崩调度器 |
| 常驻热池（daemon） | worker 只启动一次（ready 握手 ≤ startup_timeout_ms，默认 30s，可配到 3600s）；按 (spawn, env, max_output) 分池复用；`ok:false` 后复用；超时/坏 JSON/崩溃/洪泛丢弃并重起；空闲 ≤ workers；env 注入（如 CUDA_VISIBLE_DEVICES）；关停先 shutdown 1s 未退再杀进程树 |
| 运行控制/CLI | 任务级 `task_timeout`/`run(timeout)`：到点停止提交并按协议 `cancel` 取消在途 job（内置算子协作检查、oneshot 杀进程树、daemon 丢弃）；`token_budget`/`cost_budget_si`（任务级与 Step 级）在 run 开始前与步骤落盘后检查，超限即 failed、停止提交新步骤并软放弃在跑 Python 线程/取消在途 job（预算失败粘性）；`on_event` 在 Runner 线程同步回调（异常被吞并写 trace）；CLI `inspect`/`list` 只读、`approve/reject/trim-events/compact` 持 workdir 单写者锁（`approve`/`reject` 的 `--by` 仅作审批人记录、无鉴权）、`cancel` 写 `.cancel` 请求或取消 waiting/paused、`pause` 写 `.pause` 请求、`resume` 把 paused 改回 running（无鉴权、同信任边界）、`gc` 默认只预览且 `--apply` 才删除符合状态/年龄的已结束任务（逐目录加锁、busy 跳过；删除不可恢复）；`cache-prune` 默认预览、`--apply` 才重写缓存（不持锁，运行中写同一缓存时不要执行）、错误目录退出码 2；`Runner.approve()` 同样持锁并重读磁盘；不执行步骤代码 |
| 静态检查 | 无 `shell=True`/`os.system`/`eval`/`exec`/`pickle`；Go `os/exec` 仅用于执行受信 argv/spawn（参数数组、不经 shell；进程树回收用 `taskkill`）；`go vet` 通过；无密钥/凭据命中；CI：`permissions: contents: read`、actions 固定 commit SHA、pytest 失败写 annotations |
| 接受的信任边界 | workdir 状态/审批/journal/缓存无签名（可伪造 approval/结果/缓存、硬链接写穿 journal）；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 实测）；`GoScheduler.submit()`/Go stdin/`PyScheduler.submit()` 是低层提交原语（可传任意 argv/kind，绕过 Python 校验）；`register_job_kind` 的 `normalize`/`argv`/`worker`/`env` 与业务代码同级受信；Python 步骤 timeout 是软超时（线程不可强杀）；**不强制** CPU/内存/磁盘配额；进程树回收是尽力而为（worker 故意 detached 的进程不保证回收）；CuPy、PyTorch CUDA 与 CUDA C++ GPU 真机均已验证（RTX 3060；CUDA C++ 用 Docker Linux nvcc，Windows 原生 nvcc/MSVC 未安装）；ASan/UBSan 用 Docker Linux g++ 补验证 |

## 二、威胁模型

**受信（不在防护范围）**
- 业务代码、`Step` 定义、`register_job_kind` 的 `normalize`/`argv`、job 规格、worker 可执行文件及其参数、`go_bin` 二进制、Python/Go 进程环境、`workdir` 及其中已有文件（状态/审批/journal/缓存）。
- `GoScheduler.submit()` / `PyScheduler.submit()` / 直接写入 Go stdin 的调用方（低层原语）。
- **行业 native worker 内的代码**：worker 由注册方提供，其行为（读哪些文件、用不用 GPU、参数怎么解释）是业务逻辑的一部分；taskflow 只负责启动、超时、输出上限与结果解析，不是 worker 的沙箱。

**不可信 / 需验证的输入面**
- Go/Python 调度协议（坏行、非 JSON、未知 id、协议错误、提前退出）。
- 若业务把用户输入放进 `Step.job` 字段：自定义 kind 的 `normalize` 必须白名单校验/转换（类似内置 `_int_field`），**不能**把未校验字符串直接拼进 `argv`（注册方责任）。内置 kind 的字段全部是整数范围校验 + 白名单，多余字段丢弃。
- native worker 的 stdout/stderr（非 JSON、非 0 退出、超大输出、挂起）必须被有界处理（1MiB/64KiB 上限 + 硬超时），不能撑爆调度器内存或无限阻塞。

## 三、攻击面与测试结果

### 1. job 规格注入 / 白名单

| 测试 | 结果 |
|---|---|
| 内置 job 附 `bin`(cmd.exe)、`args`(echo > canary)、`cmd`、`shell`、`env`、`cwd` | `normalize_job` 只保留白名单字段；canary 未创建；primes/hash 正常 |
| 旧 `kind=cpp`/`kind=go`（未注册的 kind）、`kind=shell` | 初始化 `ValueError`（自定义 kind 需 `register_job_kind` 显式注册） |
| `n/size/rounds/ms` 为字符串、浮点、bool、负数、越界 | 内置：初始化 `ValueError`；分发时再次规范化（防运行期改写 `Step.job`）→ 步骤 `failed`，不提交；自定义：由注册的 `normalize` 校验（测试用超界/字符串被拒绝） |
| 运行期改写 `Step.job` 增加 `bin/args` | 内置多余字段丢弃；自定义 `job_to_wire` 每次重新 `normalize` + 重新调用 `argv` 构造器（测试：注入字段不进入 argv） |
| `GoScheduler.submit` 低层：缺 id、未知 kind、字符串 n、负数/越界参数、非法 JSON、argv 缺二进制 | 返回 `ok=false` 与可读错误；stdout 全是合法 JSON；不崩溃 |
| 缺 `go_bin` 路径 / 自定义 worker 缺二进制 | `GoScheduler` 启动前 `FileNotFoundError`；`Step` 分发时 `native worker 不存在` → 步骤失败 |
| `register_job_kind` 参数校验 | 不能覆盖内置 kind；`normalize`/`argv` 必须可调用；`max_output` ∈ [1024, 64MiB]；unregister 后 kind 失效；未知 kind 报错提示注册 |

> 与 v0.7.0 的差异：v0.9.0 恢复 native worker，因此“执行受信外部二进制”这一原语重新存在——但入口收敛为 **代码级 `register_job_kind`**（`argv` 由注册方构造）与受信低层 `submit`；不受信的 `Step.job` 字段不会直接变成 argv。`PyScheduler` 同样只执行内置算子或注册的 native argv；`open_scheduler` 回退到 Python 只影响执行引擎与内置 `source` 前缀，不改变 key/恢复语义。

### 2. 步骤名注入 JSON Lines 协议

步骤名含 `"`、`\n`、伪 `shutdown`/`submit`、`\r\n`、NUL。`json.dumps` 正确转义，Go 按 id 原样回传：任务 `done`、步骤名集合一致、无额外 ghost 步骤、Go 存活且 `ping` 正常、journal 重放一致（`test_security_step_name_cannot_inject_protocol`）。

超大步骤名（8.5MB，超过 Go scanner 8MB 上限）：Go 进程退出（该 scheduler 不能再用）；Runner 首次会自动回退 PyScheduler 重提交在途 job（大步骤名仍受步骤名约定/内存约束），不挂起。步骤名应由代码定义。

### 3. Go 原始协议畸形输入

原始 `go_scheduler` 子进程发送：坏 JSON、非法 UTF-8、未知 op、缺 id、未知 kind、`n` 为字符串、primes `n=-5`、`n=200000001`、hash `size=-1`、`rounds=0`、sleep `ms=-1`、合法 `primes 1000`、非法 UTF-8 的 ping、正常 ping、shutdown。结果：stdout 全部是合法 JSON；所有非法请求 `ok=false` 且有 `error`；合法请求 `ok=true`、`count=168`；3 次 pong；stderr 记录“坏请求”；进程 rc=0；不崩溃（`test_security_malformed_go_protocol_fails_closed`）。

### 4. 异常/伪造 Go 结果 fail-closed

假调度器注入：非 JSON 输出 → 步骤 `failed`（`不是合法 JSON`）；未知 id 的结果被忽略、真实结果正常入库；`protocol_error` → 任务 `failed`；`eof` → 假调度器无 `backend="go"` 属性、不触发回退，任务 `failed`（`Go 调度器意外退出`）。不会把任意字符串当成功 data 写盘（`test_security_malformed_go_results_fail_closed`）。

### 5. native worker 失败、常驻热池、进程树与资源上限（v0.9.0 / v0.10.0）

| 场景 | Go 池 | Python 保底 | 测试 |
|---|---|---|---|
| worker 非 0 退出（stderr `boom`，rc=3） | `ok=false`，`native 退出码 3：boom` | 同左 | `test_native_job_go_engine_parity_and_errors` / `test_native_job_worker_failures_python_engine` |
| stdout 非 JSON | `ok=false`，`native 输出不是合法 JSON` | 同左 | 同上 |
| stdout 洪泛（2MiB > 默认 1MiB） | `ok=false`，`native 输出超过限制（stdout 1048576 / stderr 65536 字节）`，快速失败 | 同左 | 同上 + Go `TestRunJobValidation` |
| 超时（worker sleep 5s，timeout 150ms） | `ok=false`，`native 超时（150ms）`，进程被杀 | 同左 | `test_native_job_timeout_retry_fallback` / Go `TestRunJobTimeouts` |
| 缺 argv / 未知 kind / argv 含 NUL / 可执行文件不存在 | `ok=false` 可读错误，调度器不崩 | 同左 | Go `TestRunJobValidation` / `test_native_job_worker_failures_python_engine` |
| 失败后继续提交合法 job | 正常成功（worker 池不受影响） | 同左 | 同上 |
| state.json 损坏/删除 | 优先从 state.json.bak 恢复任务级字段并叠加 journal；备份也坏时退回从 steps.jsonl 重放（`status=pending`、任务级字段丢失）；已完成步骤按 key 跳过；无 journal/备份时当无状态 | 同左 | `test_fault_injection.py::test_corrupt_or_deleted_state_json_recovers_from_journal`、`test_runtime.py::test_state_atomic_roundtrip` |
| journal 坏行 | 半行/非法 UTF-8/坏 JSON/结构不对只跳过该行；已完成不重跑；DONE compact 清掉坏行 | 同左 | `test_fault_injection.py::test_journal_bad_lines_only_skip_bad_rows` |
| 写失败（journal 只读 / state.json 模拟 ENOSPC） | fail-fast 抛 OSError；旧 state.json 保持完整、锁释放；恢复权限/磁盘后续跑只补未完成步骤（不重跑已完成） | 同左 | `test_fault_injection.py::test_write_failure_fail_fast_then_recover` |
| worker 崩溃风暴 | 每次 attempt 重起都崩 → retries→fallback（attempts=3、source=fallback、trace 2 次 retry）；后续 kind 正常 | 同左 | `test_fault_injection.py::test_worker_crash_storm_retries_then_fallback` |
| kill Go（native daemon 作业） | 首次自动回退 PyScheduler：重启事件泵、重提交在途 native daemon job，任务 done、source=native:slow_d；写 `scheduler_fallback` 事件；新 Go 调度器同 workdir 重跑幂等 | 同左 | `test_fault_injection.py::test_kill_go_during_native_daemon_and_resume` |
| C++ 参考 worker 参数 fuzz | 不适用 | 本地 96 例 bad=0；CI ASan/UBSan 200 例 + GLIBCXX 加固 200 例 | `benchmarks/hybrid_cpp_fuzz.py` |
| 常驻 daemon：复用 / 并行 / env | 顺序 job 同 PID；4 并发 4 个 worker；worker 读到注入的 env（含 CUDA_VISIBLE_DEVICES） | 同左 | `test_daemon_worker_reuse_parallel_and_env` |
| 常驻 daemon：超时/坏 JSON/崩溃/洪泛 | `native 超时（Nms）` / `native worker 响应不是合法 JSON` / `native worker 退出：…` / `native 输出超过限制…`，坏 worker 丢弃、后续 job 重起（PID 变）；`ok:false` 后复用 | 同左 | `test_daemon_go_engine_errors` / `test_daemon_python_engine_errors` / `test_daemon_timeout_kills_and_respawns` |
| 常驻 daemon：启动失败 | ready 超时 200ms → `native worker 启动超时…`；ready 非 JSON → `ready 行不是合法 JSON` | 同左 | `test_daemon_registration_and_startup_failures` |
| 进程树回收 | 超时后 worker 派生的孙进程停止（心跳文件不再增长） | 同左 | `test_process_tree_kill_on_timeout` |
| worker 身份进 key | version 变化 / worker 二进制内容变化 → key 变 → 重新执行；身份不变 → 幂等跳过（daemon 与 oneshot） | 同左 | `test_worker_identity_in_key_and_idempotency` |
| C++ --daemon | primes/hash/sleep 结果正确；非法参数 ok=false 且 worker 复用；超时后重起 | 同左 | `test_cpp_worker_daemon_mode` |

### 6. 坏编码与非法 Unicode

| 输入 | 行为 |
|---|---|
| `steps.jsonl` 混入非法 UTF-8 行 | 只跳过坏行；其余步骤仍是已完成，重跑零调用；DONE compact 清掉坏行 |
| `events.jsonl` 混入非法 UTF-8/坏 JSON/非对象行 | `events()`/`trim_events()` 跳过坏行；好事件可读、trim 正常（只保留合法事件对象） |
| `cache` 混入非法 UTF-8/非对象行/不可哈希 key | 跳过坏行，旧好 key 仍命中；Runner 带 `cache_dir` 不崩（缓存损坏只导致未命中） |
| 步骤名/needs/task_id/context 含未配对代理项（`\ud800`） | Runner 初始化即 `ValueError`（不在 `run()` 中途崩溃）；正常中文/emoji 可用 |
| 步骤 data 含代理项 | 记 `failed`（不崩溃、不留在 running） |

对应测试：`test_security_invalid_utf8_journal_line_is_skipped_without_state_loss`、`test_security_invalid_utf8_events_and_cache_are_skipped`、`test_security_lone_surrogates_rejected_at_init`。

### 7. 信任边界 PoC（不修，明确记录）

**(a) 伪造人工审批**：`state.json` 无签名。任务停在 `waiting`（gate）后，改成 `status=running, approved_step=gate, waiting_input.approved=true, note=forged`，新 Runner 直接执行并 `done`（`gate` 数据为 `{"approved": true, "note": "forged"}`）。有 workdir 写权限者可绕过 `approve()`；`approve(data=...)` 的 `has_override`/`override_data`/`manual_by` 同样只是 `waiting_input` 普通字段（无签名），有写权限者可直接伪造人工修订值与审批人标识，信任边界不变；子工作流在 `<workdir>/subflows/` 下的状态/审批同样无签名，依赖同一 workdir 私有权限。

**(b) 硬链接/符号链接写穿 journal**：预置 `steps.jsonl` 为指向受害者文件的硬链接 → Runner 追加 journal 时写入受害者文件（PoC：`ORIGINAL\n` 后追加，225 字节）；`state.json` 原子替换不写穿。v0.15.0 未实现链接检查（并发下有 TOCTOU；防护靠 workdir 权限）。

**(c) 伪造 journal / 缓存**：保留 key 改 journal 的 data → 重跑跳过、下游读到 `FORGED`（calls=0）；改 cache 的 value → 新 workdir 同 key 命中、`source=cache`、业务函数未执行（calls=0）。

**(d) 锁文件删除**：Windows 上持锁中无法删除 `.lock`（`WinError 32`），第二 Runner 仍被拒；POSIX 上 `flock` 跟随 inode，删除重建可绕过——`test_security_posix_lock_unlink_is_known_trust_boundary` 在 Linux CI 上实测通过（第二 Runner 并发完成）。锁只防误并发，不是安全边界。

**(e) Python 步骤 `timeout` 默认是软超时**：daemon 线程 `join(timeout)`，超时后抛 `TimeoutError` 走重试/降级，但线程无法强杀，可能继续修改外部状态；需要硬超时/可杀可用 `Step(process=True)`（独立子进程 + 杀进程树，`fn` 须可 pickle；这不是安全沙箱，子进程仍以同一用户权限运行、可访问同一文件系统）或 job（内置检查 context / native worker 杀进程）。

**(f) `Step.version` 是主动失效**：不升 version 时改实现仍命中旧结果/缓存；key 用截断 SHA-1，只用于幂等/缓存，不是 MAC。

**(g) native worker 是受信代码**：worker 可执行文件及其内部行为（读写文件、GPU、网络）由注册方负责；taskflow 不做沙箱/降权/文件系统隔离；`Step.job` 的不可信输入必须经注册的 `normalize` 校验后才能进入 `argv`/常驻 `request`；`env` 由注册方给出（可能含凭据/设备可见性配置，按业务敏感信息对待）；超时/丢弃时杀进程树是尽力而为（Windows `taskkill /T /F`、POSIX 进程组；worker 故意 detached/新会话的孙进程不保证回收）；**不强制** CPU/内存/磁盘配额（用容器/cgroup 或 worker 自限）；worker 输出必须有界（1MiB/64KiB 上限）且结果应确定；CuPy、PyTorch CUDA 与 CUDA C++ GPU 真机均已验证（RTX 3060）；CUDA C++ 用 Docker Linux nvcc，Windows 原生 nvcc/MSVC 未安装。

**(h) 进程树回收为尽力而为**：`test_process_tree_kill_on_timeout` 验证常规子进程会被回收；若 worker 主动 `setsid`/创建新进程组/Windows 脱离作业，或 `taskkill` 不可用，孙进程可能残留——worker 自己仍需实现超时/清理。

**(i) worker 身份不是安全 MAC**：`version`/二进制指纹/`Step.version` 进入幂等 key 只为让「换实现/换 worker」自动重跑，不防篡改（有 workdir 写权限者可改 journal/cache）；worker 二进制本身应来自可信来源。

**(k) 故障恢复边界**：`state.json` 损坏/缺失时优先从 `state.json.bak` 恢复任务级字段并叠加 `steps.jsonl` 重放步骤；备份也不可用时 task 级 status/waiting/审批字段不恢复；`state.json.bak` 与 state 同信任边界（无签名，可伪造，需 workdir 私有）；按 key 跳过依赖 context/步骤定义未变；journal 被清空/全坏时重跑；`RunStore.load()` 对「无 journal 且无有效备份的坏 state」仍返回 None；写失败（只读/磁盘满/权限）fail-fast 抛 OSError，不自动重试；磁盘满/掉电/权限错误未做长跑故障注入（只读文件写失败、state/journal 损坏、worker 崩溃、kill Go 已测）。

**(j) CLI / 运行控制不是安全边界**：`python -m taskflow approve` 与 `Runner.approve()` 同语义（无鉴权、持 workdir 单写者锁；有写权限者可直接改 state.json 伪造批准，见 (a)）；`task_timeout`/`budget`/`cancel` 是最佳努力（并行/混血在跑 Python 线程软放弃；顺序模式在步骤间检查；预算超限会软放弃在跑 Python 线程并取消在途 job（Python 不可强杀））；`on_event` 回调在 Runner 线程同步执行，回调抛异常被吞并写 trace；CLI 不执行步骤代码。`notify_url` 是受信配置：Runner 会把事件 JSON（event/task/step/note/by/error 等）POST 到该 URL，不发送 workdir 文件内容或环境变量；webhook 失败只写 trace `notify_error`；使用明文 http 时通知内容在网络中可见，跨主机/不可信网络应使用 https 并在接收端鉴权。

## 四、建议（部署/使用时）

1. **workdir 必须私有**（当前用户可写，Windows ACL / `chmod 700`）；不要在多用户共享或攻击者可写目录跑任务——这是审批/状态/缓存/硬链接风险的根因。
2. 不要把用户输入直接作为步骤名/job 规格；内置 kind 字段全部整数范围校验；自定义 kind 的 `normalize` 必须白名单校验，`argv`/常驻 `request` 只放校验后的值（不要把原始字符串当命令/参数拼进去）；`register_job_kind` 只注册你自己的受信 worker；常驻 worker 的 ready 握手/超时/输出上限按业务调整（`startup_timeout_ms` 默认 30s、`max_output` 默认 1MiB、`env` 不放敏感凭据以免进日志/错误文本）；`GoScheduler.submit()`/Go stdin/`PyScheduler.submit()` 不要暴露给不可信输入。
3. 需要多用户/跨机/审批鉴权/审计/高可用时，用受保护存储 + 外部签名/沙箱/编排平台；当前范围是“单机单用户、一个目录就是数据库”。
4. native worker 进程按受信业务代码管理：用专用账号/容器/权限最小化；GPU worker 的显存/并发由 worker 自己或上层配额控制（taskflow 只限制进程级并发、超时、输出上限与进程树回收）；常驻 worker 会长期持有显存/内存，空闲 worker 在调度器关闭时会被 shutdown/回收。
5. 本地定时/长跑 soak 建议独立于 push CI（当前 8 分钟主 + 2 分钟 chaos 为本地实测；24h 长稳需按目标 OS/真实负载另跑）。
6. CI 已固定 actions 到 commit SHA；Go/C++ 工具链/本机二进制来自可信来源。

## 五、CI 矩阵 / Go race / fuzz / C++ sanitizer（v0.15.0）

**CI 矩阵**（v0.11.0 起三平台）：Linux（116 passed + 5 skipped；下表的 race/fuzz/sanitizer/race soak 与标注步骤）、Windows（115 passed + 6 skipped；Go 单测、pytest、CLI smoke）、macOS（116 passed + 5 skipped；同 Windows）**三个平台全部通过**；无 GPU 时 `test_gpu_worker.py` 的 5 条用例各自 skip，不影响普通 CI；race/fuzz/sanitizer 仅在 Linux 运行（Windows 无 gcc/race 依赖；macOS 无 g++ 时 C++ 参考 worker 用 `c++`/clang 由测试 fixture 编译）。

`ubuntu-latest` 主要步骤：

| 步骤 | 内容 | 结果 |
|---|---|---|
| Build hybrid components | `sh hybrid/build.sh`（Go 调度器 + C++ 参考 worker） | 通过 |
| Go vet | `go vet -C hybrid/go_scheduler ./...` | 通过 |
| Go unit tests (race) | 7 个 Test（哈希向量、素数已知值、参数/校验、超时+取消、并发、native helper、TestRunJobDaemon）+ `-race` | 通过 |
| Go fuzz (10s) | `FuzzHash` / `FuzzPrimes` 各 5s | 通过 |
| Go race soak | `go build -race` + `benchmarks/hybrid_race_check.py`：3 轮×160 随机作业（sleep/hash/primes），检查 DATA RACE | 通过（本地 0 race_lines） |
| C++ sanitizers (ASan/UBSan) + arg fuzz | `g++ -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all` 构建 + `hybrid_cpp_fuzz.py --iterations 200` | 通过 |
| C++ hardened build + arg fuzz | `-O1 -D_GLIBCXX_ASSERTIONS -D_GLIBCXX_DEBUG -fstack-protector-strong` + `hybrid_cpp_fuzz.py --iterations 200` | 通过 |
| Test | 全量 pytest：Linux **116 passed + 5 skip**（Windows 115 + 6 skip；5 条 GPU 用例无卡/无依赖各自 skip）；缺 Go 时 `test_py_fallback.py`/`test_native_jobs.py`/`test_daemon_native.py`/部分控制与故障用例仍运行 | 通过 |
| 失败诊断 | pytest 失败行通过 workflow command 写 annotations | 已配置 |

**本地验证**：`go vet`、`go test -race`（7 Test + 2 Fuzz，含 TestRunJobDaemon 与取消用例）、`pytest`（主环境 115 passed + 6 skipped：POSIX 锁 + 5 条 GPU 用例；含 `test_py_fallback.py` 8 条、`test_native_jobs.py` 7 条、`test_daemon_native.py` 8 条、`test_control_cli.py` 5 条、`test_fault_injection.py` 5 条；GPU venv 全量 120 passed + 1 skipped）、`hybrid_cpp_fuzz.py`（Windows 236 例 bad=0；加固构建 136 例 bad=0；**Docker Linux g++ 14.2 ASan/UBSan 构建 + 236 例 bad=0**）、`examples/native_worker_demo.py`（Go 与 `--no-go` 两条路径）、`examples/gpu_worker_demo.py --device cuda --backend cupy`（**本机 RTX 3060 真机通过**：Go 池 0.794s / Python 保底 0.742s、幂等复跑提交 0）与 `--backend torch`（**PyTorch CUDA 真机通过**：torch 2.9.1+cu126，Go 池 2.259s / Python 保底 2.238s；`tests/test_gpu_worker.py` 5 passed；见 docs/gpu_verification.md）以及 `--device cpu --backend torch`（CPU 协议 smoke）、**CUDA C++ worker**（Docker Linux nvcc 12.4.131 + RTX 3060 透传：直接协议 + `examples/cuda_worker_demo.py` Python 保底 0.546s / Go 池 0.492s，结果正确、幂等复跑 0 提交）、`hybrid_stress`/`hybrid_bench`/`local_extreme`/`hybrid_security_probe`/`hybrid_soak` 均通过（结果 JSON 见 docs/）。**无 Go/g++ 环境**（从 PATH 移除 go/g++）下 `test_py_fallback.py` + `test_native_jobs.py` 的非 Go 用例 10 passed + 5 skipped（native worker 由 Python 保底以子进程执行）。

**仍属边界/未做**：native worker 是受信扩展而非沙箱（无 OS 沙箱/降权/文件系统隔离）；进程树回收是尽力而为（worker 故意 detached 的孙进程不保证回收）；**不强制** CPU/内存/磁盘配额；**CuPy、PyTorch CUDA 与 CUDA C++ 三个 GPU 后端均已在本机真机验证**（RTX 3060；见 docs/gpu_verification.md 与 docs/verification.md），**ASan/UBSan 已用 Docker Linux g++ 14.2 验证**；Windows 原生 nvcc/MSVC 未安装；GPU 显存/多卡配额调度仍未做；常驻 worker 单 job 串行（批处理由 worker 自己实现）；长稳 2+2 / 12+2 分钟 soak 不是 24h；超过 8MB 的步骤名让 Go scanner 退出；`GOMAXPROCS`/内存/并发配额未做多租户隔离；Python 保底内置算子受 GIL 限制；macOS 由 CI 覆盖（无本地实测）。

## 六、复现

```bash
# Python 测试（无 GPU 的 CI：Linux 116 passed + 5 skipped；Windows 115 passed + 6 skipped；GPU 测试在 GPU venv 全量跑出 120 passed + 1 skipped）
TASKFLOW_GO="$(which go)" python -m pytest -q

# 无 Go/g++ 环境（保底 + native worker 由 Python 子进程执行）
python -m pytest -q tests/test_py_fallback.py tests/test_native_jobs.py   # 10 passed + 5 skipped（需 PATH 中没有 go/g++）

# C++ 参数 fuzz（先构建 cpu_worker）
g++ -O3 -std=c++17 -o hybrid/bin/cpu_worker hybrid/cpp/cpu_worker.cpp
python benchmarks/hybrid_cpp_fuzz.py --bin hybrid/bin/cpu_worker --iterations 200 --seed 20261231
g++ -O1 -g -std=c++17 -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer \
  -o /tmp/cpu_worker_san hybrid/cpp/cpu_worker.cpp
python benchmarks/hybrid_cpp_fuzz.py --bin /tmp/cpu_worker_san --iterations 200 --seed 20261231

# Go race / fuzz
go build -C hybrid/go_scheduler -race -o /tmp/go_scheduler_race .
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --rounds 3 --jobs-per-round 160 --seed 20261231
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzHash -fuzztime=5s)
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzPrimes -fuzztime=5s)

# 安全探针
python benchmarks/hybrid_security_probe.py --out docs/hybrid_security_results.json
```

## 七、文件清单

```
tests/test_hybrid_security.py      9 条安全回归（注入/协议/坏编码/代理项/POSIX 锁；Windows skip 1）
tests/test_hybrid.py               13 条 Go 并发/缓存/审批/幂等/退避/超时
tests/test_local_extreme.py        6 条本地增强（超时/退避/version）
tests/test_py_fallback.py          8 条 Python 保底（输出/自动回退/并发/校验/超时/对拍）
tests/test_native_jobs.py          7 条自定义 JobKind / native worker（双引擎/超时/输出上限/C++ worker/并行/幂等缓存）
tests/test_daemon_native.py         8 条常驻热池（复用/并行/env、超时重起、失败模式、启动超时、身份进 key、进程树回收、C++ daemon）
tests/test_control_cli.py           5 条运行控制/CLI（on_event、成本预算、任务超时与取消、外部 cancel、list、inspect/approve/events/trim/compact）
tests/test_fault_injection.py        5 条故障注入（state 损坏/删除、journal 坏行、写失败、worker 崩溃风暴、kill Go 续跑 native daemon）
benchmarks/hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
benchmarks/hybrid_cpp_fuzz.py      C++ 参考 worker 参数 fuzz（可配 ASan/UBSan）
docs/hybrid_security_results.json  最近一次探针结果
src/taskflow/jobs.py               内置 job 校验 + JobKind 注册表（oneshot/daemon normalize/argv/worker/env/version/job_to_wire）
src/taskflow/cli.py                 运维 CLI（inspect/approve/reject/cancel/pause/resume/list/cache-stats/cache-prune/gc/events/trim-events/compact；持锁/只读边界见三.7.j）
src/taskflow/state.py                RunStore：state 损坏/缺失时从 steps.jsonl 重放已完成步骤（见三.7.k）
src/taskflow/hybrid.py             job 协议 / job_to_wire；GoScheduler / open_scheduler
src/taskflow/py_scheduler.py       PyScheduler（纯 Python 保底；内置算子 + native worker 子进程；无 exec 任意命令）
src/taskflow/runner.py             timeout/retry_*/version；job 调度（内置/native/保底）
hybrid/go_scheduler/main.go        Go 并发池 + 内置 primes/hash/sleep + native oneshot 执行（argv/超时/进程树/输出上限/env）
hybrid/go_scheduler/daemon.go      native daemon 热池（ready/spawn/复用/丢弃/关闭）
hybrid/go_scheduler/proc_windows.go / proc_unix.go   进程树回收（taskkill /T /F / POSIX 进程组）
hybrid/go_scheduler/main_test.go   7 个单测（含 TestRunJobDaemon）+ FuzzHash/FuzzPrimes
hybrid/cpp/cpu_worker.cpp          C++ 参考 native worker（primes/hash；CUDA/GPU 同一契约）
hybrid/cpp/cuda_worker.cu          CUDA C++ 参考 worker（daemon；nvcc 编译；GPU 真机验证）
examples/cuda_worker_demo.py       CUDA C++ worker 注册/运行/幂等演示
.github/workflows/ci.yml           CI 矩阵 Linux/Windows/macOS（Linux：Go vet/单测 race/fuzz/race soak + C++ ASan/UBSan+加固 fuzz；三平台：pytest + CLI smoke；121 测例（5 条 GPU 用例无卡/无依赖时各自 skip）；actions 固定 SHA）
```
