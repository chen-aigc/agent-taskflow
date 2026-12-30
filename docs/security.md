# 安全测试报告（taskflow 混血版，v0.6.0）

> 日期：2026-12-31 · 范围：`feat/hybrid-go-cpp` 分支的 Python 编排 + Go 执行池 + C++ CPU worker（不包含 manju 等调用方业务）。测试仅在本机对本人仓库进行，未对任何外部系统做探测。

## 一、结论摘要

| 项 | 结果 |
|---|---|
| 自动化安全测试 | `tests/test_hybrid_security.py`（7 → **11 条**，其中 POSIX 锁边界 1 条在 Windows skip）；全量测试 68 → **79 条**（Linux CI 79 passed；Windows 本地 78 passed + 1 skipped） |
| 静态检查 | 无 `shell=True` / `os.system` / `eval` / `exec` / `pickle`；Go 仅 `exec.CommandContext` 直接执行；`go vet` 通过；g++ `-Wall -Wextra -Wpedantic` 无警告；`g++ -fanalyzer` 无告警（本地）；无密钥/凭据命中；CI 已加 `permissions: contents: read`、`persist-credentials: false`、`timeout-minutes: 20`，三个 actions 固定到 commit SHA |
| 已修复（v0.5.2） | ① Go 无上限缓冲 C++ stdout/stderr（64MiB 洪泛曾使 Go RSS 457.6MB）→ 加 **stdout 1MiB / stderr 64KiB** 上限并 fail-closed；② `job_to_wire` 现在对可变 `Step.job` **分发时重新规范化**（多余字段丢弃、非法值拒绝） |
| 已修复（v0.5.3） | ③ 非法 UTF-8 的 journal/events/cache 行只跳过该行（原来一条坏字节会让整份 journal 当无状态、全部步骤重跑，或让 `events()`/`trim_events()`/`Cache()` 抛 `UnicodeDecodeError`）；④ 步骤名/task_id/context 含未配对代理项时初始化即 `ValueError`（原来 `run()` 中途抛 `UnicodeEncodeError`，状态可能停在 running） |
| 已修复（v0.5.4） | ⑤ `GoScheduler(cpp_bin=相对路径)` 初始化解析为绝对路径（原来初始化通过、执行时被 Go 以“必须是绝对路径”拒绝）；⑥ Linux CI 自 v0.2.3 起一直失败的根因：`test_deep_nested_json_fails_gracefully` 硬假设 3000 层嵌套必然 `RecursionError`，CI 的 Python 能序列化 → 改为解释器自适应；同时 CI 增加 Go race、ASan/UBSan、GLIBCXX 加固构建与失败 annotations |
| 补充验证（v0.5.5） | ⑦ C++ ASan/UBSan 从 8 例冒烟扩到 **236 例参数 fuzz**（36 固定边界 + 200 随机，固定 seed）；⑧ Go 新增 5 个单测 + 2 个 fuzz target（`go test -race` + fuzz 各 5s）；⑨ Go race 从固定 140 作业扩为 **3 轮×160 随机作业浸泡**（480 作业）；CI run `52803141640` 全部 success |
| 持续浸泡（v0.5.6） | 20 分钟主浸泡：**10,502 周期 / 211,508 步 / 168,048 作业 / 0 失败**（1,500 个 WAITING+approve、10,497 次缓存命中、4/4 次 kill Go 恢复；Go RSS 6.3→18.1MB 峰值 19.8MB、Py 24.1→25.6MB、线程 4–7）；3 分钟 chaos 专项：**32/32 次 kill Go 恢复**、0 失败 |
| 本地极致增强（v0.6.0） | `Step(timeout)`（job 硬超时 / Python 软超时）、`retry_delay/backoff/max_delay/jitter`、`Step(version)` 参与 key；新增 6 条测试（全量 85：Linux 85 passed / Windows 84 passed + 1 skipped）；本地极限基准 10 万步 4.685s、2 万 Go 作业 2.452s、1000 C++ 作业 2.828s；CI run `52812398021` 全绿 |
| 未发现的问题 | 通过 `Step(job=...)` 的 job 字段注入、步骤名注入协议、shell 元字符路径注入、畸形 Go 协议打崩/挂起、非 JSON 结果被当成功等均未发现成功利用 |
| 接受的残余风险 | workdir 状态/审批/缓存无完整性签名（可伪造 approval）；journal 追加跟随预先创建的硬链接/符号链接；`GoScheduler.submit()`/Go stdin 是受信低层执行原语；worker 无 OS 沙箱且继承环境变量；SHA-1 指纹不是 MAC |

## 二、威胁模型

**受信（不在本库防护范围内）**
- 业务代码、`Step` 定义与 `Step(job=...)` 规格本身（步骤名、job 数据是代码/调用方给的）。
- `workdir` 目录及其中已有文件（状态/审批/journal/缓存）；`cpp_bin`、`go_bin` 二进制；Python 进程与 Go 调度器的启动参数/环境。
- `GoScheduler` 对象本身与 `GoScheduler.submit()` 低层 API、直接写入 Go stdin 的调用方。

**不可信 / 需验证的输入面**
- worker（C++ 子进程）产生的 stdout/stderr 与退出行为（可能 bug、异常输出、被替换的构建产物）。
- Go 发回 Python 的协议消息（可能坏行、非 JSON、未知 id、协议错误、提前退出）。
- 若业务把用户输入拼进 `job` 规格或步骤名：类型/范围/额外字段/换行/引号/NUL 等（本次重点测）。
- 资源消耗：超大输出、超多作业、`max_workers` 远大于 Go 池、超时/强杀。

**明确不在范围**：多租户服务端、网络接口、远程攻击者、跨机调度（本项目单机、无监听端口）；同一 OS 用户/管理员权限的本地攻击者（可改仓库/二进制/工作目录，属于完全控制）；供应链（Go/C++ 工具链、系统动态库）。

## 三、攻击面与测试结果

### 1. `Step(job=...)` → Go → C++ 参数注入

| 测试 | 结果 |
|---|---|
| job 附带 `bin`（cmd.exe）、`args`（`/c echo pwned > canary`）、`cmd`、`shell`、`env`、`cwd` | `normalize_job` 全部丢弃，只保留白名单字段；canary 文件未创建；`primes` 结果正常（count=168） |
| `n`/`size`/`rounds` 为字符串、浮点、bool、负数、超上限；`mode` 为 `primes;whoami`、`../../Windows/System32/cmd.exe`；`kind=shell` | 初始化即 `ValueError`，不会进入 Go |
| 进程内改写 `step.job`（绕过构造时校验）：附加 `bin/args` | 分发时重新 `normalize_job`，多余字段丢弃、仍正常执行 |
| 进程内改写 `step.job`：`n="1000; echo pwned > canary"` | 分发时 `ValueError`，Runner 将步骤记为 `failed`，Go 未收到该作业，canary 未创建，调度器仍存活 |
| `cpp_bin` 所在路径含空格、`&`、`$x`、中文（`hyb space & 中文 $x (1)`） | 正常运行、结果正确；Go 直接 exec 不经过 shell，元字符不解释 |
| `GoScheduler(cpp_bin=目录 / 不存在路径)` | `FileNotFoundError`（启动前拒绝） |
| 低层 `submit` 传：未知 kind、相对 bin、目录 bin、NUL 参数（`primes 1000\x00`）、多传一个 argv、go hash 越界 | 全部返回 `ok=false` 或错误：相对路径→“必须是绝对路径”；目录/不存在→“不存在或不是文件”；NUL→`fork/exec ...: invalid argument`；多余 argv→C++ 退出码 2；越界→参数错误；均为合法 JSON，不崩溃 |
| 原始 Go stdin 发送坏 JSON、非法 UTF-8、未知 op、缺 id | 坏行只写 stderr（`坏请求`），未知 op 回 `{"op":"error"}`，缺 id 回 `ok=false`；后续合法请求/`ping` 仍正常；**stdout 全部是合法 JSON** |

证据：`tests/test_hybrid_security.py::test_security_job_spec_injection_rejected_or_stripped`、`test_security_mutated_job_is_revalidated_at_dispatch`、`test_security_cpp_bin_path_with_shell_metachars`、`test_security_malformed_go_protocol_fails_closed`；探针 `docs/hybrid_security_results.json`。

### 2. 步骤名注入 JSON Lines 协议

步骤名含 `"`、`\n`、伪 `{"op":"shutdown"}` / 伪 `submit`、`\r\n`、NUL。实测：`json.dumps` 正确转义，Go 按 id 原样回传，任务 `done`、步骤名集合完全一致、没有多出“ghost”步骤、Go 仍存活且 `ping` 正常、journal 重放一致。`tests/test_hybrid_security.py::test_security_step_name_cannot_inject_protocol`。

超大步骤名：8.5MB（超过 Go `bufio.Scanner` 8MB 行上限）→ Runner 在 **0.11s 内 fail-closed**（`failed`，`Go 调度器意外退出`），不挂起；但 Go 进程退出（该 scheduler 不能再用）。步骤名由代码定义，正常不会这么大；**不要把不可信输入直接作为步骤名**（见残余风险）。

### 3. worker 输出洪泛（已修复）

旧 Go（v0.5.1 及之前）把 C++ 子进程 stdout/stderr 整段读入内存再作为 `result.output` 发给 Python：测试 worker 向 stdout 写 64MiB 时，旧 Go 峰值 **457.6MB**、Python 峰值 **152.2MB**、耗时 0.81s、`ok=true` 且 output 67,108,864 字节；stderr 写 4MiB 时 Go 峰值 16.2MB。

v0.5.2 在 Go 侧用 `limitedBuffer` 限制 **stdout 1MiB、stderr 64KiB**（超出后仍继续读走/丢弃，避免子进程阻塞，然后返回 `ok=false`）：

| 场景 | 旧 Go（无上限） | 新 Go（v0.5.2） |
|---|---|---|
| worker stdout 64MiB | 0.81s，`ok=true`，Go 峰值 **457.6MB**，Py 峰值 **152.2MB** | 0.17s，`ok=false`，`cpp stdout 输出超过限制（1MiB）`，Go 峰值 **11.4MB**，Py 峰值 **23.5MB** |
| worker stderr 4MiB | 0.03s，`ok=true`，Go 峰值 16.2MB | 0.02s，`ok=false`，`cpp stderr 输出超过限制（64KiB）`，Go 峰值 **7.3MB** |

Runner 层同样按失败处理（不会把截断输出当成功结果写 journal）。测试：`test_security_worker_output_limits`；探针：`benchmarks/hybrid_security_probe.py`。

> 说明：worker（`cpp_bin`）本身是受信构建产物；这一项是防“bug/异常 worker 把调度器/编排进程内存打爆”的纵深防御，不防恶意二进制（恶意二进制本来就能以当前用户权限做任何事）。

### 4. 异常 Go 结果 / 协议错误 fail-closed

用假调度器注入：输出不是合法 JSON → 步骤 `failed`（`job 输出不是合法 JSON`），不写成功 entry；未知 id 的结果 → 忽略（trace `go_unexpected_result`），真实结果正常入库；`protocol_error` → 任务 `failed`（`Go 协议错误`）；`eof` → 任务 `failed`（`Go 调度器意外退出`）。测试：`test_security_malformed_go_results_fail_closed`。

### 5. 超时、强杀与资源

- **超时**：`exec.CommandContext` 到 `job_timeout_ms` 会杀 C++ 子进程；压力测试中 24×primes(80M)/40ms：首次只提交 8 个（有界）、0.4s 后子进程残留 0、任务 `failed`；换正常超时恢复后 24 步全部 `done`。
- **超额提交**：Go `jobs` channel 满时阻塞背压（v0.5.1 修复），1300 个作业/4 workers/`max_workers=1500` 全部完成；1200 作业/1 worker 回归测试通过。
- **强杀 Go**：Runner 0.28s 返回 `failed`；在跑的 C++ 子进程成为孤儿并自然跑完（约 1.5s 内清空），不会自动回收（已知边界）。
- **job 规格范围**：单作业被限制在 `N ≤ 2e8`、`size ≤ 5e7`、`rounds ≤ 1e5`、`sleep ≤ 3.6e6ms`，默认超时 10 分钟；若未来把 job 规格开放给不可信用户，仍需在外部加配额（当前是代码定义）。

### 6. 信任边界 PoC（未修复，明确记录）

**(a) 伪造人工审批**：`state.json` 是纯 JSON、无签名/MAC。实测：任务停在 `waiting`（step `gate`）后，把 `state.json` 改为 `status=running, approved_step=gate, waiting_input.approved=true, note=forged`，新 Runner 直接执行并 `done`，`gate` 数据为 `{"approved": true, "note": "forged"}` —— **有 workdir 写权限的人可以绕过 `approve()`**。同理也可伪造 journal 成功条目（key 算法公开、无密钥）。

**(b) 预先硬链接/符号链接写穿 journal**：在 workdir 预先把 `steps.jsonl` 硬链接到另一个文件（Windows 普通用户可创建同卷硬链接；POSIX 同理/可用符号链接），Runner 追加 journal 时会写进受害者文件（实测 victim 从 `ORIGINAL\n` 变成 `ORIGINAL\n{"name": ...}`，224 字节）。`state.json` 用临时文件+`os.replace`，硬链接不会被写穿；但 `steps.jsonl`/`events.jsonl`/`cache` 以追加方式打开，会跟随链接。v0.5.2 未加链接检查（并发攻击下有 TOCTOU，真正的防护是目录权限）。

**(c) `GoScheduler.submit()` / Go stdin 是低层执行原语**：Go 的 `kind=cpp` 接受任意绝对路径 `bin` 与任意 `args` 数组（`exec.CommandContext` 直接执行）。白名单只在 Python 的 `Step(job=...)` → `normalize_job` → `job_to_wire` 路径上。**不要把 `GoScheduler.submit()`、Go stdin 暴露给不可信输入**；`cpp_bin`/`go_bin` 必须来自可信来源。

**(d) worker 权限与环境**：C++ 子进程以当前用户身份运行、继承 Python/Go 环境变量，无 OS 沙箱/降权。`cpp_bin` 被替换即等同任意代码执行；不要给它传敏感环境变量（本库自带的 `cpu_worker` 不读取环境）。

**(e) SHA-1 指纹不是安全 MAC**：`fingerprint` 只用于幂等/缓存 key（截断 20 hex），不用于身份认证或完整性；不要用 key 做安全判断。

**(f) 伪造 journal / 缓存结果（v0.5.3 新增 PoC）**：保留 key 只改 `steps.jsonl` 里的 `data` → 重跑时该步骤仍被当作已完成跳过、下游拿到伪造数据（实测 `{"tag":"FORGED"}`，业务函数 calls=0）；把 `cache` 文件里某 key 的 `v` 改成伪造值 → 换新 workdir 同 key 命中，`source=cache`、业务函数 calls=0（实测 `{"v":"FORGED_CACHE"}`）。journal / cache 与 state.json 一样属于 workdir 受信文件。

**(g) 锁文件删除（跨平台差异）**：Windows 实测 Runner 持锁期间无法删除 `.lock`（`WinError 32`），第二个 Runner 仍被拒绝；POSIX 上 `flock` 跟随 inode，删除 `.lock` 再新建可绕过单写者锁——v0.5.4 新增 `test_security_posix_lock_unlink_is_known_trust_boundary`，在 Linux CI 上实测通过（第二个 Runner 并发完成）。有此权限的人本就能改 workdir 内状态，仍归入同一信任边界；不要依赖该锁做安全隔离。

### 7. 非法编码与孤立 Unicode（v0.5.3 已修）

| 输入 | v0.5.2 行为 | v0.5.3 行为 |
|---|---|---|
| `steps.jsonl` 追加一行非法 UTF-8 | `RunStore.load()` 返回 `None`（整份状态丢弃）→ 下次 run 全部步骤重跑（实测 2 步都再次执行） | `_replay_steps` 二进制逐行 decode，只跳过坏行；2 步仍是已完成，重跑 calls=0；DONE 时 compact 顺手清掉坏行 |
| `events.jsonl` 追加非法 UTF-8 | `events()` / `trim_events()` 抛 `UnicodeDecodeError` | 两方法均跳过坏行；好事件仍可读、trim 正常 |
| `cache` 文件追加非法 UTF-8 | `Cache(path)` 抛 `UnicodeDecodeError`（Runner 带 cache_dir 初始化失败） | 只跳过坏行，旧好 key 仍命中；Runner 可正常使用 |
| 步骤名 / `context` 含 `\ud800` | `Runner.run()` 抛 `UnicodeEncodeError` | Runner 初始化即 `ValueError`（步骤名/needs/task_id/context 均校验）；正常中文/emoji 可运行 |
| 步骤 data 含 `\ud800` | 记 `failed`（已有） | 不变（`failed`，不崩溃、不留在 running） |

测试：`test_security_invalid_utf8_journal_line_is_skipped_without_state_loss`、`test_security_invalid_utf8_events_and_cache_are_skipped`、`test_security_lone_surrogates_rejected_at_init`。

### 8. 扩展 PoC 与模糊测试（v0.5.3 增补）

- **伪造 journal / cache**：见上面 (f)，已写入探针结果 `docs/hybrid_security_results.json`。
- **低层 `submit()` 任意可执行文件**：`GoScheduler.submit("low","cpp",{"bin":cmd.exe,"args":["/c","echo LOWLEVEL_EXEC_OK"]})` 实测 `ok=true, output="LOWLEVEL_EXEC_OK"`；再次确认白名单只在 `Step(job=...)` 路径（见 (c)）。
- **锁文件**：见上面 (g)。
- **C++ worker 参数 fuzz**（16 组：`+1000`、前导空格、`0x10`、`1e3`、超大整数、空串、负数、`rounds=0/-1/超上限`、多余参数、大小写模式、缺参数、小数、阿拉伯数字）：退出码全部 ∈ {0, 2}，无崩溃/挂起；`primes +1000` 与前导空格被 `strtoll` 接受为 1000（结果正确，无害）；其余越界/非法均 stderr 报错退出 2。
- **CI 配置加固**：`.github/workflows/ci.yml` 顶层 `permissions: contents: read`、`actions/checkout` 的 `persist-credentials: false`、job `timeout-minutes: 20`；`actions/checkout@v4` → `11d5960a326750d5838078e36cf38b85af677262`、`actions/setup-python@v5` → `a26af69be951a213d495a4c3e4e4022e16d87065`、`actions/setup-go@v5` → `40f1582b2485089dde7abd97c1529aa768e1baff`（v0.5.4 已固定）；后续可用 Dependabot/Renovate 自动更新 SHA。

### 9. Linux CI、Go race 与 C++ sanitizer 验证（v0.5.4）

此前本地只有 Windows；v0.5.4 用 GitHub Actions（`ubuntu-latest`）完成真实 Linux 验证。首次全绿：**run `52801877476`**（commit `4d99ba1`，2026-12-31），所有步骤成功：
> 加入 POSIX 锁边界测试后的最终提交 `342b367` 的 **run `52802353375`** 也全部 success（Linux 79 passed，含该 POSIX 测试）。

| CI 步骤 | 内容 | 结果 |
|---|---|---|
| Build hybrid components | `sh hybrid/build.sh`（g++ + go 1.23.x） | 通过 |
| Go vet | `go vet -C hybrid/go_scheduler ./...` | 通过 |
| Go race detector | `go build -race` + `benchmarks/hybrid_race_check.py`：140 个并发作业（80 sleep + 40 Go hash + 20 C++ primes），检查调度器 stderr 是否出现 `DATA RACE` | 通过（本地 Windows 同样 `race_lines=0`） |
| C++ sanitizers (ASan/UBSan) | `-fsanitize=address,undefined -fno-sanitize-recover=all` 构建并运行 4 个正常用例（primes 1000/2M、hash 1024×3、1M×5）+ 4 个非法参数用例 | 通过（Linux 上 libasan/libubsan 可用；本机 MSYS2 缺运行库，未在 Windows 跑 ASan） |
| Test | 全量 pytest（79 tests，含 POSIX 锁边界、混血与安全用例） | 通过 |
| C++ hardened build tests | `TASKFLOW_CXXFLAGS="-O1 -D_GLIBCXX_ASSERTIONS -D_GLIBCXX_DEBUG -fstack-protector-strong"` 重新构建 C++ worker 并跑混血/安全 23 条 | 通过 |

其他说明：
- 本地 Windows 验证：`TASKFLOW_CXXFLAGS` 加固构建 23 passed；`g++ -O1 -std=c++17 -D_GLIBCXX_ASSERTIONS -fstack-protector-strong -Wall -Wextra -Wpedantic -fanalyzer`（编译期静态分析）exit 0；MSYS2 无 `libasan`/`libubsan`（`cannot find -lasan/-lubsan`），所以 ASan/UBSan 只在 Linux CI 执行。
- 修复的 CI 根因：`test_deep_nested_json_fails_gracefully` 在 CI 的 Python 3.12 下 3000 层嵌套可被 `json.dumps` 序列化 → 任务正常 `done`，原断言 `failed` 失败。改为先探测 `json.dumps(d)`：抛 `RecursionError` 则断言 `failed`/`ValueError`，否则断言正常 `done`。这把“库对递归溢出的兜底”与“解释器是否抛递归溢出”解耦。
- 修复 `GoScheduler(cpp_bin=相对路径)`：初始化即 `Path(...).resolve()`，避免 `is_file` 通过但 Go 层报“必须是绝对路径”。
- 仍未做/边界：ASan/UBSan 目前是冒烟用例，不是对全部 16 组 fuzz 在 sanitizer 下运行；Go race 检查是固定 140 作业的工作负载，不是持续 fuzz；POSIX 锁绕过已有测试确认是已知边界；workdir 状态/审批/缓存伪造仍是文档化的信任边界（不修）。

### 10. 补充项：C++ sanitizer fuzz、Go 单测/fuzz、随机 race 浸泡（v0.5.5）

CI run **`52803141640`**（commit `d86532c`）全部 success（其后文档提交 `764f0e2` 的 run `52803566446` 同样全绿），新增/升级步骤：

| 项 | 内容 | 结果 |
|---|---|---|
| C++ ASan/UBSan + 参数 fuzz | `benchmarks/hybrid_cpp_fuzz.py`：36 个固定边界 + 200 个随机 argv（seed `20261231`，共 236 例）；断言 `rc ∈ {0,2}`、stderr 无 `AddressSanitizer`/`UndefinedBehaviorSanitizer`/`LeakSanitizer`/`runtime error:`、`rc=0` 时 stdout 恰好一行合法 JSON（`mode ∈ {primes,hash}`）、`rc=2` 时 stderr 非空 | Linux CI 通过；本地加固版（`-O1 -D_GLIBCXX_ASSERTIONS -D_GLIBCXX_DEBUG -fstack-protector-strong`）与 release 版同样 236 例 `bad=0`（42 成功 + 194 参数拒绝） |
| Go 单测（`-race`） | 新增 `hybrid/go_scheduler/main_test.go`：已知哈希向量（1024×3 = `fc3a7d5677125325`）、`limitedBuffer` 上限/截断、`runJob` 校验（未知 kind、越界、负 sleep、相对 bin）、相对 bin 拒绝、8 goroutine 并发 `runJob` | 本地 `go test -race` 通过（2.9s）；Linux CI 通过 |
| Go fuzz | `FuzzLimitedBuffer`（任意输入下 buffer 永不超限、内容/truncated 标记正确）、`FuzzGoHash`（把输入钳到 size≤1024、rounds≤8，验证输出合法 JSON 与 bytes/hash 长度） | 本地 3s：约 99.7 万 / 60.1 万次执行，0 失败；CI 各 5s 通过 |
| Go race 随机浸泡 | `benchmarks/hybrid_race_check.py`：seed `20261231`，3 轮 × 160 作业随机混合（sleep / Go hash / C++ hash / C++ primes），`GORACE=halt_on_error=1`；每轮检查状态/步骤数/提交数/事件队列/DATA RACE | 本地与 CI 均 480 作业、**0 DATA RACE**、0 问题 |
| C++ 加固构建 + fuzz + 测试 | `-D_GLIBCXX_ASSERTIONS -D_GLIBCXX_DEBUG -fstack-protector-strong` 构建后跑 236 例 fuzz + 23 条混血/安全测试 | Linux CI 通过；本地 236 例 bad=0、23 passed |

**Windows 上 ASan/UBSan 仍不可用（已确认）**：本机没有 clang/LLVM/MSVC（`clang`/`clang++`/`cl` 均不存在），MSYS2 ucrt64 gcc 16.2.0 未带 `libasan`/`libubsan`（链接报 `cannot find -lasan` / `-lubsan`）。本地替代验证：`_GLIBCXX_DEBUG`/`_GLIBCXX_ASSERTIONS` + stack protector 构建跑 236 例 fuzz（bad=0）、release 版 236 例 fuzz、`g++ -fanalyzer`（无告警）；真正的 ASan/UBSan 在 Linux CI 执行。

**压测/fuzz 期间发现的一个编码观察（非安全缺陷）**：Windows 下 C++ 的 stderr 会把源码里的 UTF-8 中文（如“未知模式: ”）和 ANSI/GBK 编码的 argv 混在一起，直接按 UTF-8 严格解码会失败；Go 侧 JSON 编码会把非法 UTF-8 替换为 U+FFFD，Runner 日志正常；`hybrid_cpp_fuzz.py` 改用字节捕获 + `errors="replace"` 后 236 例通过。不影响协议/状态安全，但说明 **Windows 上不要把非 ASCII 的 argv 当作可靠的错误文本来源**。

**仍属边界/未做**：fuzz 是 236 例确定性用例（不是无限/覆盖引导的 C++ fuzz）；Go fuzz 在 CI 各 5s（不是长时 fuzz）；CI 里的 race 浸泡是 3×160 随机负载（用于快速回归）；更长的 soak 见第 11 节（20 分钟，本地/夜间运行，不放进每次 CI）；Windows 无 sanitizer 工具链；workdir/低层 API 信任边界不变。

### 11. 生产形态持续浸泡（soak，v0.5.6）

**为什么 CI 里只放“3 轮×160 作业”的短浸泡**：每次 push 的 CI 需要 1–3 分钟级反馈，20 分钟 soak 放进每次提交会让 CI 变慢、在共享 runner 上还引入负载抖动；长稳结论应由独立的 soak（本地手动或夜间/手动触发的 workflow）给出。因此 v0.5.6 新增独立脚本 `benchmarks/hybrid_soak.py`，在本机 16 核跑了 20 分钟主浸泡 + 3 分钟高频 chaos 专项；没有把它接进每次 push 的 CI。

**主浸泡负载模型**（每个普通周期，fresh workdir + 共享 cache）：

- Python 步骤：`py_a`、`py_flaky`（retries=2，每次首调用失败、第二次成功，断言 attempts=2）、`cached`（`cache=True`，跨周期命中）、`join`（校验 10 个 sleep、3 个 Go hash、2 个 C++ hash 的哈希/字节、1 个 C++ primes 的计数、py_a 的周期号、py_flaky 的 attempts、cached、gate）。
- 外部作业 16 个：10×Go sleep(0–2ms) + 3×Go hash(200k×2) + 2×C++ hash(500k×2) + 1×C++ primes(1M)；`workers=8`，`max_workers=8`。
- 每 7 个周期插入 `gate`：首次 `Runner.run()` 必须返回 `waiting/gate`，`approve("soak")` 后新 Runner 恢复完成；同时验证 gate 前不提交任何依赖作业。
- 每 20 个周期 `fsync=True`（durable 路径），其余 `fsync=False`。
- 每 2500 个周期注入 chaos：12 个 sleep(200ms) 作业跑到一半 `kill` Go → Runner 必须 `failed`（`Go 调度器意外退出`）；关闭旧调度器、启动新调度器，用同一 workdir 重跑 → 必须 `done` 且 12 步齐全。
- 每周期断言：状态 done、步骤数（20 或 21）、join 数据、py_flaky attempts=2、cached source（首周期 `""`，之后 `cache`）、Go 提交数增量=16、journal 行数=步骤数、事件队列 qsize=0、pump 线程 0、gate 数据正确。
- 采样：每 5 秒记录 Go RSS、Python RSS、线程数、pump 线程数（共 240 个样本）。

**20 分钟主浸泡结果**（本机 16 核，Windows，seed `20261231`）：

| 指标 | 结果 |
|---|---|
| 时长 / 周期 | 1200.0s；**10,502 周期**（普通 10,498，其中带 gate 的 WAITING 周期 1,500；chaos 4） |
| 步骤 / 外部作业 | **211,508 步**；**168,048 个 Go/C++ 作业提交** |
| 失败 | **0**（所有周期不变量通过） |
| WAITING/审批 | 1,500 个带 gate 的周期全部 waiting→approve→done |
| 缓存 | 10,497 次 `cached` 命中（除首周期和 4 个 chaos 周期） |
| 重试 | 每个普通周期 py_flaky attempts=2（10,498 次重试路径） |
| kill Go / 恢复 | 4 次 kill（周期 2500/5000/7500/10000），**4/4 恢复 done**，每次约 0.85s |
| 周期耗时 | p50 94.4ms / p95 186.7ms / max 858.0ms / avg 112.4ms；176.25 steps/s |
| Go RSS | 启动 6.3MB → 峰值 19.8MB → 结束 18.1MB（4 次重启后重新爬升并稳定在约 18–19MB） |
| Python RSS | 24.1MB → 25.6MB（峰值 25.8MB） |
| 线程 | 全程 4–7（主线程+sampler+2 个 Go 读线程=4；运行中 pump/恢复瞬时增加），结束后回落 4 |
| 结果文件 | `docs/hybrid_soak_results.json`（含 240 个资源采样点与 4 条 chaos 记录） |

**3 分钟高频 chaos 专项**（seed `99`，每 40 周期 kill Go，其他同上、fsync 每 10 周期）：

| 指标 | 结果 |
|---|---|
| 时长 / 周期 / 步 | 180.1s；**1,310 周期**（normal 1,278、waiting 229、chaos 32）；**26,173 步** / 21,088 作业 |
| 失败 / 恢复 | **0 失败**；**32/32 次 kill Go 全部恢复 done** |
| 周期耗时 | p50 98.4ms / p95 251.2ms / max 870.8ms / avg 135.0ms；145.34 steps/s |
| RSS / 线程 | Go 6.3→峰值 14.3MB（末 14.0）；Python 24.1→25.2MB；线程 2–7 |
| 结果文件 | `docs/hybrid_soak_chaos_results.json` |

**结论与限制**：
- 20 分钟持续混合负载下：无步骤失败、无状态/哈希校验错误、无事件队列积压/线程泄漏迹象；Go RSS 在约 20MB 内稳定、Python RSS 在约 26MB 内稳定；kill Go 后恢复 36/36 次成功（主 4 + 专项 32）。
- 这不是 24h/多机长稳：单机、Windows、workers=8、作业规模偏小（C++ primes 1M / hash 500k×2）、fsync 只覆盖 1/20 周期；未覆盖磁盘满、断电、权限拒绝、磁盘 IO 错误、Python 进程被杀、多进程并发写同一 workdir、Go 被 SIGKILL 时 C++ 子进程清理（已知孤儿边界）。生产上线前应按真实作业规模/时长（建议 ≥ 24h 或按业务峰值模型）在目标 OS 上重跑本脚本，并加磁盘/断电/权限故障注入与外部监控。
- 夜间/长跑方式：直接 `python benchmarks/hybrid_soak.py --minutes 60 --workers 8 --chaos-every 2500 --out ...`，或按需加一个手动触发的 GitHub Actions workflow（本轮未加，避免默认消耗 Actions 分钟数）。

### 12. 本地极致增强的边界（v0.6.0）

- **Python 步骤 `Step(timeout=秒)` 是软超时**：`_call_with_timeout` 用 daemon 线程 `join(timeout)`，超时后抛 `TimeoutError` 进入重试/fallback/failed，但被放弃的线程**无法强杀**，会继续运行到自然结束，可能继续修改外部状态/占用资源。需要硬超时/可杀的任务请写成 `job` 步骤（Go 端按 `spec.timeout_ms` 杀 C++ 子进程或中断 go/sleep）；Python 步骤仍建议把重活拆给外部服务并让调用可取消。
- **job 步骤超时**：`Step.timeout` 换算为毫秒通过 `submit_job(..., timeout_ms=)` 传给 Go，覆盖调度器级 `job_timeout_ms`；`cpp` 用 `exec.CommandContext` 杀进程、`go hash` 每 65536 次迭代检查 context、`sleep` 到点取消。超时错误计入 `retries`，退避后重试，仍失败走 `fallback`。
- **重试退避/抖动**：`retry_delay * backoff^(n-1)`，封顶 `retry_max_delay`，乘性抖动 `[1-j, 1+j]`（j∈[0,1]）；job 重试由 daemon 定时线程在退避到期后投递 `go_retry_ready`，退避期间仍占在途名额；任务已失败/WAITING 时不再提交退避中的重试。`jitter` 使用 `random`，不保证可复现的精确耗时（结果数据仍确定）。
- **`Step.version`**：非 None 时进入所有路径的 key；这是**主动失效**机制——改了实现/提示词/算法但输入不变时，不升 version 仍会命中旧结果/旧缓存（与旧版一致）。默认 None 保持旧 key 不变，可无缝续跑旧任务。
- **本地极限基准**（`docs/local_extreme_results.json`）：10 万步 4.685s（RSS 161.6MB）、2 万 Go 作业 2.452s、1000 C++ 作业 2.828s 等均为 `fsync=False`、单机 16 核 Windows 的结果；不代表 `fsync=True` 掉电安全档，也不代表 24h 长稳（见第 11 节）。

## 四、建议（部署/使用时）

1. **workdir 必须私有**：权限仅当前用户可写（Windows ACL / `chmod 700`），不要在多用户共享目录或攻击者可预先写文件的目录里跑任务；这是审批/状态/硬链接风险的根因，优先级最高。
2. 不要将用户输入直接作为 `step name` / `job` 规格；若必须，先走业务侧白名单（本库的 job 白名单只对 `Step(job=...)` 生效）。
3. `hybrid/bin/` 的二进制来自可信构建（校验来源/权限），不要在启动前允许低权限用户替换；不要经不可信通道传 `GoScheduler` stdin。
4. 对不可信 job 规格外来加配额/超时（当前范围仅整数上限 + 默认 10 分钟超时）。
5. 若需要多用户/跨机，把 approval/状态放到受保护存储或加签名（HMAC + 进程外密钥），并给 worker 加 OS 沙箱；这超出当前“单机单用户、一个目录就是数据库”的设计范围。
6. 不要把 `.lock` 当作跨用户安全边界（POSIX 可删重建；它只防同库 Runner 的误并发）；高风险环境用独立系统账号 + 目录 ACL，并考虑把 state/journal/cache 放到受保护存储。

## 五、复现

```bash
# 安全回归（11 条；Windows 上 POSIX 锁边界 1 条 skip；缺 g++/go 自动 skip）
python -m pytest tests -q                 # Linux: 85 passed；Windows: 84 passed + 1 skipped

# v0.5.5 补充：Go 单测/fuzz、race 浸泡、C++ 参数 fuzz
(cd hybrid/go_scheduler && go test -race -count=1 ./...)
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzLimitedBuffer -fuzztime=5s)
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzGoHash -fuzztime=5s)
python benchmarks/hybrid_cpp_fuzz.py --bin hybrid/bin/cpu_worker --iterations 200 --seed 20261231
python benchmarks/hybrid_race_check.py --go-bin /tmp/go_scheduler_race --cpp-bin hybrid/bin/cpu_worker --rounds 3 --jobs-per-round 160 --seed 20261231

# v0.5.6 持续浸泡（20 分钟主浸泡 / 3 分钟 chaos 专项；本地或夜间跑）
python benchmarks/hybrid_soak.py --minutes 20 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 2500 --fsync-every 20 --out docs/hybrid_soak_results.json
python benchmarks/hybrid_soak.py --minutes 3 --workers 8 --seed 99 --gate-every 5 --chaos-every 40 --fsync-every 10 --out docs/hybrid_soak_chaos_results.json
python -m pytest tests/test_hybrid_security.py -q

# 探针：输出洪泛内存 + 信任边界 PoC（结果写入 json）
python benchmarks/hybrid_security_probe.py --out docs/hybrid_security_results.json

# 静态检查
go vet -C hybrid/go_scheduler ./...
g++ -O2 -std=c++17 -Wall -Wextra -Wpedantic -fsyntax-only hybrid/cpp/cpu_worker.cpp
```

## 六、文件清单

```
tests/test_hybrid_security.py          11 条安全回归（注入/协议/输出上限/异常结果/坏编码/代理项/POSIX 锁边界）
tests/test_local_extreme.py            6 条本地增强用例（超时/退避/version）
benchmarks/hybrid_security_probe.py    输出洪泛内存测量 + 信任边界 PoC
benchmarks/hybrid_race_check.py        Go race detector 并发检查（140 作业）
benchmarks/hybrid_cpp_fuzz.py          C++ 参数 fuzz（36 边界 + 200 随机；可配合 ASan/UBSan 二进制）
benchmarks/local_extreme.py            本地极限基准（10 万步/深链/宽 DAG/大结果/混血高吞吐）
docs/local_extreme_results.json        本地极限基准结果
hybrid/go_scheduler/main_test.go       Go 单测（5 个）+ Fuzz（2 个）
benchmarks/hybrid_soak.py              持续浸泡（混合 DAG/重试/审批/缓存/chaos/资源采样）
docs/hybrid_soak_results.json          20 分钟主浸泡结果
docs/hybrid_soak_chaos_results.json    3 分钟高频 chaos 专项结果
docs/hybrid_security_results.json      最近一次探针结果
docs/security.md                       本报告
src/taskflow/hybrid.py                 job_to_wire 分发时重新 normalize_job（v0.5.2）；cpp_bin 相对路径 resolve（v0.5.4）
src/taskflow/state.py                  非法 UTF-8 行逐行跳过（journal/events/trim，v0.5.3）
src/taskflow/cache.py                  非法 UTF-8 行逐行跳过（v0.5.3）
src/taskflow/runner.py                 步骤名/needs/task_id/context UTF-8 校验（v0.5.3）
hybrid/go_scheduler/main.go            limitedBuffer：stdout 1MiB / stderr 64KiB（v0.5.2）
.github/workflows/ci.yml               permissions: contents: read / persist-credentials: false / SHA 固定 / Go 1.23 / race / ASan+UBSan / GLIBCXX 加固（v0.5.4）
tests/conftest.py                      TASKFLOW_CXXFLAGS 支持（v0.5.4）
```
