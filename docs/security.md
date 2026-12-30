# 安全测试报告（taskflow 单机 Go 并发版，v0.8.0）

> 日期：2026-12-31 · 范围：`feat/hybrid-go-cpp` 分支（Python 编排 + Go 固定内置 primes/hash/sleep；**无 C++ 子进程、无 exec、无插件/外部 worker**）。测试仅在本机对本人仓库进行，未对任何外部系统做探测。

## 一、结论摘要

| 项 | 结果 |
|---|---|
| 自动化测试 | Python 全量 **91 条**（Linux CI 91 passed；Windows 90 passed + 1 skipped：POSIX 锁边界）；安全回归 `tests/test_hybrid_security.py` **9 条**；本地增强 `tests/test_local_extreme.py` 6 条；Python 保底 `tests/test_py_fallback.py` **8 条** |
| Go 侧 | 5 个单测 + 2 个 fuzz（FuzzHash/FuzzPrimes）；`go vet`、`go test -race`、race 随机浸泡（3 轮×160 作业，0 DATA RACE）、Fuzz 各 5s 均通过 |
| 输入面 | job 白名单（多余 `bin/args/cmd/shell` 丢弃）、类型/范围校验、分发再校验、步骤名协议注入、畸形 Go 协议、非 JSON 结果/协议错误/EOF 全部 fail-closed |
| Python 保底 | 无 Go 时 job 步骤自动/显式 `PyScheduler`：只执行固定内置 `primes/hash/sleep` 的纯 Python 实现（无 exec/子进程/插件）；校验/范围/错误文案/事件形状与 Go 对齐（8 条测试含与 Go 逐项对拍）；`open_scheduler` 仅在 Go 缺失/启动失败时回退并记录 `fallback_reason` |
| 已消除的攻击面 | v0.7.0 移除了 C++ worker/`cpp_bin`/`exec`/job 插件层：原有的“任意绝对路径二进制执行”“外部 worker 输出洪泛”“C++ 子进程孤儿”等问题**不再存在**（不是修了，而是整条路径删除） |
| 静态检查 | 无 `shell=True`/`os.system`/`eval`/`exec`/`pickle`；Go 无 `os/exec` 导入（不执行任何外部程序）；`go vet` 通过；无密钥/凭据命中；CI：`permissions: contents: read`、actions 固定 commit SHA、pytest 失败写 annotations |
| 接受的信任边界 | workdir 状态/审批/journal/缓存无签名（可伪造 approval/结果/缓存、硬链接写穿 journal）；POSIX 删除 `.lock` 可绕过单写者锁（Linux CI 实测）；`GoScheduler.submit()`/Go stdin 是低层提交原语（固定 kind，可绕过 Python 范围校验）；Python 步骤 timeout 是软超时（线程不可强杀） |

## 二、威胁模型

**受信（不在防护范围）**
- 业务代码、`Step` 定义与 job 规格本身（`kind/n/size/rounds/ms` 是代码/调用方给的）；`go_bin` 二进制；Python/Go 进程环境；`workdir` 及其中已有文件（状态/审批/journal/缓存）。
- `GoScheduler.submit()` 低层 API 与直接写入 Go stdin 的调用方。

**不可信 / 需验证的输入面**
- Go 发回 Python 的协议消息（坏行、非 JSON、未知 id、协议错误、提前退出）。
- 若业务把用户输入拼进 `job` 规格或步骤名：类型/范围/额外字段/换行/引号/NUL 等。
- 损坏/篡改的本地文件（非法 UTF-8、坏 JSON、孤立代理项、硬链接/符号链接、伪造 state/journal/cache）。

**明确不在范围**：多用户/多租户/网络接口/跨机/高可用（本地单机库，不监听端口）；同一 OS 用户可改仓库/二进制/工作目录（完全控制）；供应链（Go 工具链、系统库）；平台级 RBAC/审计/密钥管理（本地版不做）。

## 三、攻击面与测试结果

### 1. job 规格注入 / 白名单

| 测试 | 结果 |
|---|---|
| job 附 `bin`(cmd.exe)、`args`(echo > canary)、`cmd`、`shell`、`env`、`cwd` | `normalize_job` 只保留白名单字段；canary 未创建；primes/hash 正常 |
| 旧 `kind=cpp`/`kind=go`（已移除的插件式 kind）、`kind=shell` | 初始化 `ValueError` |
| `n/size/rounds/ms` 为字符串、浮点、bool、负数、越界 | 初始化 `ValueError`；分发时再次规范化（防运行期改写 `Step.job`）→ 步骤 `failed`，不提交 Go |
| 运行期改写 `Step.job` 增加 `bin/args` | 多余字段丢弃，仍只执行对应内置 primes |
| `GoScheduler(submit)` 低层：缺 id、未知 kind、字符串 n、负数/越界参数、非法 JSON | 返回 `ok=false` 与可读错误；stdout 全是合法 JSON；不崩溃 |
| 缺 `go_bin` 路径 | `FileNotFoundError`（启动前拒绝） |

> 与 v0.5.x 的差异：不再存在 `cpp_bin`/外部可执行文件/argv 传递，所以“绝对路径二进制执行”这一原语消失；`PyScheduler` 同样只接受固定 kind + 整数范围（低层 `submit` 坏 spec 回 `ok=false`）；`open_scheduler` 回退到 Python 只影响执行引擎与 `source` 前缀，不改变 key/恢复语义。`GoScheduler.submit` 仍可绕过 Python 范围校验直接传 kind/spec，但它只能触发固定内置计算（DoS 面：Go 的 `primes/hash` 有整数上限，`timeout_ms` 可设小；不要暴露给不可信调用方）。

### 2. 步骤名注入 JSON Lines 协议

步骤名含 `"`、`\n`、伪 `shutdown`/`submit`、`\r\n`、NUL。`json.dumps` 正确转义，Go 按 id 原样回传：任务 `done`、步骤名集合一致、无额外 ghost 步骤、Go 存活且 `ping` 正常、journal 重放一致（`test_security_step_name_cannot_inject_protocol`）。

超大步骤名（8.5MB，超过 Go scanner 8MB 上限）：Runner 0.08s 内 fail-closed（`failed`，`Go 调度器意外退出`），不挂起；Go 进程退出（该 scheduler 不能再用）。步骤名应由代码定义。

### 3. Go 原始协议畸形输入

原始 `go_scheduler` 子进程发送：坏 JSON、非法 UTF-8、未知 op、缺 id、未知 kind、`n` 为字符串、primes `n=-5`、`n=200000001`、hash `size=-1`、`rounds=0`、sleep `ms=-1`、合法 `primes 1000`、非法 UTF-8 的 ping、正常 ping、shutdown。结果：stdout 全部是合法 JSON；所有非法请求 `ok=false` 且有 `error`；合法请求 `ok=true`、`count=168`；3 次 pong；stderr 记录“坏请求”；进程 rc=0；不崩溃（`test_security_malformed_go_protocol_fails_closed`）。

### 4. 异常/伪造 Go 结果 fail-closed

假调度器注入：非 JSON 输出 → 步骤 `failed`（`不是合法 JSON`）；未知 id 的结果被忽略、真实结果正常入库；`protocol_error` → 任务 `failed`；`eof` → `failed`（`Go 调度器意外退出`）。不会把任意字符串当成功 data 写盘（`test_security_malformed_go_results_fail_closed`）。

### 5. 坏编码与非法 Unicode

| 输入 | 行为 |
|---|---|
| `steps.jsonl` 混入非法 UTF-8 行 | 只跳过坏行；其余步骤仍是已完成，重跑零调用；DONE compact 清掉坏行 |
| `events.jsonl` 混入非法 UTF-8 | `events()`/`trim_events()` 跳过坏行；好事件可读、trim 正常 |
| `cache` 混入非法 UTF-8 | 跳过坏行，旧好 key 仍命中；Runner 带 `cache_dir` 不崩 |
| 步骤名/needs/task_id/context 含未配对代理项（`\ud800`） | Runner 初始化即 `ValueError`（不在 `run()` 中途崩溃）；正常中文/emoji 可用 |
| 步骤 data 含代理项 | 记 `failed`（不崩溃、不留在 running） |

对应测试：`test_security_invalid_utf8_journal_line_is_skipped_without_state_loss`、`test_security_invalid_utf8_events_and_cache_are_skipped`、`test_security_lone_surrogates_rejected_at_init`。

### 6. 信任边界 PoC（不修，明确记录）

**(a) 伪造人工审批**：`state.json` 无签名。任务停在 `waiting`（gate）后，改成 `status=running, approved_step=gate, waiting_input.approved=true, note=forged`，新 Runner 直接执行并 `done`（`gate` 数据为 `{"approved": true, "note": "forged"}`）。有 workdir 写权限者可绕过 `approve()`。

**(b) 硬链接/符号链接写穿 journal**：预置 `steps.jsonl` 为指向受害者文件的硬链接 → Runner 追加 journal 时写入受害者文件（PoC：`ORIGINAL\n` 后追加，225 字节）；`state.json` 原子替换不写穿。v0.8.0 未实现链接检查（并发下有 TOCTOU；防护靠 workdir 权限）。

**(c) 伪造 journal / 缓存**：保留 key 改 journal 的 data → 重跑跳过、下游读到 `FORGED`（calls=0）；改 cache 的 value → 新 workdir 同 key 命中、`source=cache`、业务函数未执行（calls=0）。

**(d) 锁文件删除**：Windows 上持锁中无法删除 `.lock`（`WinError 32`），第二 Runner 仍被拒；POSIX 上 `flock` 跟随 inode，删除重建可绕过——`test_security_posix_lock_unlink_is_known_trust_boundary` 在 Linux CI 上实测通过（第二 Runner 并发完成）。锁只防误并发，不是安全边界。

**(e) Python 步骤 `timeout` 是软超时**：daemon 线程 `join(timeout)`，超时后抛 `TimeoutError` 走重试/降级，但线程无法强杀，可能继续修改外部状态；需要硬超时/可杀请用 Go job（`primes/hash/sleep` 检查 context，无子进程/孤儿）。

**(f) `Step.version` 是主动失效**：不升 version 时改实现仍命中旧结果/缓存；key 用截断 SHA-1，只用于幂等/缓存，不是 MAC。

## 四、建议（部署/使用时）

1. **workdir 必须私有**（当前用户可写，Windows ACL / `chmod 700`）；不要在多用户共享或攻击者可写目录跑任务——这是审批/状态/缓存/硬链接风险的根因。
2. 不要把用户输入直接作为步骤名/job 规格；Go 的固定内置操作有整数范围上限，但 `GoScheduler.submit()`/Go stdin 仍是受信低层接口，不要暴露。
3. 需要多用户/跨机/审批鉴权/审计/高可用时，用受保护存储 + 外部签名/沙箱/编排平台；当前范围是“单机单用户、一个目录就是数据库”。
4. 本地定时/长跑 soak 建议独立于 push CI（当前 8 分钟主 + 2 分钟 chaos 为本地实测；24h 长稳需按目标 OS/真实负载另跑）。
5. CI 已固定 actions 到 commit SHA；Go 工具链/本机二进制来自可信来源。

## 五、Linux CI / Go race / fuzz（v0.8.0）

`ubuntu-latest` CI 步骤：

| 步骤 | 内容 | 结果 |
|---|---|---|
| Build Go scheduler | `sh hybrid/build.sh`（只构建 Go） | 通过 |
| Go vet | `go vet -C hybrid/go_scheduler ./...` | 通过 |
| Go unit tests (race) | 5 个 Test（哈希向量、素数已知值、参数校验、超时、并发）+ `-race` | 通过 |
| Go fuzz (10s) | `FuzzHash` / `FuzzPrimes` 各 5s | 通过 |
| Go race soak | `go build -race` + `benchmarks/hybrid_race_check.py`：3 轮×160 随机作业（sleep/hash/primes），检查 DATA RACE | 通过（本地 0 race_lines） |
| Test | 全量 pytest：Linux **91 passed**（Windows 90 + 1 skip）；缺 Go 时 `test_py_fallback.py` 仍运行 | 通过 |
| 失败诊断 | pytest 失败行通过 workflow command 写 annotations | 已配置 |

已移除：C++ 编译/ASan/UBSan、C++ 参数 fuzz、GLIBCXX 加固构建（C++ 组件已删除，这些检查不再适用）；`g++` 不再是构建依赖（Go `-race` 在 Linux 上用系统 gcc/cgo，GitHub runner 自带）。Actions 仍固定到 commit SHA（checkout `11d5960a…`、setup-python `a26af69b…`、setup-go `40f1582b…`）。

**本地验证**：`go vet`、`go test -race`、`go test -fuzz`（3s 冒烟）、`pytest`（Windows 90 passed + 1 skipped，含 `test_py_fallback.py` 8 条）、`hybrid_stress`/`hybrid_bench`/`local_extreme`/`hybrid_security_probe`/`hybrid_soak` 均通过（结果 JSON 见 docs/）；Python 保底与 Go 对拍通过（`test_python_and_go_outputs_match`）。

**仍属边界/未做**：Go 计算全部在进程内（单机、CPU 密集；没有 OS 沙箱/降权，但也不执行外部程序）；长稳 8+2 分钟 soak 不是 24h；超过 8MB 的步骤名让 Go scanner 退出；`GOMAXPROCS`/内存/并发配额未做多租户隔离；Python 保底（`PyScheduler`）受 GIL 限制、不是性能路径，其超时是协作 deadline（非抢占式）；没有 macOS 实测。

## 六、复现

```bash
# Go 组件（只需要 Go）
sh hybrid/build.sh
(cd hybrid/go_scheduler && go vet ./... && go test -race -count=1 ./...)
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzHash -fuzztime=5s)
(cd hybrid/go_scheduler && go test -run '^$' -fuzz=FuzzPrimes -fuzztime=5s)

# Python 测试（Linux 91 passed；Windows 90 passed + 1 skipped）
python -m pytest tests -q

# 基准/压力/探针/浸泡
python benchmarks/hybrid_bench.py --repeat 2
python benchmarks/hybrid_stress.py --out docs/hybrid_stress_results.json
python benchmarks/hybrid_security_probe.py --out docs/hybrid_security_results.json
python benchmarks/local_extreme.py --out docs/local_extreme_results.json
python benchmarks/hybrid_soak.py --minutes 8 --workers 8 --seed 20261231 --gate-every 7 --chaos-every 1500 --fsync-every 20 --out docs/hybrid_soak_results.json
python benchmarks/hybrid_soak.py --minutes 2 --workers 8 --seed 99 --gate-every 5 --chaos-every 30 --fsync-every 10 --out docs/hybrid_soak_chaos_results.json
```

## 七、文件清单

```
tests/test_hybrid_security.py      9 条安全回归（注入/协议/坏编码/代理项/POSIX 锁；Windows skip 1）
tests/test_hybrid.py               13 条 Go 并发/缓存/审批/幂等/退避/超时
tests/test_local_extreme.py        6 条本地增强（超时/退避/version）
tests/test_py_fallback.py          8 条 Python 保底（输出/自动回退/并发/校验/超时/对拍）
benchmarks/hybrid_security_probe.py 信任边界 PoC（审批/journal/cache 伪造、硬链接、锁、超大步骤名）
docs/hybrid_security_results.json  最近一次探针结果
src/taskflow/hybrid.py             固定内置 job 校验/协议；GoScheduler / open_scheduler（无 cpp_bin）
src/taskflow/py_scheduler.py        PyScheduler（纯 Python 保底；固定内置 primes/hash/sleep；无 exec）
src/taskflow/runner.py             timeout/retry_*/version；Go 调度（无外部 worker 配置）
hybrid/go_scheduler/main.go        Go 原生 primes/hash/sleep；无 exec/C++
hybrid/go_scheduler/main_test.go   5 个单测 + FuzzHash/FuzzPrimes
.github/workflows/ci.yml           Linux CI（Go vet/单测 race/fuzz/race soak + 91 测试；actions 固定 SHA）
```
