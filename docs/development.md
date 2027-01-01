# 开发、测试与发布

适用版本：`0.15.x`。面向修改源码/测试/示例的贡献者；使用方请看 [api-reference.md](api-reference.md) 与 [worker-protocol.md](worker-protocol.md)。

## 1. 环境

- Python ≥ 3.9（当前验证 3.12）
- Go 1.21+（只在构建/测试 Go 调度器时需要；不装也可用 Python 保底）
- g++（可选：构建 `hybrid/cpp/cpu_worker.cpp` / 测试 C++ worker；无 g++ 时相关测试自动 skip）
- 测试依赖：`pytest>=7`
- GPU/nvcc 不是项目依赖；相关用例/示例按依赖自动 skip，验证记录见 [verification.md](verification.md) / [gpu_verification.md](gpu_verification.md)

```bash
pip install -e ".[dev]"
```

## 2. 构建与测试

```bash
# Go 调度器 + C++ 参考 worker（产物 hybrid/bin/，不入库）
sh hybrid/build.sh                         # Windows: powershell -ExecutionPolicy Bypass -File hybrid\build.ps1

# Python 测试
python -m pytest tests -q

# Go
go vet -C hybrid/go_scheduler ./...
go test -C hybrid/go_scheduler -count=1 ./...
go test -C hybrid/go_scheduler -race -count=1 ./...
```

- 测试临时目录：pytest 使用 `tmp_path`；`pyproject.toml` 设置了 `tmp_path_retention_policy = "none"`，会话结束后清理各测试的临时子目录；pytest 可能留下空的 `pytest-of-*` 根目录，可直接删除。
- 测试矩阵与步骤见 `.github/workflows/ci.yml`：
  - Linux：Go vet / `-race` 单测 / fuzz / race soak / C++ ASan+UBSan + 加固 fuzz / pytest / CLI smoke
  - Windows、macOS：Go vet、Go 单测、pytest、CLI smoke
  - 无 GPU 环境：`tests/test_gpu_worker.py` 按依赖逐条 skip；无网络/无 CUDA 版 torch 时同样 skip
- 常用定向测试：`pytest tests/test_runtime.py -q`（核心）、`test_control_cli.py`（超时/预算/回调/CLI）、`test_fault_injection.py`（损坏/写失败/崩溃/Go 被杀）、`test_gpu_worker.py`（CuPy/PyTorch CUDA，需 GPU venv）。

### 推送前检查

每次 `git push` 前在仓库根目录运行：

```bash
python scripts/prepush_check.py
```

脚本执行：git whitespace 检查（工作区/index/最近提交）、全部文档的本地链接与代码块配对检查、`pytest tests -q`、`go vet` + `go test`（本机有 Go 时；没有则跳过提示）。仅文档修改可快速跑 `--skip-tests`，但仍须检查链接/代码块，并在 push 后确认三平台 CI；检查未通过不推送。摘要会单列 `SKIPPED`（未运行的检查），不要把 SKIPPED 当成通过；文档链接扫描会跳过围栏/行内代码，并支持 `<路径>` 与带标题的链接。

## 3. 临时产物与工作区清理

- **benchmarks**：`bench.py`、`hybrid_bench.py`、`hybrid_stress.py`、`hybrid_race_check.py`、`hybrid_soak.py`、`local_extreme.py` 在 `finally`/末尾用 `shutil.rmtree` 删除自己 `tempfile.mkdtemp` 创建的目录（前缀 `tf_*`）。
- **pytest**：由 `tmp_path_retention_policy="none"` 自动清理；测试不要向仓库目录写持久文件（用 `tmp_path`）。
- **examples**：演示脚本会写入 `runs/<name>/`（为了能看到 `state.json`/`steps.jsonl`/`events.jsonl`）；这是演示输出，不是测试临时目录。CI 不提交 `runs/`；本地不需要时删除 `runs/` 即可。
- **手动验证/发布测试**：自行创建的 venv、wheel、下载包、日志、Docker 镜像/容器必须在使用后清理；`D:\tmp` 中只保留必要的证据/报告，不要把大 venv/wheel 留在临时目录。
- **不要提交**：`runs/`、`__pycache__/`、`.pytest_cache/`、`build/`、`*.egg-info/`、`hybrid/bin/`、缓存/轨迹/日志文件；`.gitignore` 已覆盖这些路径。

## 4. 代码约定

### 4.1 依赖边界

- 核心 `src/taskflow/` **只用 Python 标准库**；不要把第三方依赖引入核心。
- Go/C++/CUDA、CuPy、PyTorch 属于可选执行层，放在 `hybrid/`、`examples/` 或调用方；核心只依赖 `JobKind` / scheduler 协议。
- CLI 同样只用标准库。

### 4.2 持久化与幂等

- 不得在无版本迁移的情况下改变 `key_scheme=2` 的 key 公式；需要让旧步骤失效时使用 `Step.version` 或在文档中明确迁移方案。
- `state.json`/`steps.jsonl` 的新字段必须向后兼容：读取时忽略未知字段，旧文件缺失新字段要有默认值。
- 状态与 journal 写入必须遵守单写者；worker 线程只执行函数，不写 state/journal。
- 写盘错误 fail-fast；不要吞掉持久化异常。
- 恢复相关改动必须补 `tests/test_fault_injection.py` 或 `test_runtime.py` 的覆盖（损坏 state、半行 journal、写失败、崩溃/重启）。

### 4.3 并发与超时

- Runner 主流程单线程处理状态；并行/混血中的 worker 只通过事件队列回传结果。
- Python 步骤 timeout 默认是软超时（线程不能强杀）；不要把它描述为硬超时。`Step(process=True)` 提供子进程级硬超时/取消（杀进程树，`fn` 须可 pickle）；job 步骤/native worker 也提供硬超时/进程树回收。
- 任务级取消/超时、重试/退避、预算检查要区分“顺序”和“并行/混血”路径；两条路径的 key 必须保持一致。

### 4.4 worker 协议

- worker 的 stdout 只能输出协议 JSON（oneshot 一行结果；daemon `ready`/`result` 行）；诊断写 stderr。
- `normalize` 必须校验白名单字段；不要让不可信输入未经校验进入 argv/常驻请求。
- worker 结果必须确定性；改动 worker 二进制/协议时通过 `version` 或自动指纹让 `native_identity` 改变，并补幂等/复用测试。
- 变更 worker 协议必须同步 [worker-protocol.md](worker-protocol.md)、参考 worker 与 `tests/`。

### 4.5 文档

- 行为变更同时更新：对应 `docs/*.md`、README/API 参考、CHANGELOG、验证记录（如适用）。
- 技术文档描述**当前实现**；不要写未经验证的能力。基准数字注明环境与日期，或引用 `verification.md`/`performance.md`。

### 4.6 注释与 docstring

- 模块、类、公共函数/方法必须有 docstring：写清输入约束、返回值、错误/副作用与并发假设；内部辅助函数只在语义不直观时补一句话。
- 关键不变量用中文注释固定在实现附近：幂等 key 组成、单写者/锁边界、journal/状态恢复路径、超时是软/硬、批准只对当前步生效、预算粘性、进程树回收是尽力而为。
- 不写“逐行翻译代码”的噪声注释；改逻辑时同步改注释，注释与实现不一致按 bug 处理。

## 5. 新增功能的最小检查清单

1. 代码实现 + 类型/边界校验；保持核心零第三方依赖。
2. 新增测试：正常路径、失败/边界、幂等复跑、恢复/并发（如适用）。
3. 更新文档：架构/协议/API 中至少一处；README 仅保留入口信息。
4. 本地运行受影响测试 + `python -m pytest tests -q`。
5. 如改 Go/C++：跑对应 vet/单测/fuzz（有工具链时）；不改变 Python 核心语义。
6. 清理测试临时文件；不要把 `runs/`、venv、wheel 提交到仓库。

## 6. 发布流程

兼容性分级、公共 API 范围与 Breaking 标注规则见 [compatibility.md](compatibility.md)；安全漏洞按 [SECURITY.md](../SECURITY.md) 私下报告。

1. 更新 `pyproject.toml` 版本、`CHANGELOG.md`（主题/新增/边界/验证）。
2. 更新文档中版本号与验证数据（不要保留过期“当前版本”）。
3. 本地全量测试 + 可选 GPU/Go/C++ 验证；记录环境与结果到 `docs/verification.md`（如适用）。
4. 构建 wheel 并在全新 venv 做安装/CLI/最小任务检查：
   ```bash
   pip wheel . -w dist --no-deps --no-build-isolation
   python -m venv <fresh-venv>
   <fresh-venv>/Scripts/python -m pip install --no-index --no-deps dist/agent_taskflow-<ver>-py3-none-any.whl
   taskflow --help
   ```
5. 提交、推送、等待三平台 CI 全绿；合并 `main`、打 annotated tag、推送 tag。
6. 清理发布验证产生的临时 venv/wheel/日志/缓存；保留验证证据文档。
7. 若发布 PyPI（尚未做）：先确认包名 `agent-taskflow` 可用与上传凭据；当前只完成本地 wheel + GitHub tag/CI。

## 7. 调试入口

- 查看问题任务：`python -m taskflow inspect <workdir>`；事件 `events`；必要时 `events --follow`。
- 查恢复情况：直接读 `state.json`、`steps.jsonl`；参考 [state-and-recovery.md](state-and-recovery.md)。
- 查 worker：`register_job_kind` 后先单独用 `--daemon` 手工握手，检查 stdout 是否只有协议行、stderr 是否报错；参考 `examples/gpu_worker_*`。
- Go 调度器问题：`GoScheduler` 启动失败时 `open_scheduler` 会保留 `fallback_reason`；直接看 stderr 尾部或手工运行 `hybrid/bin/go_scheduler -workers N`。
- 测试中定位：`pytest -x -q tests/test_xxx.py -k name`；开 trace：`Runner(..., trace_path=".../trace.jsonl")`。
