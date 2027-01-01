# 参与贡献（Contributing）

感谢你愿意改进 taskflow。这个项目是纯开源、单机本地运行时，目标是小而可靠；贡献不需要大而全的功能，欢迎 bug 修复、文档、示例、测试和兼容性改进。

## 先读这些

- [README.md](README.md) / [README.en.md](README.en.md)：项目定位与边界
- [docs/development.md](docs/development.md)：环境、构建、测试、代码约定、发布检查
- [docs/compatibility.md](docs/compatibility.md)：哪些是公共 API、哪些变更需要标注 Breaking
- [SECURITY.md](SECURITY.md)：安全问题请走私密渠道，不要公开贴利用细节

## 报告问题

- 使用仓库的 issue 模板（`.github/ISSUE_TEMPLATE/`）。Bug 请尽量附：最小的 `Step`/`Runner` 代码、Python 与操作系统版本、完整错误信息、`events.jsonl`/`trace` 相关片段（先脱敏）、期望与实际行为。
- 涉及安全边界的问题请先看 [SECURITY.md](SECURITY.md)。
- 功能建议请说明使用场景与现有能力为什么不够；**本项目明确不做** 平台化、多租户、集群、Web 平台/可视化编排，提出前请先看 README 的“边界/What this is not”。

## 开发环境

```bash
pip install -e .[dev]
pytest -q
```

可选构建 Go 调度器与 C++ 参考 worker（产物在 `hybrid/bin/`，不入库）：

```bash
sh hybrid/build.sh                                           # Linux / macOS / MSYS
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # Windows
```

提交前跑完整检查：

```bash
python scripts/prepush_check.py
```

该脚本会检查文档链接/代码围栏、Python 测试、Go vet 与 Go 测试等；CI 还会跑三平台矩阵（见 `.github/workflows/ci.yml`）。本地至少确保 `pytest -q` 与相关定向用例通过。

## 代码约定（摘要）

- 核心保持**纯标准库**依赖；不要给 `src/taskflow/` 引入第三方运行时依赖。
- 保持单机/文件持久化边界；新增状态字段、事件或协议能力必须向后兼容（见 [docs/compatibility.md](docs/compatibility.md)）。
- Python 步骤的函数签名与 payload 约定（`context`/`prior`/`approved`/`note` 等）不要静默改变；新能力优先可选参数/可选字段。
- 并发相关代码：`Runner` 主线程是 journal/state 的唯一写者；任务结果处理保持在主线程，不自行在 worker 线程写状态。
- worker 协议改动必须 Go（`hybrid/go_scheduler/`）与 Python（`py_scheduler.py`）双引擎一致，并保持旧 worker 兼容。
- 公共模块/函数/类保留 docstring；注释解释“为什么/约束”，不要只复述代码。
- 仓库文档以简体中文为主；新增/修改行为要同步相关文档（README、api-reference、state-and-recovery、worker-protocol、design、hybrid、security、CHANGELOG 等，按影响范围选择）。

## 测试要求

- 新行为/修复必须有回归测试；优先并入相关现有测试文件与用例，保持测试可读与可重复。
- 涉及状态/恢复/并发/取消/协议的改动，尽量覆盖边界（崩溃、超时、半行/坏行、失败恢复等）。
- 涉及 `Step`/`Runner`/CLI 的变更，同步更新 [docs/api-reference.md](docs/api-reference.md) 或对应专题文档与 `CHANGELOG.md`。
- 涉及 Go 的改动，同时跑 `go vet -C hybrid/go_scheduler ./...` 与 `go test -C hybrid/go_scheduler -count=1 ./...`。

## 提交 PR

- 先开 issue 讨论较大的改动（尤其是公共 API、状态格式、协议、并发语义），避免大改后方向不一致。
- 一个 PR 聚焦一件事；标题/描述说清楚行为变化、兼容性影响与验证方式。
- PR 模板会提示填写：改了什么、为什么、测试/文档同步、是否涉及 Breaking/迁移。
- 不要求签署 CLA；提交即表示你同意以 MIT 许可证贡献该改动（见 [LICENSE](LICENSE)）。

## 文档与示例贡献

欢迎修正文档错误、补充最小可运行示例、增加场景模板（[docs/recipes.md](docs/recipes.md)）、翻译或改进上手体验。文档修改后请运行 `python scripts/prepush_check.py` 确认链接与代码围栏有效。

## 行为准则

保持技术讨论对事不对人；尊重不同背景的贡献者；不发布他人隐私、密钥或未脱敏的生产数据。维护者会尽量及时回复，但这是一个由个人维护的纯开源项目，响应时间不做 SLA 承诺。
