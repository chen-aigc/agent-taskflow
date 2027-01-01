# taskflow 文档索引

适用版本：`0.15.x`。代码是最终事实来源；文档若与源码不一致，以 `src/taskflow/` 与 `tests/` 为准。

## 快速上手

| 文档 | 面向 | 内容 |
|---|---|---|
| [quickstart.md](quickstart.md) | 首次使用 | 5 分钟上手：安装 → 最小任务 → 人工审批/修改结果 → 指标与 CLI |
| [recipes.md](recipes.md) | 首次使用 | 场景模板：LLM 多步、批量文件 fan-out、子流程 + 通知 + 指标、Go job |
| [README.en.md](../README.en.md) | English readers | Concise English overview and quick start |

## 技术参考（规范性文档）

| 文档 | 面向 | 内容 |
|---|---|---|
| [../README.md](../README.md) | 首次使用 | 安装、最小示例、能力与边界速览 |
| [architecture.md](architecture.md) | 集成/评审 | 组件职责、执行模式、幂等 key、状态机、并发与失败语义、不变式 |
| [state-and-recovery.md](state-and-recovery.md) | 排障/存储 | 目录布局、各 JSON/JSONL 文件 schema、恢复流程、压缩与兼容 |
| [worker-protocol.md](worker-protocol.md) | 扩展开发 | 内置 job 规格、oneshot/daemon 契约、报文格式、生命周期、超时与输出上限 |
| [api-reference.md](api-reference.md) | 调用方 | 公开 API 签名、参数约束、返回值与异常 |
| [development.md](development.md) | 贡献者 | 本地构建、测试、CI、代码约定、发布与清理 |
| [compatibility.md](compatibility.md) | 集成/升级 | 版本策略、公共 API 范围、兼容与 Breaking 规则 |
| [CONTRIBUTING.md](../CONTRIBUTING.md) | 贡献者 | 如何报告问题、开发检查、提交 PR 与文档贡献 |
| [SECURITY.md](../SECURITY.md) | 部署/安全 | 漏洞报告渠道与信任边界摘要 |

## 专题文档

| 文档 | 内容 |
|---|---|
| [design.md](design.md) | 设计背景、边界与取舍；与现成框架的差异 |
| [hybrid.md](hybrid.md) | Go 调度器、native worker 热池、Python 保底的实现与调度语义 |
| [performance.md](performance.md) | 基准方法、历史优化与性能上限 |
| [security.md](security.md) | 威胁模型、信任边界、安全测试与安全部署建议 |
| [gpu_verification.md](gpu_verification.md) | CuPy / PyTorch CUDA / CUDA C++ 真机验证环境、命令与结果 |
| [verification.md](verification.md) | 当前版本全量验证记录：测试、CI、基准、压力、故障注入、长稳 |
| [architecture.html](architecture.html) / [architecture.png](architecture.png) | 系统架构图 |
| [hybrid_architecture.html](hybrid_architecture.html) / [hybrid_architecture.png](hybrid_architecture.png) | 混血执行架构图 |
| [../CHANGELOG.md](../CHANGELOG.md) | 版本变更记录 |

## 按任务阅读

- **第一次使用**：README → [quickstart.md](quickstart.md) → [recipes.md](recipes.md)
- **接入 taskflow**：README → `api-reference.md` → `architecture.md`
- **升级版本**：`CHANGELOG.md` → [compatibility.md](compatibility.md) → `state-and-recovery.md`
- **写 native worker / GPU worker**：`worker-protocol.md` → `examples/`、`hybrid/cpp/`
- **排查恢复/状态损坏**：`state-and-recovery.md` → `security.md`
- **看性能/容量**：`performance.md` → `verification.md`
- **参与开发**：`development.md` → `tests/`、`benchmarks/`

## 文档约定

- `MUST/SHOULD` 语义：中文“必须/应/可以”；明确标注“当前实现”的行为以源码为准。
- 本文档描述的是单机、文件持久化版本；不包含分布式、多租户、Web UI、HTTP API 等能力。
- 基准数字是特定机器上的实测值（见 `verification.md` / `performance.md`），不是性能承诺。
