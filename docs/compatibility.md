# 版本与兼容性策略

这份文档说明 taskflow 承诺保持什么、哪些可以随版本变化，以及升级时该看哪里。

## 版本号

- 项目目前处于 **0.x（pre-1.0）** 阶段：`pyproject.toml` 的 `version` 是当前源码版本（当前为 `0.16.1`；P0–P3 与 Windows 原生 CUDA 补验见 `CHANGELOG.md`）。
- 1.0 之前：**minor 版本可能包含带说明的不兼容变更**；patch 版本只做向后兼容的修复/文档。
- 每个发布版本必须在 `CHANGELOG.md` 中记录；破坏性变更会显式标注 **Breaking**（或“不兼容变更”）并给出迁移方式。
- 1.0 之后遵循语义化版本：公共 API 的破坏性变更只在 major 版本发生。

## 哪些算公共 API

相对稳定的对外接口：

- 顶层 `import taskflow` 导出的名字：`Step`、`StepResult`、`Runner`、`WAITING`、`Cache`、`Trace`、`RunStore`、`TaskState`、`GoScheduler`、`PyScheduler`、`open_scheduler`、`JobKind`、`register_job_kind`、`unregister_job_kind`、`get_job_kind`、`list_job_kinds`、`render_prometheus`
- `Runner` 的构造参数、公开方法与属性：`run`、`approve`、`reject`、`result_of`、`cost_summary`、`metrics`、`metrics_prometheus`、`state`、`store`、`trace`、`cache`
- `Step` 的构造参数与语义：`name`、`fn`、`retries`、`fallback`、`cache`、`needs`、`job`、`timeout`、`retry_*`、`version`、`token_budget`、`cost_budget_si`、`when`、`fanout`、`fanout_workers`、`subflow`
- CLI 子命令、参数与文档化退出码（0/1/2/3，见 `cli.py` 顶部说明）
- on-disk 格式见 [state-and-recovery.md](state-and-recovery.md)；worker 协议见 [worker-protocol.md](worker-protocol.md)

**不承诺稳定**的部分：

- 以 `_` 开头的私有/内部函数、属性与内部线程名
- 运行期临时文件、缓存内部行格式（缓存是可丢弃的优化数据）
- 性能数字、内存占用（见 [performance.md](performance.md)，是特定机器实测值而非承诺）
- 错误信息/日志的精确措辞（但 `docs/state-and-recovery.md`、`api-reference.md`、`worker-protocol.md` 中明确写出的错误前缀/错误码会被尽量保持）
- 未在文档中列出的 JSON 字段（事件/trace 会**只增不删**地追加新字段；消费方应忽略未知字段）

## 新增行为 vs 破坏性变更

向后兼容（可随 minor/patch 发布）：

- 新增 `Step` 参数、`Runner` 参数、CLI 子命令/选项、事件名、trace 字段、指标名
- 新增 `Step.when` / `Step.fanout` / `Step.subflow` 这类可选能力
- 状态/事件/条目新增可选字段；旧状态仍可加载
- worker 协议新增可选报文；旧 worker（`ready` 不带 `protocol`）按 v1 继续工作

需要标注 Breaking（并在可行时提供迁移）：

- 删除/重命名公共 API、改造 `Runner`/`Step` 已有参数语义、改变幂等 key 算法导致正常升级后已完成任务重跑
- 删除或重命名字段、改变 `state.json`/`steps.jsonl` 必需字段、改变升级前任务的可恢复性
- 改变 CLI 退出码/子命令语义、改变 worker 协议已有报文的含义

## 升级建议

1. 升级前阅读 `CHANGELOG.md` 的目标版本段落与 Breaking 标记。
2. 重要任务保留 workdir 备份（至少 `state.json`、`state.json.bak`、`steps.jsonl`）。
3. 旧任务升级：`key_scheme=1` 的任务不会自动强制迁移；需要离线迁移时用 `scripts/migrate_state_v1_to_v2.py`（支持 `--spec` / `--context-json` / `--dry-run` 与备份），见 [state-and-recovery.md](state-and-recovery.md)。
4. 缓存文件可删除/重建；不要依赖其内容跨大版本保持完全一致的内部行格式。
5. 运行 `docs/quickstart.md` 或 `pytest -q` 验证你的环境；三平台 CI 结果记录在 `docs/verification.md`。

## 当前状态说明

- 当前源码版本：`0.16.1`；P0–P3 的变更见 `CHANGELOG.md` v0.16.0 段，Windows 原生 CUDA 补验见 v0.16.1 段。
- 当前状态格式：新任务默认 `key_scheme=2`；`key_scheme=1` 旧任务保留读取与迁移脚本。
- 当前 Python 最低版本：`3.9`（见 `pyproject.toml`）；Go 调度器可选，构建需要 Go `>= 1.21`。
- 发布前检查与版本号/tag 操作见 [development.md](development.md) §6。
