# 安全策略（Security Policy）

## 支持的版本

本项目目前由个人维护、处于 0.x 阶段；安全修复默认进入最新 `main`，不维护旧版本分支（旧特性分支已清理，只保留 `main`）。正式发布 tag 后，请以最新发布版本为准。

## 报告漏洞

**请不要在公开 issue 中发布可利用细节、真实密钥或生产数据。**

- 首选：通过 GitHub 仓库的私密漏洞报告渠道（Security → Report a vulnerability / Security Advisory）联系维护者；若该渠道未开启，可通过仓库主页显示的维护者联系方式私下联系（GitHub 用户 `chen-aigc`）。
- 报告中请尽量包含：影响的版本/提交、复现步骤或 PoC、实际影响、是否已公开、你希望如何署名。
- 我们会尽快确认收到并评估；修复后在 `CHANGELOG.md`/发布说明中致谢（如你愿意）。这是个人维护项目，不承诺固定 SLA。

## 威胁模型与信任边界（先看）

taskflow 的定位是**单机、单用户、受信代码**的本地运行时。很多“看起来像漏洞”的行为是已知的、由部署方式决定的边界，详见 [docs/security.md](docs/security.md)：

- **workdir 与 worker 是受信范围**：`state.json`、审批、journal、缓存无签名；有 workdir 写权限的人可以伪造审批/结果/缓存。请使用私有 workdir（Windows ACL / POSIX `0700`）并限制同机其他用户。
- **worker 代码不是沙箱**：`register_job_kind`、native worker、Go 调度器二进制、`go_bin`、`Step.fn` 都是受信配置/代码；不要把不受信脚本、argv 或 job 规格交进来。
- **审批/CLI 不是鉴权边界**：`Runner.approve/reject` 与 `python -m taskflow approve/reject` 无鉴权，只依赖 workdir 权限；多用户/跨机/强审计场景请改用受保护存储与外部签名/编排系统。
- **权限与资源限制**：不强制 CPU/内存/磁盘/GPU 配额；`task_timeout`/预算/取消是尽力而为（Python 步骤超时为软超时，线程不可强杀）。
- **OS 权限**：POSIX 下删除 `.lock` 可绕过单写者锁（Linux CI 实测）；`state.json.bak` 与 state 同信任边界（无签名，可伪造）。
- **CPU/GPU worker 回收**：超时会尝试杀整棵进程树；故意 detached 的孙进程不保证回收；Windows 依赖 `taskkill /T /F`，POSIX 依赖进程组。

这些边界内的“伪造/绕过”不视为本项目漏洞；**越出文档声明的信任边界**（例如：仅凭不受信输入就能在受信 workdir 外写文件、未授权读取其他任务数据、worker 协议导致任意命令执行、正常输入导致拒绝服务且无边界）才按安全漏洞评估。若不确定，请先私下报告，我们会一起判断。

## 安全建议（部署方）

1. 把 workdir 放在私有目录；不要放在多用户可写/共享目录。
2. 不要把 `state.json`/`steps.jsonl`/缓存当作安全凭证；需要不可抵赖审批时用外部签名/审计。
3. 只运行你自己信任的 worker 二进制与 job 定义；不要用不可信输入自行拼 argv/spec。
4. `notify_url` 是受信配置：Runner 会把事件 JSON（含 task/step/note/by 等字段）POST 到该 URL；跨主机/不可信网络请用 HTTPS 并在接收端鉴权。
5. 暴露在网络/多用户环境前，先阅读 [docs/security.md](docs/security.md) 与 `benchmarks/hybrid_security_probe.py` 中的已知边界演示。

## 依赖与供应链

- 核心运行时仅依赖 Python 标准库；`pytest` 仅用于开发测试（`[dev]` 可选依赖）。
- Go 调度器使用 Go 标准库，无第三方 Go 模块；C++/CUDA 参考 worker 示例不进入普通 CI，按需自行构建。
- 请从本仓库源码/构建脚本构建二进制，并核对提交与发布 tag；不要运行来源不明的 worker 可执行文件。
