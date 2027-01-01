## 改了什么

<!-- 简要说明行为变化；关联 issue（如有） -->

## 为什么

<!-- 解决的问题/场景；为什么现有能力不够 -->

## 兼容性

- [ ] 不涉及 Breaking（仅新增可选参数/字段/事件或修复）
- [ ] 涉及 Breaking / 状态格式 / 协议变更，已在 PR 描述说明迁移方式，并同步 `docs/compatibility.md` 与 `CHANGELOG.md`

## 验证

- [ ] `pytest -q` 通过（或说明未跑原因）
- [ ] `python scripts/prepush_check.py` 通过（含 Go vet/test；如环境无 Go 请注明）
- [ ] 涉及 Go 的改动：`go vet -C hybrid/go_scheduler ./...` 与 `go test -C hybrid/go_scheduler -count=1 ./...` 通过

## 文档

- [ ] 已同步受影响的文档（README / api-reference / state-and-recovery / worker-protocol / design / hybrid / security / CHANGELOG 等）
- [ ] 新增行为有回归测试（优先并入现有测试函数）
- [ ] 未引入 `src/taskflow/` 的第三方运行时依赖
