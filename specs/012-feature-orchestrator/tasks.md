---
description: "Executable backlog: feature orchestrator + review console"
---

# Tasks: Feature Orchestrator & Review Console

**Input**: [spec.md](spec.md) · [plan.md](plan.md) · [data-model.md](data-model.md) · [contracts/](contracts/) · [quickstart.md](quickstart.md)
**Path convention**: 根 = `goworker`；前端在 `../goworker-vscode-extension`。新文件名为预定落点。
**Test rule**: 每组先写可失败夹具（RED）→ 实现（GREEN）→ 复跑；纯视觉不硬凑覆盖率。

## Phase 1 — Setup

- [x] T001 [P] 在 `ai-dispatch/testdata/feature/` 固化夹具：合法 manifest（7 任务 3 层依赖、混排 code/general）、坏清单（环依赖/引用缺失/空标题/超限/重复 key）、spec-kit `tasks.md` 样例（含 `[P]`/`[USx]` 标记）、竞争时序脚本输入。
- [x] T002 [P] 在 `specs/012-feature-orchestrator/contracts/fixtures/` 固化 console 载荷夹具（`feature_list`/`feature_console`/`feature_diff` 三形态 + 断线重取样例），同步 `../goworker-vscode-extension/contracts/` 并加漂移检查（对齐该仓现有 contracts 副本惯例）。

## Phase 2 — Foundation：schema 与调度核心（先测后写）

- [x] T003 [P] 在 `ai-dispatch/task/feature_store_test.go` 与 `ai-dispatch/task/task_test.go` 先写失败夹具：features.jsonl 重放/半行/同 ID 覆盖、Task additive 字段（feature_id/depends_on/blocked_reason/diff_stat）旧快照缺字段可读、散任务不受影响。
- [x] T004 [P] 在 `ai-dispatch/manifest_test.go` 先写失败夹具：T001 全部坏清单整单拒绝 + 首个错误定位、归一化指纹稳定性（同内容不同空白 = 同指纹）、100 任务上限、worker 名校验接口。
- [x] T005 [P] 在 `ai-dispatch/scheduler_test.go` 先写不变量夹具：恰好一次派发（双上游同时完成 ×50）、`max_parallel` 共享槽不超限、依赖未满足绝不派发、上游非 done 终态下游保持 blocked 且 reason 正确、重启恢复收敛一致、无死锁（blocked 闭包检测）。
- [x] T006 在 `ai-dispatch/task/{task,store}.go` + 新 `ai-dispatch/task/feature_store.go` 实现 T003 的 schema 与 feature store；写入风格对齐现有 tasks.jsonl（append 快照 + 重放）。
- [x] T007 在 `ai-dispatch/manifest.go` 实现 T004：解析、归一化、拓扑校验、指纹。
- [x] T008 在 `ai-dispatch/scheduler.go` 实现 T005：纯逻辑就绪集计算 + tick 状态机（不 import daemon；通过注入的回调发射派发/解锁事件）。依赖 T006/T007。

## Phase 3 — US1：清单导入与 `/orchestration` 命令

- [x] T009 [US1] 在 `daemon/internal/plugins/dispatcher/feature_test.go` 先写失败夹具：`/orchestration import` 好/坏清单行为、dry-run 预览输出、幂等与冲突、`tasks.md` 草稿提取不猜依赖、审计 `feature_create` 落盘。依赖 T001/T006/T007。
- [x] T010 [US1] 在 `daemon/internal/plugins/dispatcher/feature.go` 实现 `/orchestration import|list|show` 命令族与导入用例（校验→预览→确认→原子落盘 Feature + 子任务快照）。依赖 T009。

## Phase 4 — US2：调度接线与生命周期动作

- [x] T011 [US2] 在 `daemon/internal/plugins/dispatcher/scheduler_wiring_test.go` 先写失败夹具：审批完成事件→tick 派发、共享 worker capacity、取消与解锁竞争、启动恢复 tick、`/orchestration cascade` 只打无活路闭包、`/orchestration detach` 仅未开始子任务、级联/移除依赖审计。依赖 T005/T008/T009。
- [x] T012 [US2] 在 `daemon/internal/plugins/dispatcher/scheduler_wiring.go` 接线 T011：`orch.SetStatusListener` 事件源合并进调度循环、launch 复用、blocked_reason 维护、`/orchestration cascade|detach` 命令。依赖 T011。
- [x] T013 [US2] 在 `ai-dispatch/orchestrator.go` 给 code 任务补 ff 合并前的 diff_stat 计算并落任务快照（`git diff --stat BaseCommit..HEAD`，worktree 清理前窗口）。依赖 T006。

## Phase 5 — US3：console 投影与审查台

- [x] T014 [P] [US3] 在 `daemon/internal/plugins/dispatcher/feature_console_test.go` 先写失败夹具：三种 console 载荷形态对拍 T002 夹具、待审材料（commits/diff_stat/blocked_reason）、`allowed_actions` 角色判定、`feature_diff` 全终态前 `pending`。
- [x] T015 [P] [US3] 在 `../goworker-vscode-extension/packages/core/test/unit/` 先写失败夹具：新 catalog prompt 的 client 解析、rollup/rail 分组投影（待审置顶）、DAG 边布局（含 100 节点夹具）、断线整体重取、旧 daemon 无能力时降级不渲染。
- [x] T016 [US3] 在 `daemon/internal/plugins/dispatcher/feature_console.go` 实现 T014 的 `--console/features|feature|feature-diff` 投影（单次快照读、rollup 与任务列表同源）。依赖 T010/T012。
- [x] T017 [US3] 在 `../goworker-vscode-extension/packages/core/src/acp/dispatcherClient.ts` 与 `packages/core/src/views/featureConsole/` 实现 T015 的 client、类型与纯投影层。依赖 T002/T015，T016 后联真。
- [x] T018 [US3] 在 `../goworker-vscode-extension/packages/acp-ui/webview/feature-console/` 按 [design/feature-review-designs.html](design/feature-review-designs.html) A 方案实现审查台：rollup header、rail、审查材料 pane、DAG tab、聚合 diff；所有 child actions 使用 Feature-scoped `--orchestration/action` prompt，不复用 generic task action 通道。依赖 T017。
- [x] T019 [US3] 在 `../goworker-vscode-extension/apps/web-host/src/{hub,gateway}.ts` 与 `../goworker-vscode-extension/src/extension.ts` 接 Feature console 通道和「打开审查台」入口；动作通过 `--orchestration/action` 发送并由 daemon `allowed_actions` 校验。依赖 T017/T018。
- [x] T020 [P] [US3] 在 `../goworker-vscode-extension/packages/acp-ui/webview/feature-console/test/` 与 `apps/web-host/src/` 补审查台组件/通道测试：批完自动跳下一个待审、选中项被外部处理后的分组跳变不闪空、viewer 无动作按钮。依赖 T018（可与 T019 并行）。

## Phase 6 — US4：收尾门

- [x] T021 [US4] 在 `daemon/internal/plugins/dispatcher/feature_test.go`（扩展）先写失败夹具：收尾前置（全终态才开）、聚合 diff（code-only、最早 BaseCommit→目标分支 HEAD）、`done` 与 `closed_partial` 判定、清理失败重试不重算、审计 `feature_finalize`。
- [x] T022 [US4] 在 `daemon/internal/plugins/dispatcher/feature.go`（扩展）实现 `/orchestration finalize` 与 `--console/feature-diff` 的真实计算路径。依赖 T013/T021。
- [x] T023 [US4] 在 `../goworker-vscode-extension/packages/acp-ui/webview/feature-console/`（扩展）实现收尾门 UI：聚合 diff 展示、终态判定标注、重试清理入口。依赖 T018/T022。

## Phase 7 — US5：分组、兼容与开关

- [x] T024 [P] [US5] 在 `daemon/internal/plugins/dispatcher/plugin_test.go`（扩展）先写失败夹具：Feature children 正常加载；standalone persisted task/event fixture records 不被迁移、重写、删除或 standalone-recover；不创建、改动或清理无关 worktrees/branches。
- [x] T025 [P] [US5] 在 `ai-runtime/config/spec.go` 与 `daemon/internal/app/` 移除旧 public `dispatch:` 配置和 enable gates，改用 default-on `orchestration:` 配置。依赖 T024 夹具先行。
- [x] T026 [US5] 在 `../goworker-vscode-extension/packages/acp-ui/webview/control-panel/src/{ControlPanel.tsx,treeRows.ts}` 提供 Feature 列表和 children 分组；task catalog 只含 Feature children，并携带 `feature_id`、`feature_task_key`。依赖 T017/T024。
- [x] T027 验证重启与数据保护：Feature children 可恢复；standalone task/event fixture records 保持原样且不恢复为 work；不得触碰无关 worktrees/branches。依赖 T022/T025。

## Phase 8 — 发布验收

- [x] T028 [P] 跑 `go test -race ./ai-dispatch/... ./daemon/...` 与受影响逻辑覆盖率 ≥80%（调度/校验/feature store/新用例），结果记入 [quickstart.md](quickstart.md) 验收附录。依赖 T012/T016/T022。
- [ ] T029 [P] 前端仓 `npm test && npm run typecheck && npm run build` + 契约夹具漂移检查 + 双端审查台截图归档 `specs/012-feature-orchestrator/`（验收用例见 [docs/main-flow-use-case.md](../../docs/main-flow-use-case.md) TC-027）。依赖 T019/T020/T023/T026。
- [ ] T030 按 [quickstart.md](quickstart.md) G1–G6 在真实 daemon + 浏览器 + VS Code 宿主走 Feature-only 全链路（导入→自动调度→审查→Feature-scoped actions→收尾），记录两仓构建版本与证据。依赖 T027–T029。
- [x] T031 更新 `docs/dispatcher.md`、两仓 README（Feature-only orchestration、`/orchestration` 命令、ACP console contract），默认开启并无 enable gate。依赖 T030。

## 依赖与并行

- T001/T002 独立起步；T003–T005 三个失败夹具可并行。核心链是 `T006–T008 → T010 → T012 → T016 → T017 → T018`。
- 前端 T015/T017 可在 T016 完成前用 T002 夹具先行（对齐该仓「先 fixture 后联真」惯例）；T020 与 T019 并行。
- T013（diff_stat 窗口）必须在任何真实 code 任务合入验收前完成，否则 diffstat 永久缺失 `n/a`。
- 同文件多 phase 的扩展任务（`feature.go`、`dispatcherClient.ts`）不并行改，按序收口。

| Traceability | Phases | Acceptance |
| --- | --- | --- |
| FR-001/002（实体/导入） | 2–3, T003–T010 | SC-001, G1 |
| FR-003/007（调度/恢复） | 2/4, T005/T008/T011–T013 | SC-002, G2/G3 |
| FR-004/005（审查台/rollup） | 5, T014–T020 | SC-003/004, G4 |
| FR-006（收尾） | 6, T021–T023 | G5 |
| FR-008/009/010（权限/兼容/审计） | 3–7 贯穿, T009/T024–T027/T031 | SC-005, G6 |
