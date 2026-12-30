---
description: "Executable backlog: Dispatcher domain model refactor (Task / Execution / Interaction + Feature orchestration)"
---

# Tasks: Dispatcher 领域模型重构（Task / Execution / Interaction + Feature 编排层）

**Input**: [docs/dispatcher-domain-model-refactor.md](../../docs/dispatcher-domain-model-refactor.md)（规划全文，含领域模型、生命周期、REST/SSE 目标形态与 7 阶段计划）
**Path convention**: 根 = `goworker`；前端在 `../goworker-vscode-extension`。新文件名为预定落点。
**Test rule**: 每组先写可失败夹具（RED）→ 实现（GREEN）→ 复跑；纯视觉不硬凑覆盖率。
**协议**: 第一阶段对外仍走 ACP（catalog / session update / action 路由）；REST + SSE 是已确定的目标形态，按计划在 Phase 5 接入。现行功能基线见 [specs/012-feature-orchestrator](../012-feature-orchestrator/tasks.md)（Feature orchestration 已实现）。

## Phase 1 — 领域模型定义（模型与生命周期）

- [x] T001 [P] 在 `ai-dispatch/task/task_test.go` 先写失败夹具：Task 生命周期（CREATED→QUEUED→RUNNING→COMPLETED/FAILED/CANCELLED）；Task 只在最终结果确定后进入终态；执行失败不必然导致 Task 失败（可重试保持 RUNNING）；Task 终态后不能再创建有效 Execution。
- [x] T002 [P] 在 `ai-dispatch/task/execution_test.go`（新）先写失败夹具：Execution 生命周期（RUNNING↔SUSPENDED 循环；COMPLETED/FAILED/CANCELLED 终态）；恢复沿用原 Execution ID；重试创建新 Execution；挂起不意味着 Task 终态；Execution 结束后不能再处理其未完成 Interaction。
- [x] T003 [P] 在 `ai-dispatch/task/interaction_test.go`（新）先写失败夹具：InteractionType（APPROVAL/REVIEW/USER_INPUT/SELECTION）与 InteractionStatus（PENDING→RESOLVED/REJECTED/EXPIRED/CANCELLED）；交互终态不直接决定 Task 终态；同一 Interaction 只能成功处理一次；幂等响应；同一 Execution 单阻塞 Interaction 的保守并发规则（§8）。
- [x] T004 [P] 在 `ai-dispatch/task/feature_model_test.go`（新，或扩 `feature_store_test.go`）先写失败夹具：Feature/FeatureTask（含 `review` 节点声明）/FeatureFinalize 模型；Feature 派生投影（pending / running / review 可选 / awaiting_finalize / done·closed_partial——由子任务、Execution、Interaction 读时计算，不落独立状态枚举）；下游就绪 = 上游全部 COMPLETED；review 节点关闭的 feature 不出现 review 投影。
- [x] T005 在 `ai-dispatch/task/{task,execution,interaction}.go`、`ai-dispatch/task/feature.go` 实现 T001–T004 的模型与迁移规则；在 `ai-dispatch` 定义 `DispatchOutcome`（Continue/Suspend/Complete/Fail）与 Runtime Suspend/Resume 契约；`FeatureTask.review` 字段（默认 true，保持存量行为）。依赖 T001–T004。
- [x] T006 更新 `ai-dispatch/orchestrator.go`、`ai-dispatch/client.go`、`ai-dispatch/server.go` 的现有状态机引用以对齐新枚举/新模型，并让现有 `ai-dispatch` 测试在模型层先变绿（与 T005 同批收口）。依赖 T005。

## Phase 2 — Dispatcher 重构（Task Lifecycle 与 Execution Lifecycle 分离）

- [x] T007 [P] 在 `ai-dispatch/orchestrator_test.go`、`daemon/internal/plugins/dispatcher/plugin_test.go` 先写失败夹具：Task 创建与排队（Task Application Service）；Execution 创建、启动、挂起、恢复、结束（Execution Coordinator）；`Dispatcher 主流程`（§5.2）四条 DispatchOutcome 分支；取消与终止传播（取消 Task 终止当前 Execution 与 Pending Interaction）。
- [x] T008 [P] 在 `ai-dispatch/orchestrator_test.go` 先写失败夹具：Execution Retry 机制（失败 Execution 落终态，按重试策略创建新 Execution，Task 保持 RUNNING 或最终 FAILED）；重试不复用已终止 Execution。
- [x] T009 实现 Task Application Service 与 Execution Coordinator：`ai-dispatch/task` + `daemon/internal/plugins/dispatcher/`（Task/Execution 生命周期与调度协调，自造第二条写路径要避免）；Runtime 返回统一 DispatchOutcome；`daemon/internal/plugins/dispatcher/plugin.go` 的 launch/updateTask 迁移到新服务。依赖 T007。
- [x] T010 实现 Execution Retry 机制与取消/终止传播：`ai-dispatch/orchestrator.go`、`daemon/internal/plugins/dispatcher/plugin.go`；取消竞态夹具（review M2 同类：cancel 与状态落盘竞争）补齐。依赖 T008/T009。
- [x] T011 新主流程接入 `daemon/internal/plugins/dispatcher/scheduler_wiring.go` 与 `feature.go`：调度只经 Task/Execution 服务写状态，Feature 侧不直接改 TaskStatus。依赖 T009/T010。

## Phase 3 — Interaction Manager

- [x] T012 [P] 在 `ai-dispatch/task/interaction_store_test.go`（新）先写失败夹具：Interaction 独立持久化（不只在内存调用栈）；按 task / execution 查 Pending；重启后恢复待处理 Interaction；幂等响应；同一 Interaction 并发两个响应只成功一个；状态版本避免并发覆盖。
- [x] T013 [P] 在 `daemon/internal/plugins/dispatcher/permission_test.go`（扩展）先写失败夹具：ACP `session/request_permission` 收敛为 APPROVAL Interaction（持久化、幂等、可恢复）；原观察者路由行为不出现第二套审批状态。
- [x] T014 实现 Interaction Repository 与 InteractionManager：`ai-dispatch/task/interaction_store.go` 或独立 `ai-dispatch/interaction` 包；沿用现有 JSONL 单写宿主与文件布局；实现创建、查询、Resolve、Reject、EXPIRED/CANCELLED 与幂等响应。依赖 T012/T003。
- [x] T015 集成 Interaction 与 Execution 挂起/恢复：Interaction 处理完成后通知 Execution Coordinator 恢复（沿用原 Execution ID）；Runtime 不支持原生 Suspend/Resume 时在适配层通过持久化上下文/重建输入恢复（不假设能保存原生调用栈）。依赖 T014/T009。
- [x] T016 将 ACP 工具权限审批接入 APPROVAL Interaction：`daemon/internal/plugins/dispatcher/plugin.go`（runOptions 权限策略）、`ai-dispatch/client.go` 适配；过渡期回调路由视为 ACP Runtime Adapter 内部实现。依赖 T013/T014。
- [x] T017 服务重启恢复待处理 Interaction：`daemon/internal/plugins/dispatcher/plugin.go` Init 恢复路径；Feature 子任务 REVIEW Interaction 由 FeatureOrchestrator 创建、Runtime 不感知。依赖 T014/T015。

## Phase 4 — Feature 编排层（Feature / 依赖调度 / 可选 review 节点 / 交付 / 收尾）

- [x] T018 [P] 在 `ai-dispatch/task/feature_store_test.go`（扩展）先写失败夹具：FeatureRepository（`get/findByFingerprint/list/save`）；features.jsonl 重放/半行/同 ID 覆盖；Task additive 归属字段（featureId/taskKey/dependsOn/blockedReason/diffStat）；存量散任务记录不迁移、不重写、不参与调度与恢复。
- [x] T019 [P] 在 `ai-dispatch/manifest_test.go` 先写失败夹具：FeatureTask.review 声明解析与默认 true；非法清单整单拒绝并定位首个错误；同内容不同空白的归一化指纹稳定（含 review 缺省与 true 同指纹，不破坏旧幂等）；同 requestKey 不同指纹 → conflict。
- [x] T020 [P] 在 `ai-dispatch/scheduler_test.go` 与 `daemon/internal/plugins/dispatcher/scheduler_wiring_test.go` 先写失败夹具：FeatureOrchestrator 事件驱动 tick（双上游同时完成 / 取消与解锁竞争 / 重启打断）；就绪 = 上游全部 COMPLETED；共享 `max_parallel` 不超限；恰好一次；重启不漏派、不重派、不错误解锁。
- [x] T021 实现 FeatureRepository 与 Feature/FeatureTask/FeatureFinalize 持久化：`ai-dispatch/task/feature_store.go`、`ai-dispatch/task/feature.go`，迁移现有 features.jsonl 布局；`ai-dispatch/scheduler.go` 的 rollup/派生投影改按新 Task 枚举（§4.4）。依赖 T018/T005。
- [x] T022 实现 manifest 的 review 节点声明与导入幂等：`ai-dispatch/manifest.go`、`daemon/internal/plugins/dispatcher/feature.go` 导入路径。依赖 T019/T021。
- [x] T023 实现事件驱动调度与恢复：`ai-dispatch/scheduler.go`、`daemon/internal/plugins/dispatcher/scheduler_wiring.go`；与散任务共享槽位；blockedReason 维护。依赖 T020/T021。
- [x] T024 [P] 在 `ai-dispatch/orchestrator_test.go` / `daemon/internal/plugins/dispatcher/feature_test.go` 先写失败夹具：review 节点可选路径——流程含 review：执行成功创建 REVIEW Interaction + Execution SUSPENDED，Resolve → 交付，Reject → Task FAILED（REVIEW_REJECTED）且下游阻塞；流程不含 review：执行成功直接进入交付；feature 投影随之变化（review 不出现在无 review 节点的 feature）。
- [x] T025 实现 review 节点路径：FeatureOrchestrator 按 `FeatureTask.review` 决定是否创建 REVIEW Interaction 并挂起 Execution；Reject 业务策略落 `error.code = REVIEW_REJECTED`；审计交互 Resolve/Reject。依赖 T024/T015/T022。
- [x] T026 [P] 在 `daemon/internal/plugins/dispatcher/feature_test.go` 先写失败夹具：交付节点唯一路径——人工 Resolve 与无 review 节点自动交付调用同一实现（ff merge → 清理 worktree/分支 → Task COMPLETED），共享同一把状态迁移锁；并行 code 任务同时完成时合并串行；自动交付失败（ff 冲突/分叉/worktree 异常）不静默失败、不丢产物，转为创建 REVIEW Interaction 交人工、下游保持阻塞。
- [x] T027 实现统一交付节点：抽出 `deliverTask`（人工 approve 与自动交付共用）；`daemon/internal/plugins/dispatcher/plugin.go` 的 doApprove/finishCodeTask 收口到该实现；审计人工/自动交付。依赖 T026/T025。
- [x] T028 级联取消 / 移除依赖 / finalize 在新模型上重接：`daemon/internal/plugins/dispatcher/scheduler_wiring.go`、`feature.go`；确认 + 审计、聚合 diff、done/closed_partial 判定、清理失败可重试（只补清理不重算 diff）。依赖 T023/T027。
- [x] T029 ACP 侧 Feature console 投影与 allowed_actions 对齐新领域状态：`daemon/internal/plugins/dispatcher/feature_console.go`；operator 授权、只读角色无动作路径；console 与领域状态零偏差。依赖 T023/T027。
- [x] T030 Feature agent tools 与 ACP action 路由对齐新模型：`daemon/internal/plugins/dispatcher/agent_tools.go`（feature_list/show/workers/preview/import）；import 走显式审批。依赖 T029。

## Phase 5 — REST + SSE（目标形态；第一阶段先 ACP 等价接口）

- [x] T031 [P] 在 `daemon/internal/...`（新增 API 测试文件）先写失败夹具：Feature REST（import/list/get/finalize/cascade/detach）、Task REST（create/get/list/cancel）、Execution REST（list/get/retry）、Interaction REST（list/get/resolve/reject）；Interaction 响应携带幂等请求标识、校验仍为 PENDING、状态版本防覆盖；重启后状态完整。
- [x] T032 实现 REST API 层（Feature / Task / Execution / Interaction），并在 `daemon/cmd/goworker/web.go` 接线；`displayStatus` 由服务端按 Task/Execution/Interaction 计算（非独立领域状态）。依赖 T031/T009/T014。
- [x] T033 [P] 在事件测试中先写失败夹具：统一领域事件模型（feature.created/updated/finalized、task.*、execution.*、interaction.*）；事件必须携带 Task/Execution 关联 ID；SSE 支持 Last-Event-ID 断线重连；事件发布失败不影响已提交领域状态；客户端可经 REST 重取完整状态。
- [x] T034 实现领域事件与 SSE 发布：Feature/Task/Execution/Interaction 事件生产者与 SSE 传输；Display Status 查询支持。依赖 T033/T032。

## Phase 6 — 客户端迁移（Web / VS Code / Android）

- [x] T035 [P] 在 `../goworker-vscode-extension/packages/core/test/unit/` 先写失败夹具：新领域模型的 Task 列表/详情、Execution 历史展示、Interaction 处理 UI 数据、事件消费、断线恢复与状态重新同步；`displayStatus` / pendingInteractions 展示；移除对旧 Review Task 状态的依赖。
- [x] T036 实现共享客户端模型与契约：`../goworker-vscode-extension/packages/core/src/...`、`packages/acp-ui/src/...` 对齐新领域模型；Task 列表/详情/Execution 历史/Interaction 处理 UI。依赖 T035/T032。
- [x] T037 更新 Web/VS Code 宿主与视图：`../goworker-vscode-extension/src/views/...`、`apps/web-host/src/...`、`apps/web/src/...`、feature-console webview；事件消费（ACP → SSE）与断线重同步；读取 Feature 派生投影不假设固定 review 流程。依赖 T036/T034。

## Phase 7 — 旧模型清理与兼容

- [x] T038 [P] 清理旧 Task 状态枚举与「Review / Approval 作为 Task 状态」的逻辑：`ai-dispatch/task/task.go`（移除 awaiting_review / merging / rejected 等）、`ai-dispatch/orchestrator.go`、`daemon/internal/plugins/dispatcher/*`、`../goworker-vscode-extension`；迁移旧数据（旧 JSONL 快照兼容读取或转换）；更新 ACP Runtime Adapter；验证外部 Runtime 接入。
- [x] T039 [P] 补齐恢复、重试、取消及并发测试：覆盖规划 §13 的 20 个关键测试场景（见下表），并跑 `go test -race ./ai-dispatch/... ./daemon/...` + 受影响逻辑覆盖率 ≥80%；前端仓测试/typecheck/build。依赖 T034/T037/T038。
- [x] T040 真实 daemon 端到端验收与文档更新：按新领域模型验证「导入 Feature → 可选 review 节点 → 交付 → 收尾」链路（含无 review 节点自动交付、自动交付冲突转人工、REVIEW 拒绝任务 FAILED 且下游阻塞）；更新 `docs/dispatcher.md`、`README.md`、`docs/architecture.md`。依赖 T039。

## 依赖与并行

- T001–T004（模型夹具）可并行起步；核心链是 `T005/T006 → T009 → T011 → T023 → T027 → T029 → T034 → T037`。
- Phase 3 的 Interaction Manager（T012–T017）依赖 Phase 1 的模型（T003/T005），与 Phase 2 的 Execution Coordinator 可并行实现，T015 汇合。
- Phase 4 的 FeatureRepository（T018/T021）与 manifest review 声明（T019/T022）可并行；调度（T020/T023）依赖二者；review 节点与交付节点（T024–T027）必须共享同一 `deliverTask` 实现，不允许复制两份交付逻辑。
- REST/SSE（T031–T034）依赖 Phase 2–4 的新模型稳定后再接入；第一阶段 ACP 接口（T029/T030）先行可用。
- T038（旧模型清理）在所有 Phase 6 客户端迁移完成并验证后收口，避免双模型长期并存。
- 同文件多 phase 的扩展任务不并行改，按序收口。

| Traceability | Phases | Acceptance |
| --- | --- | --- |
| Task/Execution/Interaction 模型与生命周期（§3、§4、§13 1–12） | 1–3, T001–T017 | §13 场景 1–12 |
| Feature 编排层（§3.4、§4.4、§5.3、§13 13–20） | 4, T018–T030 | §13 场景 13–20 |
| REST + SSE（§9、§10） | 5, T031–T034 | §9/§10 契约 |
| 客户端迁移（§11） | 6, T035–T037 | Display Status 投影一致 |
| 清理与兼容（§14） | 7, T038–T040 | §14 不做项核对 |
