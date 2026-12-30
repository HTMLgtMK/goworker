# Workflow Engine — Implementation Plan

## 1. 基线现状

当前 `ai-dispatch` 已包含 ACP Client / Server 适配、Task 状态机、JSONL Task Store、Task EventLog、Worker Orchestrator 和 worktree 工作区管理。现有模型把委派任务、执行尝试、Review / Merge 阶段混在单一 Task 生命周期中；`dispatch.Orchestrator` 直接驱动 ACP Client，尚未形成 AgentRuntime 抽象与可动态修改的 Workflow Plan。

当前 `docs/dispatcher.md` 是旧 Dispatcher 方案文档，描述 ACP-centric、单 Task 流程。后续应将其标记为历史设计或迁移说明，避免与本架构文档并列造成冲突。

## 2. 实施阶段

### Phase 0 — Architecture Baseline（本次）

- 在 `docs/architecture/workflow-engine/` 固化总体架构、领域模型、Orchestration、Runtime、Events/Results 和实施计划。
- 明确动态 Plan Revision、Task / Execution 解耦、REST + SSE 主协议。
- 验收：文档相互引用一致，明确旧 Dispatcher 与新模型的迁移关系。

### Phase 1 — Domain Foundation

- 建立 Feature、Workflow、WorkflowPlan / PlanRevision、Task、Execution、Interaction、Result 的领域类型。
- 引入 Workflow Unit-of-Work 边界和版本控制；先兼容旧 Task Store 的读取迁移。
- 实现 PlanValidator：DAG 无环、依赖存在、修改运行态约束。
- 验收：状态机、Plan Revision、动态增删 Task / 依赖的单元测试完整；旧数据可读或有显式迁移工具。

### Phase 2 — Runtime Abstraction

- 定义 AgentDefinition、RuntimeDefinition、AgentRuntime、RuntimeHandle、RuntimeCapability。
- 将 ACP Client 收敛为 ACP Runtime Adapter；保留现有 ACP Server 作为外部 Runtime / ingress adapter。
- 建立 Agent / Runtime Registry 与 Dispatch Resolver。
- 验收：fake Runtime 与 ACP Runtime 通过同一接口完成 Start / Event / Cancel；核心 Workflow 不依赖 ACP 类型。

### Phase 3 — Execution Lifecycle & Event Ingestion

- 实现 Execution Service、RuntimeEvent 校验、去重、Sequence 与结果持久化。
- 明确 StartUnknown、Resume、Retry 和外部启动幂等策略。
- Execution Service 只更新 Execution 并产生领域事件，不直接推进 Task / Workflow。
- 验收：重复 / 乱序 / 迟到事件、进程重启、Start 超时对账测试。

### Phase 4 — Orchestration Engine

- 实现 Observe / Context Builder / Decide / Action Executor / Wait Loop。
- 引入 OrchestrationTurn、Decision Log、Action Idempotency。
- 支持 Rule-based Orchestrator，随后接入 LLM / Hybrid 实现。
- 支持动态 Plan Revision，并发冲突后重新 Observe。
- 验收：Execution 完成触发重新评估；可并发分派独立 Task；LLM 输出非法 Action 时被拒绝；重复事件不重复产生副作用。

### Phase 5 — Interaction & Delivery

- 统一业务 Interaction 类型和生命周期。
- 将 Review 从 Task 状态中移出；Approval Broker 提供共享请求路由与策略能力。
- Delivery 负责 Artifact 收集、校验、Git 操作和验收策略。
- 验收：Review Pending 时 Task 不进入 InReview 状态；Interaction 解决后由 Orchestrator 再决策。

### Phase 6 — Workflow Events & REST + SSE

- 建立 WorkflowEvent 持久化、Outbox / Publisher、SSE 回放。
- 建立 Feature / Workflow / Task / Execution / Interaction REST API。
- 可选 Webhook 具备签名、重试、SSRF 防护与失败重放。
- 验收：状态与事件不会出现不可恢复的双写丢失；Last-Event-ID 可续传；权限隔离测试完整。

### Phase 7 — Board Projection & Migration

- 将 Board 改为 Read Model / Projection。
- 迁移现有 CLI / Plugin / ACP ingress 到 Application API。
- 保留兼容层，逐步移除 ACP-centric TaskHandler / Task status flow。
- 验收：现有核心使用场景通过新 API；Board 不写业务状态；迁移文档与回滚策略齐全。

## 3. 迁移原则

1. 不在一个提交中同时替换所有持久化、Runtime、API 和 UI。
2. 新领域模型优先并行引入，使用 Adapter / Anti-corruption Layer 连接旧 Task 模型。
3. 旧字段和状态只有在调用方迁移完成后才删除。
4. 每阶段先补契约测试，再替换实现；测试覆盖真实持久化恢复，不只测内存对象。
5. 每个阶段完成后运行对应 Go module 测试与 workspace 相关测试。

## 4. 风险清单

- Plan Revision 与正在执行 Task 的一致性。
- 多事件并发触发同一 Workflow 的决策竞争。
- Orchestrator / Action 重试造成重复 Runtime 启动。
- Runtime Event 与业务 WorkflowEvent 的边界混淆。
- Task / Execution / Interaction 跨聚合更新的事务与恢复。
- 历史 ACP Task 数据与新领域模型的兼容迁移。
- LLM 决策预算、循环上限、权限边界与可审计性。

## 5. 当前实施状态

- [x] Phase 0：Architecture Baseline。
- [ ] Phase 1：Domain Foundation（领域模型、Plan Validator、动态 PlanRevision、UoW 契约已完成；PostgreSQL 持久化骨架已落地，包括 schema、Feature / Workflow 初始化、状态转换、Revision 历史、WorkflowEvent / Outbox、事件回放、Execution 恢复扫描和带 lease 的 OrchestrationTurn 恢复和 Action 幂等记录。仍缺 daemon Driver 注册、真实 PostgreSQL 集成测试、完整实体 Repository 和旧数据迁移）。
- [ ] Phase 2：Runtime Abstraction。
- [ ] Phase 3：Execution Lifecycle & Event Ingestion。
- [ ] Phase 4：Orchestration Engine。
- [ ] Phase 5：Interaction & Delivery。
- [ ] Phase 6：Workflow Events & REST + SSE（持久化事件、Outbox 和回放查询基础已落地；Publisher daemon 生命周期、REST/SSE handler 和权限控制未完成）。
- [ ] Phase 7：Board Projection & Migration。
