# Workflow Engine — Implementation Plan

## 1. 目标与部署假设

Goworker 以 daemon 为唯一 Workflow 数据入口。CLI、Web、Agent Client 等多个客户端进程通过 REST + SSE 访问 daemon；daemon 内部允许多个 Worker 并发消费事件、决策和执行 Action。持久化采用 SQLite 嵌入式存储（单实例 daemon，多 Worker 通过串行化事务访问；同机多进程共享数据库文件依赖 SQLite 文件锁），而不是进程内状态或共享 JSONL 文件。

## 2. 阶段状态

### Phase 0 — Architecture Baseline

<badge color="success">完成</badge>

- Feature / Workflow / Task / Execution / Interaction / Result 领域边界。
- Task 与 Execution 生命周期解耦；Review / Approval 是 Interaction。
- REST + SSE 是外部主协议；ACP 是 Runtime 接入协议。
- Orchestrator 负责 Observe → Decide → Act，Rule / LLM / Hybrid 可替换。

### Phase 1 — Domain Foundation & Persistence

<badge color="success">代码基础完成</badge>

- Feature、Workflow、PlanRevision、Task、Execution、Interaction 和结果类型。
- Plan DAG 校验、动态 Plan Revision、运行态 Task 修改保护、Version CAS。
- Workflow UoW；SQLite 串行化事务（`BEGIN IMMEDIATE` + 单连接池）、CAS 和 schema migration。
- Feature / Workflow 创建、Task / Execution 状态与结果写入、Interaction 创建/解决。
- WorkflowEvent + Outbox 原子提交；Action Queue、Runtime Event Receipt 持久化。

尚未完成：Runtime Adapter 与 Dispatch Worker 接入、端到端 daemon 冒烟、旧 JSONL 数据导入工具。`workflow:` 配置段与 `dispatch/api.sock` listener 已接入；跨连接并发语义已有专项测试（`sqlite_concurrency_test.go`）。

### Phase 2 — Runtime Abstraction

<badge color="success">核心契约与 ACP Adapter 完成</badge>

- AgentCatalog / RuntimeRegistry / DispatchConstraints。
- AgentRuntime Start / Resume / Cancel / Inspect。
- ACP Runtime Adapter：启动 Worker、创建/加载 Session、异步 Prompt、Permission 回调、RuntimeEvent 回传。
- Execution 快照持久化 Prompt / WorkingDirectory / Agent / Runtime 信息。

尚未完成：HTTP Runtime、Local Runtime 的具体 Adapter；ACP 多种 Agent 实现的真实端到端测试；Runtime Capability 与外部 Agent 注册配置的持久化管理。

### Phase 3 — Execution Lifecycle & Event Ingestion

<badge color="success">核心流程完成</badge>

- Execution 创建与 Task InProgress 在一个事务中提交。
- 先持久化 ExecutionStarting，再调用 Runtime；RuntimeHandle 持久化后才启动实际 Prompt。
- StartUnknown / Resume / Retry 的边界和恢复扫描。
- Runtime Event Receipt 与 Execution 状态、WorkflowEvent、Outbox 原子提交；重复 Runtime Event 去重。
- Runtime 断连不被错误地直接视为执行失败；结果未知时保留 Execution 并等待对账。

尚未完成：真实 ACP Worker 的断连、崩溃、session/load 和迟到事件集成测试；HTTP / Local Adapter。

### Phase 4 — Orchestration Engine

<badge color="success">基础实现完成</badge>

- OrchestrationTurn 持久化、Lease、续租和多进程领取；TriggerEventID 去重，Decision 完成时校验 Workflow / Plan / Task 快照并丢弃过期决策。
- OrchestrationEventRouter：由关键 WorkflowEvent 创建 Turn；活跃 Turn 存在时保留 Outbox 事件供后续重试。
- BasicRuleDecisionEngine：启动 Workflow、依赖就绪分派、并发上限、Execution Retry、Review、Task / Workflow 完成与失败。
- Action Queue 在 Turn 完成事务中持久化，避免决策已完成但进程崩溃导致 Action 丢失。
- Action Lease、续租、IdempotencyKey、RequestHash、结果复用和失败死信。

尚未完成：LLM / Hybrid Orchestrator、预算/最大迭代策略、复杂并发 Plan Revision 冲突下的自动重新观察策略、死信管理 API。

### Phase 5 — Interaction & Delivery

<badge color="success">基础实现完成</badge>

- Approval / Review / UserInput / Selection 统一为 Interaction。
- Interaction Pending 时 Workflow 进入 Waiting；最后一个 Interaction 解决后恢复 Active；Interaction / Feature 创建支持 IdempotencyKey。
- Review 结果由 Orchestrator 转换为 Task 完成或失败，不再占用 Task 状态。
- Artifact Delivery 通过接口注入；TaskResult 保存已交付 Artifact。

尚未完成：与现有 HITL / Approval Broker 的正式桥接；Git Commit / Merge / Artifact Storage 的具体 Delivery Adapter；更完整的验收策略和人工 Review UI。

### Phase 6 — Workflow Events & REST + SSE

<badge color="success">基础 API 与事件流完成</badge>

已实现 REST：

- `POST /v1/features`
- `GET /v1/features/{featureID}` / `GET /v1/features/{featureID}/result`
- `GET /v1/workflows/{workflowID}` / `GET /v1/workflows/{workflowID}/result`
- `GET /v1/workflows/{workflowID}/tasks` / `GET /v1/workflows/{workflowID}/tasks/{taskID}`
- `GET /v1/workflows/{workflowID}/executions` / `GET /v1/workflows/{workflowID}/executions/{executionID}`
- `GET /v1/workflows/{workflowID}/interactions` / `GET /v1/workflows/{workflowID}/interactions/{interactionID}`
- `POST /v1/workflows/{workflowID}/interactions`
- `POST /v1/workflows/{workflowID}/interactions/{interactionID}/resolve`
- `GET /v1/workflows/{workflowID}/plan/revisions`
- `POST /v1/workflows/{workflowID}/plan`
- `GET /v1/workflows/{workflowID}/board`
- `GET /v1/workflows/{workflowID}/events`（SSE + Last-Event-ID Sequence 回放）

API 强制注入 Authenticator + Authorizer；没有内建默认放行身份。

尚未完成：Webhook 投递与 SSRF 防护、完整 OpenAPI 契约、分页/过滤、API 版本兼容测试、REST Listener 在默认 CLI 配置中的自动创建。

### Phase 7 — Board Projection & Legacy Migration

<badge color="warning">部分完成</badge>

- `BuildWorkflowBoard` 是纯 Read Model；不拥有独立状态。
- REST Board 使用 Repeatable Read 装配的 Workflow Snapshot。
- 新 Workflow 服务可通过 `app.WithWorkflowService` 注入 daemon 生命周期。

尚未完成：旧 Dispatcher / JSONL Task / EventLog Importer、旧 CLI / Plugin / ACP TaskHandler 的 Anti-corruption Adapter、旧 Board / UI 迁移、灰度与回滚工具。旧系统目前仍可独立运行，尚未切换为新 Workflow Engine 的唯一实现。

## 3. 当前模块边界

```text
ai-dispatch/workflow
├── domain                 # Feature / Workflow / Task / Execution / Interaction
├── orchestration          # Turn / Decision / Action / Rule Engine
├── persistence            # SQLite UoW / Commands / Queries / Migrations
├── runtime                # AgentRuntime / Registry / Execution Coordinator
├── adapters/acp           # ACP Client -> AgentRuntime
└── httpapi                # REST + SSE Adapter

daemon/internal/app
└── workflow_service.go    # Migration / Outbox / Orchestrator / HTTP lifecycle composition
```

## 4. 仍需完成的生产验收

1. daemon composition root 已组装 `workflow:` 配置段（enabled / socket / database）与 `dispatch/api.sock` HTTP listener（0600 Unix socket + 本地信任模型认证）；Runtime Adapter 与 Dispatch Worker 接入仍待完成。
2. 跨连接 CAS、事务回滚、Action / Turn / Outbox Lease、Runtime Event 去重已由 `sqlite_concurrency_test.go` 覆盖；端到端崩溃恢复仍需验收。
3. 端到端测试 ACP Worker 启动、进程退出、daemon 重启、Session Load、StartUnknown 和事件乱序。
4. 实现 HTTP / Local Runtime、Delivery Adapter、Webhook。
5. 迁移旧 Dispatcher 与 JSONL 数据；在迁移完成前不删除旧路径。

## 5. 迁移原则

1. 新旧 Dispatcher 并行，不一次性破坏旧 Task API。
2. 旧 JSONL Store 不参与新 Workflow 跨聚合事务；通过显式 Importer 导入。
3. Runtime Adapter 不直接修改 Task；Execution 终态由 Orchestrator 与 FailurePolicy 决定 Task 结果。
4. Review / Approval 不恢复为 Task 状态。
5. 每个阶段必须有真实持久化测试；纯包单测不能替代数据库集成测试。
