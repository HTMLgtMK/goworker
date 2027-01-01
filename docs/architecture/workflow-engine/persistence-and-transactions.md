# Workflow Engine — Persistence & Transaction Boundaries

## 1. 核心约束

Workflow 的持久化不是若干独立 Repository 各自写文件。一次 Application Command 必须拥有一个明确的 Unit of Work（UoW），所有领域写入都参与同一个事务，禁止 Domain Repository 在内部提前 commit。

Goworker 以 daemon 方式运行，多个 CLI / Web / Agent Client 进程通过 REST + SSE 访问同一个服务。Workflow 存储必须支持跨进程并发、崩溃恢复和持久化事件回放；不能依赖 Go 进程内 mutex 作为一致性边界。

## 2. 部署决策

当前生产持久化采用 **SQLite**（`modernc.org/sqlite`，纯 Go 驱动，经 `workflow.OpenSQLite` 打开）：

- Workflow 引擎运行在单实例 daemon 内（memory profile flock 保证同一时刻只有一个 daemon 进程写库）；PostgreSQL 行锁与多实例共享数据库在此形态下没有对应收益，因此选择零外部依赖的嵌入式存储。
- 连接池上限为 1，写事务使用 `BEGIN IMMEDIATE`（DSN `_txlock=immediate`）串行化；并开启 WAL、`synchronous(FULL)`、`foreign_keys`、`busy_timeout(5000)`。`synchronous(FULL)` 是持久化承诺的一部分：WAL + `NORMAL` 在操作系统崩溃 / 断电时可能回滚已提交事务，会抹掉已对外 ack 的 ExecutionStart。
- 同一 Workflow 的写命令通过串行化事务保证互斥；Outbox / Turn / Action / Recovery Lease 的领取同样依赖该互斥，语义等价于 PostgreSQL 的 `FOR UPDATE SKIP LOCKED`。
- 跨进程共享同一数据库文件（同机多连接）依赖 SQLite 文件锁 + busy timeout。WAL 模式要求所有访问进程位于同一台主机；不能把 WAL 数据库文件放在网络文件系统上模拟多节点。
- 时间列统一为 INTEGER unix 毫秒；lease / deadline 比较在 Go 中计算后绑定参数，不做 SQL 字符串时间比较。
- 数据库事务同时覆盖聚合快照、PlanRevision、WorkflowEvent 和 Outbox；事务 callback 不得执行外部副作用（与原 PostgreSQL 约束一致）。

## 3. 事务范围

当前 UoW 按单个 Workflow 作用域执行：

```text
Application Command
  └── WorkflowUnitOfWork.WithinWorkflowTransaction(workflowID)
        ├── lock Workflow row (cross-process)
        ├── consistent read (Plan / Task versions)
        ├── validate domain transition
        ├── write aggregate changes
        ├── append immutable PlanRevision / OrchestrationTurn
        ├── append WorkflowEvent / Outbox records
        └── commit once
```

一个事务必须满足：

- callback 返回错误时，不提交任何写入；
- durable commit 失败时，不对调用方报告成功；
- 状态、PlanRevision 和对应 WorkflowEvent / Outbox 同时提交或同时不可见；
- 事务内读取的 Plan 与 Task 状态来自同一一致性快照；
- Workflow Revision / Entity Version 使用 CAS，冲突时整个事务失败；
- WorkflowEvent 的 Sequence 在同一 Workflow 内单调递增，Event ID 唯一；
- 事件发布发生在 commit 之后，不能在事务尚未提交时向 SSE / Webhook 推送；
- 可重试的事务 callback 只能执行数据库内操作，不能启动 Runtime、发送 Webhook 或调用 Agent。

## 4. 当前实现

`workflow.WorkflowUnitOfWork` 是 Application Service 使用的事务入口。`WorkflowTx` 是事务内部操作接口，不暴露 Commit，由 UoW 统一提交。`WorkflowRepository`、`WorkflowCommandRepository` 和 `WorkflowOutboxRepository` 分别定义查询、领域命令和 Outbox 接口；Application Service 依赖接口，不直接依赖具体存储实现。

`SQLiteUnitOfWork` 当前实现：

- `Migrate`：在 `BEGIN IMMEDIATE` 事务内按 `workflow_schema_migrations` 表版本记录应用 schema，保证并发 daemon 启动时只执行一次 schema migration。
- `CreateWorkflow`：原子创建 Feature、Workflow、初始 PlanRevision、Pending Tasks，以及 `feature.created` / `workflow.created` 事件。
- `WithinWorkflowTransaction`：`BEGIN IMMEDIATE` 事务内校验 Workflow 状态；同一 Workflow 的命令串行化（单一连接池内天然互斥）。
- `PlanService.ApplyChange`：读取 Plan 与 Task 状态快照、校验、CAS、写入 PlanRevision、推进 Workflow 当前 Revision，并追加事件；新增 Task 同事务物化为 Pending Task，更新 TaskSpec 同步更新 Task 展示字段和 Version。被移出当前 Plan 的未启动 Task 记录保留作历史，但不会进入当前 OrchestrationInput，也不能再创建 Execution。
- `PlanRevision` / `PlanRevisionHistory`：读取不可变历史。
- `CreateExecution`：在同一事务中预留 Execution、推进 Task 到 InProgress、设置 CurrentExecutionID，并追加 ExecutionCreated / TaskStarted 事件；Runtime Start 必须在 commit 后执行。
- `TransitionWorkflowStatus` / `TransitionTaskStatus` / `TransitionExecutionStatus`：以 Version CAS 更新状态，并与对应 WorkflowEvent / Outbox 原子提交。
- `FinishExecution` / `ApplyRuntimeEvent`：写入 ExecutionResult / Failure；Runtime Event Receipt、Execution 状态、WorkflowEvent 和 Outbox 在同一事务中提交，重复 Runtime Event 按 Receipt 去重。
- `CompleteTask` / `FailTask` / `AppendTaskArtifact`：Task 结果与 Artifact 更新独立于 Execution 状态，并拒绝仍有活动 Execution 的 Task 完成。
- `CreateInteraction` / `ResolveInteraction`：Interaction 与 WorkflowEvent 原子提交；首个待处理 Interaction 使 Workflow Waiting，最后一个 Interaction 解决后恢复 Active；Action 创建 Interaction 使用持久化 IdempotencyKey 去重。
- `EventsAfter`：按 Workflow Sequence 查询持久化事件，供 SSE Last-Event-ID 回放。
- `ClaimOutbox` / `MarkOutboxPublished` / `ReleaseOutbox`：lease 领取，跨连接互斥由 IMMEDIATE 事务串行化保证；`OutboxPump` 提供 at-least-once 发布循环。
- `LoadOrchestrationInput`：在只读事务快照中装配 Feature / Workflow / Plan / Task / Execution / Interaction。
- `CreateOrchestrationTurn` / `ClaimOrchestrationTurns` / `CompleteOrchestrationTurn`：持久化决策轮次，使用 lease 领取（跨连接互斥由串行化事务保证）；进程崩溃后可在 lease 到期后重新领取同一 Turn。每个 Workflow 同时最多一个 pending / running Turn。
- `BeginAction` / `CompleteAction` / `ReleaseAction`：以 Workflow + IdempotencyKey 持久化 Action 执行状态、RequestHash、lease 和 Response；重复 Action 可复用完成结果，冲突 payload 会被拒绝，过期 lease 可重新领取。
- Dispatch Action 使用稳定 IdempotencyKey 派生 Execution ID；重复 Action 读取已有 Execution，不会再调用 Runtime.Start。Plan Revision 与 Interaction 同样按 Action / Interaction IdempotencyKey 去重。
- `ClaimWorkflowActions` 与 `CompleteOrchestrationTurn`：Turn 完成和 Action 入队同事务，避免“决策已完成但进程在执行 Action 前崩溃”的丢失窗口；Action Queue 另有 Lease 续租和失败死信。
- `daemon/internal/app/workflow_service.go`：通过 `app.WithWorkflowService` 注入 daemon 生命周期，启动时从 `DatabasePath` 经 `workflow.OpenSQLite` 自行打开数据库并执行 Ping / Migration，运行 Outbox Pump、Orchestration Worker、Runtime Event Processor，并可注入 HTTP Listener / Authenticator / Authorizer；Stop 时关闭连接池，Start 失败路径会释放已打开的连接。

`WorkflowServiceOptions` 需要注入 `DatabasePath`（SQLite 文件路径）、唯一 WorkerID（不提供时由进程生成）、RuntimeRegistry、可选 AgentCatalog、Authenticator / Authorizer 与 HTTP Listener。RuntimeRegistry 中的 Adapter 会自动接收 RuntimeEventHandler。默认 DecisionEngine 为 BasicRuleDecisionEngine；默认 ActionHandler 为 DefaultWorkflowActionHandler。
- `RecoverableExecutions`：daemon 重启后扫描非终态 Execution，交由 Runtime Adapter 对账。

SQL schema 位于 `ai-dispatch/workflow/migrations/sqlite/001_workflow.sql`（合并版初始 schema：领域与事件表、持久化 Action Queue、Runtime Event Receipt 去重、Interaction / Feature / Turn 幂等键、Execution Recovery Lease 列）。核心表包括 Feature、Workflow、Task、Execution、Interaction、PlanRevision、OrchestrationTurn、WorkflowEvent、Outbox、Idempotency、Action Queue 和 Runtime Event Receipt。

调用方必须提供存在的数据库文件路径（不存在时由驱动创建），并在启动时调用 `Migrate`。跨连接并发语义由专项测试覆盖（`sqlite_concurrency_test.go`：双连接 Outbox 领取互斥、Recovery Lease 独占与公平退避、Workflow 版本 CAS 冲突、事务回滚）。

## 5. 状态与事件原子性

以下状态变更不允许拆成独立写入：

| 命令 | 同一事务中的写入 |
|---|---|
| Create Feature / Workflow | Feature + Workflow + Revision 1 + 初始 Tasks + 两条事件 + Outbox |
| Revise Plan | 新 PlanRevision + Workflow.current_plan_revision / version + `workflow.plan_revised` + Outbox |
| Transition Workflow | Workflow.status / version + WorkflowEvent + Outbox |
| Transition Task | Task.status / version + WorkflowEvent + Outbox |
| Create Execution | Execution + Task.current_execution_id / status / version + WorkflowEvent + Outbox |
| Transition Execution | Execution.status / version / timestamps + WorkflowEvent + Outbox |

Execution 失败不会自动将 Task 标记为 Failed。被移出 Plan 的 Task ID 不允许在后续 Revision 中复用；历史 Task 行保留，但当前 Orchestrator 只接收当前 Plan 中的 Task。是否重试、换 Agent、换 Runtime 或终止 Task，由 FailurePolicy 与 Orchestrator 决定。

## 6. Outbox 与事件投递

WorkflowEvent 是持久化业务事实；Outbox 是待投递队列。二者在同一个事务中写入。

- Publisher 通过 `ClaimOutbox` 领取带 lease 的事件。
- 多个 Publisher（跨连接）不会同时领取同一条未过期记录；互斥由 `BEGIN IMMEDIATE` 串行化保证。
- Publisher 崩溃后 lease 到期，其他进程可重新领取。
- 投递成功后调用 `MarkOutboxPublished`；失败则 `ReleaseOutbox`，之后重试。
- 语义是 at-least-once，不承诺 exactly-once；接收方必须按 Event ID 幂等。
- 不同 Publisher 的外部投递完成顺序可能不同。需要严格顺序的消费者必须按 Workflow Sequence 缓冲 / 去重；SSE 回放始终按 Sequence 排序。

SSE 不依赖内存 subscriber channel 保存事件。客户端提供 `Last-Event-ID` 对应的 Sequence，服务端从 `EventsAfter` 回放，再进入实时通知 / 轮询路径。

## 7. 进程恢复

daemon 启动后至少执行：

1. 检查数据库连通性并执行 schema migration；
2. 扫描 `RecoverableExecutions`；
3. 对每个 RuntimeHandle 调用 Runtime Adapter 的 inspect / resume / reconcile 能力；
4. 对 `starting` / `start_unknown` 状态执行启动结果对账，避免超时后重复启动；
5. 通过 lease 重新领取 pending / 已过期 running OrchestrationTurn；
6. 启动 Outbox Publisher；
7. REST / SSE 查询始终以数据库快照和持久化事件为准；Action Queue 通过 Lease 重新领取未完成动作。
8. Runtime Event Receipt 去重后再推进 Execution，不能因 Runtime 重发回调重复追加业务事件。

恢复策略：支持 Resume 的 Runtime 恢复原 Execution；不支持 Resume 的 Runtime 由 Retry Policy 决定是否创建新 Execution。不得覆盖旧 Execution 历史。

## 8. 旧 Task Store / EventLog 的边界

现有 `task.Store` 与 `task.EventLog` 是两个独立 JSONL 文件，各自持有 mutex 并分别追加记录。它们适合旧 Task 快照和 task-scoped 输出历史，但不能保证以下操作原子完成：

- 更新 Workflow 与 Feature；
- 更新多个 Task / Execution；
- 追加 PlanRevision；
- 追加 WorkflowEvent / Outbox；
- 更新幂等键与 OrchestrationTurn。

因此新 Workflow 核心不能通过依次调用这两个 Store 来模拟跨文件事务，也不能把“两个 append 都成功”当成崩溃一致性保证。旧 Store 继续由兼容层使用，迁移应通过显式 Adapter / Importer 完成。

## 9. 尚未完成的集成项

- `workflow:` 配置段（enabled / socket / database）与 `dispatch/api.sock` HTTP listener 已接入 daemon CLI 壳（`registerWorkflowService` 配置驱动形态，0600 socket + 本地认证）；Runtime Adapter 与 Dispatch Worker 的接入、端到端 daemon 冒烟仍待完成；
- Workflow Runtime Adapter（ACP Worker 形态已有，HTTP / Local Runtime Adapter 未完成）；
- Webhook Outbox Publisher 与 SSRF 防护；
- 旧 JSONL Task / EventLog 的显式迁移工具。

这些工作不应通过在领域包中偷偷引入全局 DB 连接来完成；应由 daemon composition root 组装。

## 10. 暂不解决的问题

- 跨多个 Workflow 的原子事务；
- 分布式 Saga；
- 多租户分片与归档；
- Event sourcing 全量重建所有实体。

当前以事务性聚合快照 + append-only PlanRevision / WorkflowEvent + transactional Outbox 为目标。
