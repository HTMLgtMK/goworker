# Workflow Engine — Persistence & Transaction Boundaries

## 1. 核心约束

Workflow 的持久化不是若干独立 Repository 各自写文件。一次 Application Command 必须拥有一个明确的 Unit of Work（UoW），所有领域写入都参与同一个事务，禁止 Domain Repository 在内部提前 commit。

当前阶段先定义事务契约，不预设 SQLite、BoltDB 或 JSONL 为最终生产实现。

## 2. 事务范围

当前 UoW 按单个 Workflow 作用域执行：

```text
Application Command
  └── WorkflowUnitOfWork.WithinWorkflowTransaction(workflowID)
        ├── consistent read (Workflow / Plan / Task versions)
        ├── validate domain transition
        ├── write aggregate changes
        ├── append immutable PlanRevision / OrchestrationTurn
        ├── append WorkflowEvent / Outbox records
        └── commit once
```

一个事务必须满足：

- callback 返回错误时，不提交任何写入；
- durable commit 失败时，不对调用方报告成功；
- 状态、PlanRevision 和对应 WorkflowEvent 同时提交或同时不可见；
- 事务内读取的 Plan 与 Task 状态来自同一一致性快照；
- Workflow Revision / Entity Version 使用 CAS，冲突时整个事务失败；
- WorkflowEvent 的 Sequence 在同一 Workflow 内单调递增，Event ID 唯一；
- 事件发布发生在 commit 之后，不能在事务尚未提交时向 SSE / Webhook 推送。

## 3. 当前代码契约

`workflow.WorkflowUnitOfWork` 是 Application Service 使用的事务入口。`WorkflowTx` 是事务内部操作接口，不暴露 Commit，由 UoW 统一提交。

当前 `PlanService.ApplyChange` 已在一个 UoW 内完成：

1. 读取当前 PlanRevision 与 Task 状态版本；
2. 校验 Plan Change；
3. CAS 检查 Plan Revision 和受影响 Task Version；
4. 追加新的不可变 PlanRevision 并推进当前 Revision；
5. 追加 `workflow.plan_revised` WorkflowEvent；
6. 由 UoW 一次性提交。

PlanRevision 对应的事件 ID 使用 `plan-revision:{workflowID}:{revision}`，使同一 revision 的事件标识稳定且可去重。WorkflowEvent Sequence 由持久化实现分配，不由调用方预先猜测。

## 4. 旧 Task Store / EventLog 的边界

现有 `task.Store` 与 `task.EventLog` 是两个独立 JSONL 文件，各自持有 mutex 并分别追加记录。它们适合旧 Task 快照和 task-scoped 输出历史，但不能保证以下操作原子完成：

- 更新 Workflow 与 Feature；
- 更新多个 Task / Execution；
- 追加 PlanRevision；
- 追加 WorkflowEvent / Outbox；
- 更新幂等键与 OrchestrationTurn。

因此新 Workflow 核心不能通过依次调用这两个 Store 来模拟跨文件事务，也不能把“两个 append 都成功”当成崩溃一致性保证。旧 Store 继续由兼容层使用，迁移应通过显式 Adapter / Importer 完成。

## 5. 持久化实现的选择条件

最终实现需要先确认部署形态：

- 若 Goworker 是单机、单进程或同一主机多进程，SQLite 事务可作为优先候选；需验证驱动、WAL、busy timeout、备份与文件锁行为。
- 若多个节点需要同时写同一 Workflow 数据，不能依赖共享文件系统上的 SQLite/JSONL 锁；应采用具备事务与并发控制能力的服务端数据库。
- 若坚持纯文件实现，必须设计单一 journal / WAL、事务边界、校验和、恢复截断、写入同步、进程锁和崩溃注入测试；多个 JSONL 文件不是等价替代。

在部署模型确认前，不引入新的数据库依赖，也不把内存 UoW 测试实现误认为生产持久化。

## 6. 进程恢复

生产 Repository 至少要能在重启后恢复：

- Feature / Workflow / Task / Execution / Interaction 当前状态及 Version；
- 当前 PlanRevision 与完整不可变 Revision 历史；
- OrchestrationTurn 与 Action 幂等记录；
- WorkflowEvent 序列及尚未发布的 Outbox；
- Execution 与 RuntimeHandle 的关联，用于启动结果对账和 Resume。

Outbox Publisher 必须采用 at-least-once 投递语义，消费者按 Event ID 去重。SSE 通过持久化 Sequence / Event ID 回放，不依赖内存 subscriber channel 保存事件。

## 7. 暂不解决的问题

- 跨多个 Workflow 的原子事务；
- 分布式 Saga；
- 多租户分片与归档；
- Event sourcing 全量重建所有实体。

这些能力只有在具体业务需要时再引入，当前以事务性聚合快照 + append-only 历史 / 事件为目标。
