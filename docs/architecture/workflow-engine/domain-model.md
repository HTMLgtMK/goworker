# Workflow Engine — Domain Model

## 1. 聚合关系

```text
Feature (目标)
  └── Workflow Run (一次执行过程)
        ├── Plan Revision 1..N
        ├── Task 1..N
        │     └── Execution 0..N
        ├── Interaction 0..N
        ├── OrchestrationTurn 0..N
        └── WorkflowResult
```

Feature 可以拥有多个 Workflow Run，例如重新执行、按新方案重试或用户要求重新完成目标。Workflow 是一次可恢复、可审计的执行实例。

## 2. Feature

Feature 表达调用方提出的长期目标，不直接持有 Runtime Session，也不直接执行 Task。

核心字段：

- `ID`, `Title`, `Description`
- `Requester`：创建者身份与结果接收上下文
- `WorkflowIDs` / 当前 Workflow 标识
- `CompletionPolicy`
- `CreatedAt`, `UpdatedAt`, `Version`

Feature 状态由其 Workflow 结果和 CompletionPolicy 推导，不允许 API 任意设置状态。

## 3. Workflow

Workflow 表达 Feature 的一次执行过程，是 Orchestrator 的决策边界。

核心字段：

- `ID`, `FeatureID`
- `Status`
- `CurrentPlanRevision`
- `OrchestratorConfig`
- `Requester` / correlation context
- `CreatedAt`, `UpdatedAt`, `Version`

Workflow 状态建议：`Created`, `Active`, `Waiting`, `Completed`, `Failed`, `Cancelled`。`Waiting` 表示等待外部事件、资源或 Interaction，不等于失败。

## 4. WorkflowPlan 与 PlanRevision

WorkflowPlan 描述 Task 集合、依赖 DAG、完成策略和失败策略。每次有效修改都创建不可变的 PlanRevision 快照：

- `Revision` 单调递增。
- `ParentRevision` 指向前一版本。
- `Tasks` 与 `Dependencies` 是该版本的完整计划快照。
- `ChangeSet` 记录新增、删除、修改 Task / Dependency 的原因。
- `CreatedByTurnID` 关联产生修改的 OrchestrationTurn。

动态修改规则：

1. 新增 Task：校验 ID 唯一、引用合法、依赖存在且 DAG 无环。
2. 删除 Task：仅允许删除未开始且无不可移除引用的 Task；已开始或已有 Execution 的 Task 不物理删除，改为取消/弃用并保留历史。
3. 修改依赖：不能让已完成任务的历史执行事实失效；不能形成环；不能把正在执行的 Task 改成依赖自身或其后继。
4. 运行中的计划修改采用乐观并发控制：提交时必须带 `ExpectedRevision`，不匹配则冲突并要求重新观察。
5. 每次修改都记录 Actor、Reason、前后 Revision 与时间。

## 5. Task

Task 是可独立分派、执行、交付和验收的工作单元。Task 不绑定具体 Agent、Runtime 或 ACP Session。

核心字段：

- `ID`, `WorkflowID`, `Title`, `Description`
- `Requirements`：Capabilities、Constraints、PreferredAgents / PreferredRuntimes
- `Status`
- `CurrentExecutionID`
- `Result`, `Failure`
- `Version`, timestamps

Task 核心状态保持精简：`Pending`, `InProgress`, `Completed`, `Failed`, `Cancelled`。Ready、Blocked、Dispatched、InReview 等是 Board Projection，不是 Task Domain Status。

一个 Task 可有多个历史 Execution，但同一时刻原则上只有一个活动 Execution。Task 的失败由 Orchestrator 根据 Retry / Failure Policy 决定是否终结。

## 6. Execution

Execution 是 Task 的一次执行尝试，不等于 Agent 或 Agent Session。

建议状态：`Created`, `Starting`, `Running`, `Suspended`, `Succeeded`, `Failed`, `Cancelled`。`StartUnknown` 可作为启动阶段的显式不确定状态，处理远端已接收请求但本地超时的情况。

Execution 保存：

- `ID`, `TaskID`, `Sequence`
- 选中的 Agent / Runtime 标识及配置快照
- `RuntimeHandle`：Goworker ExecutionID、ExternalID、ExternalSessionID
- `Status`, `Result`, `Failure`
- 时间、版本与幂等元数据

Resume 恢复同一 Execution；Retry 创建新的 Execution，并保留旧尝试。Runtime 不支持 Resume 时，由策略决定创建新 Execution。

## 7. Interaction

Interaction 统一表示需要外部主体参与的阻塞交互：

- `Approval`
- `Review`
- `UserInput`
- `Selection`

Interaction 有自己的状态与生命周期，例如 `Pending`, `Resolved`, `Expired`, `Cancelled`。Task 不增加 `InReview` 状态；Board 根据 Pending Interaction 投影为 Blocked / In Review。

Agent Runtime 内部权限审批与业务 Interaction 不必合并为同一实体，但可以复用 Approval Broker 的请求路由、策略、超时和审计能力。

## 8. Result 分层

- `ExecutionResult`：一次执行尝试的摘要、结构化输出、Artifacts、Usage、时间和 Runtime 元数据。
- `TaskResult`：Task 的交付结果、验收结果、Artifacts 与完成摘要。
- `WorkflowResult`：一次 Workflow 的终态、Task 结果汇总、产物索引、失败信息和摘要。
- `FeatureResult`：Feature 维度的总体结果，可汇总多个 Workflow Run。

Runtime 返回成功只代表 Execution 成功，不自动代表 Task / Workflow / Feature 已完成。交付与验收由 Orchestrator 根据策略安排。

## 9. Dispatch 与 Delivery

Dispatch 是分派决策，不等于 Execution。它负责能力匹配、Agent / Runtime 选择、资源限制和启动协调。分派失败与执行失败分别建模。

Delivery 第一阶段作为 Application Service 处理产物收集、校验、提交或合并等动作；复杂后再引入独立 DeliveryAttempt。Delivery Failure 与 Execution Failure 分开分类。

## 10. Board Projection

Board 是只读 Read Model，根据 Workflow、Task、Execution、Interaction 和 Dispatch 状态推导展示状态。它不作为领域状态写入来源。
