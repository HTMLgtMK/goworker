# Workflow Engine — Orchestration

## 1. 职责

Orchestrator 是 Workflow 的决策引擎，负责在每个可观察事件之后判断下一步行动。它不直接访问 Store，不绕过 Domain / Application Service 修改实体。

核心循环：

```text
Observe -> Decide -> Act -> Wait for Events -> Observe ...
```

- **Observe**：读取 Workflow Snapshot、当前 Plan Revision、Task / Execution / Interaction 状态和触发事件。
- **Decide**：结合目标、策略、预算、并发约束和上下文生成 WorkflowDecision。
- **Act**：将决策转为 WorkflowAction，经 ActionExecutor 调用领域命令。
- **Wait**：无可执行动作时等待 Runtime、用户、Webhook、定时器或系统事件。

## 2. Orchestrator 不是 Agent Runtime

Orchestrator 不要求使用 LLM。实现可包括：

- `RuleBasedOrchestrator`：确定性规则与状态策略。
- `LLMOrchestrator`：基于目标和上下文动态规划。
- `HybridOrchestrator`：规则处理确定性约束，LLM 处理任务拆解与复杂决策。

LLM 只能提出决策；ActionExecutor 与 Domain Service 必须重新校验权限、状态、版本、DAG 和资源限制。

## 3. 契约草案

```go
type Orchestrator interface {
    Decide(ctx context.Context, input OrchestrationInput) (OrchestrationDecision, error)
}

type OrchestrationDecision struct {
    Actions       []WorkflowAction
    Reason        string // 可审计的决策摘要，不保存模型内部思维链
    PolicyVersion string
}
```

`OrchestrationInput` 至少包含 Workflow Snapshot、Plan Revision、Task / Execution / Interaction Snapshot、触发事件与策略上下文。

`WorkflowAction` 初始动作集合：

- `ChangePlan`：通过 `PlanChangeSet` 新增 / 更新 / 删除 Task，新增 / 删除依赖。
- `DispatchTask`
- `RetryExecution`, `ResumeExecution`
- `CompleteTask`, `FailTask`
- `RequestInteraction`
- `DeliverArtifact`
- `CompleteWorkflow`, `FailWorkflow`
- `Wait`

每个 Action 必须包含唯一 ID 和 IdempotencyKey。`ValidateDecision` 负责校验 Action envelope；权限、当前状态、并发和资源限制由对应 Command Handler 再次校验。

一个 Decision 可以包含多个可并行执行的 Action。Action 执行器需要处理依赖顺序、原子边界和部分失败，不应把任意 Action 数组视为一个无条件事务。

## 4. 动态 Plan 修改

Orchestrator 可以根据执行结果动态增删 Task、调整依赖。修改不是原地覆盖，而是创建新的 PlanRevision。

Plan 更新流程：

1. Orchestrator 在 Revision N 的上下文中产生 PlanChangeSet。
2. PlanService 读取同一一致性快照中的 Plan 与 Task 状态。
3. PlanValidator 校验 Task 引用、DAG 无环和运行态约束。
4. Repository 原子比较 Plan Revision 与受影响 Task Version，提交 Revision N+1。
5. 发布 `workflow.plan_revised`，后续决策观察新版本。

删除前置 Task 时，如果其下游依赖 Task 已经开始，必须拒绝修改；不能通过删除依赖边改变正在执行 Task 的既定前置条件。对受影响 Task 的版本也必须做 CAS，避免读取后状态变化造成竞态。

并发冲突时不得静默覆盖；Orchestrator 必须重新 Observe 后再决策。

已启动 Task / Execution 是历史事实。删除此类 Task 必须采用 Cancel / Supersede / Obsolete 语义，保留 Execution、Result、Event 和审计记录。不能通过新 Plan 抹掉旧执行。

## 5. OrchestrationTurn

每次决策轮次使用持久化 `OrchestrationTurn` 记录：

- `ID`, `WorkflowID`, `Revision`
- `TriggerEventID`
- `Status`：`Pending`, `Running`, `Completed`, `Failed`
- 观察到的 Workflow Version 与 Plan Revision
- Decision 摘要与 Action 列表
- Policy / Orchestrator 版本、时间与错误

同一触发事件应通过唯一约束或幂等键避免重复创建有效决策轮次。Turn 失败可恢复；Action 需要独立幂等键，避免进程崩溃恢复后重复启动 Runtime 或重复创建 Task。

## 6. 执行与恢复

- Workflow Revision 用于计划并发控制；Workflow Version 用于聚合状态并发控制，两者语义不同。
- 事件可能重复、乱序或并发到达；先持久化事件，再由 Orchestration Scheduler 合并/串行化同一 Workflow 的决策轮次。
- 不要求每个高频进度事件都触发 LLM 决策。Progress 事件可聚合、节流；生命周期与 Interaction 事件应及时触发。
- Workflow 级 Interaction 才能将 Workflow 置为 `Waiting`；Task 级 Interaction 只阻塞对应 Task。`InteractionRequired` 仍触发一次新 Turn，使其他就绪 Task 可以继续运行。Required Task 的待处理 Interaction 阻止 Workflow 完成；Optional Task 的待处理 Interaction 不阻止完成。
- Workflow 进入 Completed / Failed / Cancelled 前，必须在持有 Workflow 行锁的事务内重新检查 Active Execution；Completed 还要重新检查 Required Task、InProgress Task 和待处理 Interaction，不能依赖事务外的预检查。
- 达到最大轮次、Token / Cost / Time Budget 或安全策略限制时，转入 Waiting 或 Require Human，不允许无限循环。
- Action 的外部副作用采用幂等键和可对账状态；尤其处理 HTTP Start 超时但远端可能已接收的情况。

## 7. 完成判定

Orchestrator 负责依据 CompletionPolicy 判断是否结束 Workflow。CompletionPolicy 可表达 required / optional Task、允许失败、条件分支和动态新增 Task；不能简单假设所有 Task 都必须成功。

## 8. 当前代码实现

当前代码位于 `ai-dispatch/workflow`：

- `DecisionEngine`：可替换决策接口。
- `BasicRuleDecisionEngine`：确定性基线策略，支持 Workflow 启动、依赖就绪分派、最大并发、Execution Retry（同 Agent / 其他 Agent / 其他 Runtime）、成功后的 Review、Task / Workflow 完成与失败。
- `OrchestrationEventRouter`：将 WorkflowCreated、WorkflowStarted、ExecutionCompleted / Failed / Cancelled、TaskCompleted / Failed / Cancelled、InteractionRequired / Resolved、PlanRevised 等关键事件转换为 Turn。
- `OrchestrationWorker`：多进程领取 Turn、Lease 续租、调用 DecisionEngine、校验 Decision、持久化 Decision。
- `WorkflowActionExecutor`：Action IdempotencyKey + RequestHash；执行委托给 `WorkflowActionHandler`。
- `workflow_action_queue`：Turn 完成时与 Decision 同事务写入 Action；多个 Worker 通过 Lease + `SKIP LOCKED` 领取；Turn 和 Action 长操作支持 Lease 续租；失败重试并在达到上限后进入死信。
- BasicRule 的 Dispatch / Retry / Review / Complete 使用跨 Turn 稳定的 Action IdempotencyKey；Dispatch IdempotencyKey 派生稳定 Execution ID，避免 Action 重放创建第二个 Execution。安全跳过的 Action 会释放 Idempotency Lease 而不是记录为 Completed，后续 Turn 可以在前置条件满足后重试同一逻辑动作。Plan Revision 和 Interaction 也使用事务内幂等检查。
- `DefaultWorkflowActionHandler`：调用 PlanService、ExecutionCoordinator、Task Outcome Repository、Interaction Repository 和 Artifact Delivery 接口。

Action Queue 的存在是必要的：不能仅仅在 `CompleteOrchestrationTurn` 返回后由当前进程直接执行 Action，否则进程在提交 Turn 后、执行 Action 前崩溃会丢失决策动作。

## 9. 当前基线策略的限制

`BasicRuleDecisionEngine` 是可运行的确定性基础策略，不是最终产品级 Planner。它尚未实现 LLM / Hybrid 规划、预算与最大轮次、动态任务拆解、复杂分支、Action 死信管理 API，以及失败后自动重新观察的高级策略。DecisionEngine 可替换，但不能绕过 Action Handler 和 Domain Service 的校验。

OrchestrationTurn 的瞬时输入读取或 DecisionEngine 错误会保留 Running 状态并在 Lease 过期后重新领取；无效 Decision 与不可恢复的输入缺失会记录为 Failed。长期运行的 Action 同时续租 Queue Lease 与 Action Idempotency Lease。Turn 的最大重试次数、死信管理 API 与人工恢复入口仍需补齐。
