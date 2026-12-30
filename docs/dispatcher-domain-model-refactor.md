# Goworker Dispatcher 领域模型重构总体规划

## 1. 重构目标

将当前 Dispatcher 中混合的 Task 状态、Execution 状态及 Review / Approval 等交互状态拆分为独立领域模型，建立清晰的生命周期、职责边界和持久化关系。

### 核心设计原则

1. Task、Execution、Interaction 是三个独立领域对象，各自拥有独立生命周期；Feature 是位于它们之上的交付编排聚合。
2. Task 表达工作是否完成，不表达 Agent 当前是否正在运行。
3. Execution 表达一次 Agent 执行过程的运行状态。
4. Interaction 表达执行过程中等待外部参与的交互请求。
5. Dispatcher 不感知具体交互类型，只处理统一的 Suspend / Resume 语义。
6. Agent Runtime 不直接管理 Task 生命周期。
7. 所有关键状态变化必须持久化，并通过统一事件机制对外发布。
8. REST + SSE 是 Goworker 的对外主协议，ACP 和其他 Runtime 协议只负责接入执行能力。**备注：领域模型重构第一阶段仍沿用 ACP 对外接口（catalog / session update / action 路由），REST + SSE 作为已确定的目标形态在后续阶段接入，本文的 REST / SSE 设计完整保留，不因第一阶段走 ACP 而删除或替换。**
9. Task 之上存在 Feature 编排层：Feature 表达一个交付目标及其中任务的依赖关系，负责依赖调度、交付（merge / cleanup）与收尾；Feature 不替代、不侵入 Task / Execution / Interaction 的生命周期。
10. Review 是编排流程中的一个可选节点，不是任务状态：流程里是否包含 review 节点由 feature manifest 声明（FeatureTask 的 `review` 字段）；节点存在时执行成功后创建 REVIEW Interaction 并挂起，不存在时直接进入交付。

## 2. 总体架构

```text
Goworker Server
│
├── API Layer
│   ├── ACP Adapter（第一阶段对外接口：catalog / session update / action 路由）
│   ├── REST API（已确定的目标形态，后续阶段接入）
│   └── SSE Event Stream（已确定的目标形态，后续阶段接入）
│
├── Application Layer
│   ├── Feature Application Service
│   ├── Task Application Service
│   ├── Execution Application Service
│   └── Interaction Application Service
│
├── Domain Layer
│   │
│   ├── Feature Domain
│   │   ├── Feature
│   │   ├── FeatureTask（manifest 定义）
│   │   └── FeatureFinalize（收尾记录）
│   │
│   ├── Task Domain
│   │   ├── Task
│   │   ├── TaskStatus
│   │   └── TaskLifecycle
│   │
│   ├── Execution Domain
│   │   ├── Execution
│   │   ├── ExecutionStatus
│   │   ├── ExecutionContext
│   │   └── ExecutionLifecycle
│   │
│   ├── Interaction Domain
│   │   ├── Interaction
│   │   ├── InteractionType
│   │   ├── InteractionStatus
│   │   └── InteractionManager
│   │
│   └── Dispatcher
│       ├── FeatureOrchestrator（DAG 调度 / 可选 review 节点 / 交付 / 收尾）
│       ├── DispatchScheduler
│       ├── DispatchCoordinator
│       └── ExecutionOrchestrator
│
├── Runtime Layer
│   ├── Agent Runtime Interface
│   ├── ACP Runtime Adapter
│   ├── Native Agent Runtime
│   └── Other Runtime Adapters
│
├── Infrastructure Layer
│   ├── Feature Repository
│   ├── Task Repository
│   ├── Execution Repository
│   ├── Interaction Repository
│   ├── Event Store / Event Publisher
│   └── Execution Recovery
│
└── External Clients
    ├── Android Client
    ├── Web Client
    ├── VS Code Client
    └── External Agent Clients
```

## 3. 核心领域模型

### 3.1 Task：工作单元

Task 表示用户交付给 Agent 的一项工作。

```kotlin
enum class TaskStatus {
    CREATED,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    CANCELLED,
}

data class Task(
    val id: String,
    val sessionId: String,
    val title: String,
    val input: JsonObject,
    val status: TaskStatus,
    val currentExecutionId: String?,
    val result: JsonObject?,
    val error: JsonObject?,
    val createdAt: Instant,
    val updatedAt: Instant,
    val completedAt: Instant?,
)
```

职责：

- 管理任务创建、排队、启动、完成、失败和取消。
- 维护 Task 与 Session 的关联。
- 维护当前 Execution 的引用。
- 保存最终结果。
- 提供任务历史及状态查询。

不负责：

- Agent 内部执行步骤。
- 工具调用状态。
- Approval / Review 状态。
- Agent Runtime 的挂起与恢复。

### 3.2 Execution：执行单元

一次 Execution 表示 Agent 为完成某个 Task 而产生的一次执行过程。

```kotlin
enum class ExecutionStatus {
    CREATED,
    RUNNING,
    SUSPENDED,
    COMPLETED,
    FAILED,
    CANCELLED,
}

data class Execution(
    val id: String,
    val taskId: String,
    val sequence: Int,
    val status: ExecutionStatus,
    val runtimeType: String,
    val runtimeSessionId: String?,
    val contextId: String?,
    val startedAt: Instant?,
    val completedAt: Instant?,
    val error: JsonObject?,
)
```

职责：

- 管理一次执行的启动、运行、挂起、恢复和终止。
- 关联具体 Agent Runtime。
- 管理执行上下文及恢复信息。
- 记录执行历史。
- 为失败重试创建新的 Execution。

重要约束：

- 一个 Task 可以拥有多个 Execution。
- 一个 Execution 只能属于一个 Task。
- 一次 Execution 恢复时继续使用原 Execution ID。
- 重试应创建新的 Execution，而不是复用已经终止的 Execution。
- Execution 的挂起不意味着 Task 进入终态。

### 3.3 Interaction：协作交互单元

Interaction 表示 Agent 执行过程中需要 Human 或其他外部参与者处理的请求。

```kotlin
enum class InteractionType {
    APPROVAL,
    REVIEW,
    USER_INPUT,
    SELECTION,
}

enum class InteractionStatus {
    PENDING,
    RESOLVED,
    REJECTED,
    EXPIRED,
    CANCELLED,
}

data class Interaction(
    val id: String,
    val taskId: String,
    val executionId: String,
    val type: InteractionType,
    val status: InteractionStatus,
    val requestedBy: String,
    val assignee: String?,
    val payload: JsonObject,
    val response: JsonObject?,
    val createdAt: Instant,
    val resolvedAt: Instant?,
)
```

职责：

- 创建交互请求。
- 持久化交互内容。
- 管理响应和状态变化。
- 处理超时、取消及重复响应。
- 在交互完成后通知 Execution 恢复。

第一阶段支持：

| 类型 | 用途 |
|---|---|
| APPROVAL | 工具调用、文件修改等操作审批 |
| REVIEW | 人工审核代码、内容或执行结果 |
| USER_INPUT | Agent 请求用户补充信息 |
| SELECTION | Agent 请求用户从候选项中选择 |

交互类型不应直接扩展 TaskStatus 或 ExecutionStatus。

自动化 Reviewer Agent 属于正常 Agent 执行流程，不属于 Human Interaction。

### 3.4 Feature：交付编排单元

Feature 表示一个交付目标，聚合一组带依赖关系的 Task。Feature 属于编排层，坐在 Task 之上；Task / Execution / Interaction 三个领域对象不感知 Feature。

```kotlin
data class Feature(
    val id: String,                    // feat_<16hex>
    val title: String,
    val source: String?,               // spec 路径 / manifest 来源
    val manifestFingerprint: String,   // 归一化 manifest 的 SHA-256（幂等键）
    val requestKey: String?,
    val createdBy: String?,
    val taskKeys: List<String>,        // manifest 声明顺序
    val taskMap: Map<String, String>,  // taskKey -> taskId
    val manifest: List<FeatureTask>,   // 不可变导入定义（恢复与审计依据）
    val importState: ImportState,      // IMPORTING | COMPLETE
    val finalize: FeatureFinalize?,
    val createdAt: Instant,
    val updatedAt: Instant,
)

data class FeatureTask(
    val key: String,                   // T001
    val title: String,
    val prompt: String,
    val worker: String?,
    val kind: TaskKind,                // CODE | GENERAL
    val repo: String?,
    val dependsOn: List<String>,       // 同 feature 内上游 key
    val review: Boolean = true,        // 该任务的编排流程是否包含 review 节点（manifest 声明，导入时定死）
)

data class FeatureFinalize(
    val actor: String?,
    val status: FinalizeStatus,        // DONE | CLOSED_PARTIAL
    val aggregateStat: String?,
    val cleaned: Boolean,
    val pendingCleanup: List<String>,
    val at: Instant,
)

enum class ImportState { IMPORTING, COMPLETE }
enum class FinalizeStatus { DONE, CLOSED_PARTIAL }
```

职责：

- 维护 manifest 定义、子任务归属（`feature_id + task_key` 唯一定位）与幂等导入。
- 为依赖调度提供输入：就绪 / 阻塞判定、共享 `max_parallel` 槽位。
- 承载收尾记录：聚合 diff、终态判定（含非 COMPLETED 子任务 → CLOSED_PARTIAL）、清理结果与重试。
- 在 FeatureTask 上声明流程是否包含 review 节点（`review: true`）。注意：review 只是编排流程中的一个节点，不是领域对象，也不是任务状态；节点是否存在由这个声明决定（见 5.3）。

不负责：

- 任务执行、挂起与恢复（Execution / Runtime）。
- 交互响应处理（Interaction Manager）。
- 合并与清理的具体实现（FeatureOrchestrator 的交付节点，见 5.3）。
- 将审批 / 审查状态写入 TaskStatus。

Feature 子任务在 Task 上的扩展（additive 字段，不进入 TaskStatus）：

| 字段 | 说明 |
|---|---|
| `featureId` | 所属 Feature |
| `taskKey` | feature 内任务键 |
| `dependsOn` | 上游 taskKey 列表 |
| `blockedReason` | 仅 QUEUED 且依赖未满足时有值 |
| `diffStat` | code 任务交付前的 diff 摘要 |

当前任务创建入口是 Feature manifest 导入（不支持独立任务提交）；存量散任务记录不迁移、不重写、不参与 Feature 调度与恢复。

## 4. 生命周期

### 4.1 Task Lifecycle

```text
CREATED
   │
   ▼
QUEUED
   │
   ▼
RUNNING
   │
   ├──────────► COMPLETED
   │
   ├──────────► FAILED
   │
   └──────────► CANCELLED
```

Task 只有在最终结果确定后才进入终态。

执行失败不一定导致 Task 失败。例如允许重试时，Task 可以继续保持 RUNNING。

### 4.2 Execution Lifecycle

```text
CREATED
   │
   ▼
RUNNING ◄──────────┐
   │               │
   ▼               │
SUSPENDED ─────────┘
   │
   ├──────────► COMPLETED
   ├──────────► FAILED
   └──────────► CANCELLED
```

说明：

- RUNNING：Runtime 正在执行。
- SUSPENDED：执行被挂起，等待外部条件。
- COMPLETED：本次执行成功结束。
- FAILED：本次执行失败。
- CANCELLED：本次执行被取消。

### 4.3 Interaction Lifecycle

```text
PENDING
   │
   ├──────────► RESOLVED
   ├──────────► REJECTED
   ├──────────► EXPIRED
   └──────────► CANCELLED
```

Interaction 的终态不直接决定 Task 的终态。

例如：

- 用户拒绝某个工具调用：Agent 可以选择其他方案。
- Review 不通过：Agent 可以根据反馈修改。
- 用户拒绝整个任务：由上层业务策略决定是否取消 Task。

### 4.4 Feature 生命周期与派生投影

Feature 不落独立状态枚举；状态是从子任务、Execution、Interaction 读时计算的确定性投影（与 `displayStatus` 同性质）。唯一落盘的 feature 级终态是 `finalize`。

| 投影状态 | 条件 |
|---|---|
| pending | 没有运行中子任务，也没有待处理 REVIEW |
| running | 存在 RUNNING 子任务 |
| review（可选） | 存在 PENDING 的 REVIEW Interaction；只有流程带 review 节点的 feature 才会出现 |
| awaiting_finalize | 全部子任务终态且未 finalize |
| done / closed_partial | 已 finalize；存在非 COMPLETED 子任务时为 closed_partial |

规则：

- 下游就绪 = 全部上游 Task `COMPLETED`（review 节点 RESOLVED 且交付完成之后），不是 worker 执行结束，也不是 REVIEW Interaction 创建时。
- 上游非 COMPLETED 终态（FAILED / CANCELLED）→ 下游保持 QUEUED 并派生 `blockedReason`；操作者二选一（均需确认 + 审计）：级联取消 / 移除依赖。
- Feature 完成当且仅当全部子任务 COMPLETED 且已 finalize；含失败 / 取消子任务的 feature 永不显示为完成。
- Feature 场景下 REVIEW rejected 默认为任务终态：Task → FAILED（`error.code = REVIEW_REJECTED`），下游按上游非 COMPLETED 处理。这是业务策略，不是 Interaction 状态机的推论；后续要支持「退回修改」时为其创建新 Execution，不改 Interaction 模型。

## 5. Dispatcher 职责调整

Dispatcher 不再承担所有业务状态管理，而是成为 Execution 的调度与协调中心。

### 5.1 DispatchOutcome

Runtime 返回统一执行结果：

```kotlin
sealed interface DispatchOutcome {

    data class Continue(
        val executionId: String,
    ) : DispatchOutcome

    data class Suspend(
        val interaction: InteractionRequest,
    ) : DispatchOutcome

    data class Complete(
        val result: ExecutionResult,
    ) : DispatchOutcome

    data class Fail(
        val error: ExecutionError,
    ) : DispatchOutcome
}
```

Dispatcher 根据结果执行不同操作：

| Runtime 结果 | Dispatcher 行为 |
|---|---|
| Continue | 继续调度 |
| Suspend | 创建 Interaction，挂起 Execution |
| Complete | 完成 Execution，并推进 Task 生命周期 |
| Fail | 结束当前 Execution，判断是否重试或终止 Task |

### 5.2 Dispatcher 主流程

```text
Create Task
    │
    ▼
Queue Task
    │
    ▼
Create Execution
    │
    ▼
Start Runtime
    │
    ▼
Receive DispatchOutcome
    │
    ├── Continue
    │      └── Continue Execution
    │
    ├── Suspend
    │      ├── Persist Interaction
    │      ├── Suspend Execution
    │      └── Wait for Response
    │
    ├── Complete
    │      ├── Complete Execution
    │      └── Complete Task
    │
    └── Fail
           ├── Fail Execution
           ├── Evaluate Retry Policy
           └── Retry or Fail Task
```

### 5.3 Feature 编排流程（orchestrator 节点）

Feature 编排由 FeatureOrchestrator 承担：每个子任务是一条由若干节点组成的执行流程，review 与交付都是流程中的节点，不是任务状态。

```text
ready（上游全部 COMPLETED）
   │
   ▼
dispatch → Execution：RUNNING
   │
   ▼
执行成功（产物已收集：commits / diffstat）
   │
   ├── 流程含 review 节点 ──► 创建 REVIEW Interaction
   │                          Execution → SUSPENDED，等待 Resolve / Reject
   │                          Resolve → 交付节点
   │                          Reject  → Task FAILED（REVIEW_REJECTED）
   │
   └── 流程不含 review 节点 ─► 直接进入交付节点
                              │
                              ▼
                         交付节点：code 任务 ff merge → 清理 worktree / 分支
                              │
                              ▼
                         Task → COMPLETED（解锁下游）
```

约定：

- review 节点是否存在于流程：由 FeatureTask.review 声明（manifest 字段，默认 true 保持存量行为）。review 不是领域对象，不存在什么 review policy 实体。
- 交付路径唯一：人工 Resolve 与无 review 节点的自动交付必须调用同一个交付动作（ff merge → 清理 → Task COMPLETED），共享同一把状态迁移锁。无 review 节点时并行 code 任务可能同时完成，合并必须串行。
- 自动交付失败（ff 冲突 / 分叉 / worktree 异常）：不静默失败、不丢弃产物 —— 不进入 COMPLETED，转为创建 REVIEW Interaction 交给人工处理（payload 带失败原因），下游保持阻塞。
- 合并不是 TaskStatus：不设 merging 状态，merge 只是交付节点里的动作。
- 调度：事件驱动的 tick —— 交互完成、执行终态、取消、导入完成、启动恢复 → 重算就绪集 → 取 min(就绪, 剩余槽位) 派发，恰好一次；与散任务共享 max_parallel。
- 重启恢复：不重派已派任务、不漏派就绪任务、不给非 COMPLETED 任务错误解锁；Pending Interaction 恢复后可继续响应。
- 审计：feature 创建（含指纹）、交互 Resolve / Reject、人工交付、自动交付、级联、移除依赖、收尾与终态判定全部落审计（actor + reason code）。

## 6. Interaction 与 Runtime 的集成

需要建立统一的执行挂起和恢复接口，避免 Interaction Manager 直接依赖某一种 Runtime。

建议定义：

```kotlin
interface AgentRuntime {

    suspend fun start(
        request: ExecutionRequest,
    ): RuntimeExecutionResult

    suspend fun resume(
        request: ExecutionResumeRequest,
    ): RuntimeExecutionResult

    suspend fun cancel(
        executionId: String,
    )
}
```

Runtime 的具体实现负责：

- 保存或恢复 Agent 执行上下文。
- 将 Interaction 响应交还给 Agent。
- 继续执行后续步骤。

Interaction Manager 负责：

- 创建 Interaction。
- 保存用户响应。
- 通知 Execution Coordinator 恢复执行。

两者通过 Application Service 协作，不互相持有具体实现依赖。

注意：如果某种 Runtime 不支持原生暂停与恢复，需要通过持久化上下文、重新构建对话输入等方式适配。不能假设所有 Runtime 都能保存原生调用栈。

### 第一阶段 ACP 对接说明

- 第一阶段对外接口走 ACP：catalog 查询（`--console/features`、`--console/feature`、`--console/feature-diff`）+ action 路由（`feature_id + task_key + action`）+ session update；REST / SSE 设计保留在 9、10 节，后续阶段接入。
- 现有 ACP `session/request_permission` 回调（工具审批）在新模型中收敛为 APPROVAL Interaction：持久化、幂等响应、可恢复；过渡期内回调路由视为 ACP Runtime Adapter 的内部实现，不对领域层暴露第二种审批状态。
- Feature 子任务的 REVIEW Interaction 由 FeatureOrchestrator 创建，Runtime 不感知。

## 7. 持久化设计

第一阶段采用四个独立 Repository：

```kotlin
interface FeatureRepository {
    suspend fun get(id: String): Feature?
    suspend fun findByFingerprint(fingerprint: String): Feature?
    suspend fun list(): List<Feature>
    suspend fun save(feature: Feature)
}

interface TaskRepository {
    suspend fun get(id: String): Task?
    suspend fun save(task: Task)
}

interface ExecutionRepository {
    suspend fun get(id: String): Execution?
    suspend fun findByTask(taskId: String): List<Execution>
    suspend fun save(execution: Execution)
}

interface InteractionRepository {
    suspend fun get(id: String): Interaction?
    suspend fun findPendingByTask(taskId: String): List<Interaction>
    suspend fun findPendingByExecution(executionId: String): List<Interaction>
    suspend fun save(interaction: Interaction)
}
```

持久化约束：

1. Interaction 必须独立持久化，不能只保存在 Agent 内存调用栈中。
2. Execution 必须持久化恢复所需的 Runtime 信息。
3. Task 必须持久化当前 Execution 引用。
4. Interaction 响应必须具备幂等性。
5. 同一个 Interaction 只能被成功处理一次。
6. 状态变更和对应领域事件需要保持一致，优先采用事务 Outbox 或等价机制。
7. 需要记录状态版本，避免并发更新覆盖。
8. Feature / FeatureTask 定义与 FeatureFinalize 落独立持久化（沿用现有 JSONL 单写宿主与文件布局），Task 上只保留 additive 归属字段；存量散任务记录不迁移、不重写、不参与调度与恢复。
9. 导入幂等：同 fingerprint 或 requestKey 返回同一 Feature；同 requestKey 不同指纹 → conflict；校验失败整单拒绝、不部分落盘（定位首个错误）。
10. 清理失败记入 `finalize.pendingCleanup`，收尾可重试（只补清理，不重算 diff）；终态判定不可逆。

推荐关联关系：

```text
Feature   1 ───── N Task
Task      1 ───── N Execution
Execution 1 ───── N Interaction
```

第一阶段不实现复杂 Event Sourcing。使用当前状态持久化 + 领域事件记录即可。

## 8. 多 Interaction 与并发策略

不能将 Execution 设计成只有一个 pendingReview 字段。

建议允许一个 Execution 关联多个 Interaction，但第一阶段采用保守策略：

- 同一 Execution 默认只允许一个阻塞性 Interaction 处于 PENDING。
- 已有 PENDING Interaction 时，不再启动新的阻塞性 Interaction。
- 已有 Interaction 全部处理后，才允许恢复 Execution。
- 同一 Execution 的多个 Interaction 并发处理暂不开放。
- 未来再扩展 Interaction Group、依赖关系和并行审批。

这样既保留了模型扩展能力，也避免第一阶段引入复杂的并发恢复问题。

## 9. REST API 设计

> 备注：领域模型重构第一阶段对外仍走 ACP：Feature / 任务查询用 catalog prompt（`--console/features`、`--console/feature`、`--console/feature-diff`），动作走 ACP action 路由（`feature_id + task_key + action`，等价于本文的 Interaction resolve / reject 与任务取消），状态同步走现有 session update。本节 REST 设计是已确定的目标形态，后续阶段接入，届时再决定与 ACP 的并存或替代关系。

REST 是对外统一的业务接口，不直接暴露底层 Runtime 的实现细节。

### Feature

```http
POST   /api/features/import          # manifest 导入（预览 / 幂等键）
GET    /api/features
GET    /api/features/{featureId}
POST   /api/features/{featureId}/finalize
POST   /api/features/{featureId}/tasks/{taskKey}/cascade
POST   /api/features/{featureId}/tasks/{taskKey}/detach
```

### Task

```http
POST   /api/tasks
GET    /api/tasks/{taskId}
GET    /api/tasks
POST   /api/tasks/{taskId}/cancel
```

### Execution

```http
GET    /api/tasks/{taskId}/executions
GET    /api/executions/{executionId}
POST   /api/executions/{executionId}/retry
```

### Interaction

```http
GET    /api/tasks/{taskId}/interactions
GET    /api/interactions/{interactionId}
POST   /api/interactions/{interactionId}/resolve
POST   /api/interactions/{interactionId}/reject
```

Interaction 响应需要携带幂等请求标识，服务端必须校验 Interaction 当前仍为 PENDING。

### Task 查询结果

```json
{
  "id": "task_001",
  "status": "RUNNING",
  "currentExecutionId": "execution_002",
  "displayStatus": "WAITING_FOR_APPROVAL",
  "pendingInteractions": [
    {
      "id": "interaction_001",
      "type": "APPROVAL",
      "status": "PENDING"
    }
  ]
}
```

`displayStatus` 是服务端根据 Task、Execution 和 Interaction 状态计算的展示属性，不是独立领域状态。

## 10. SSE 事件设计

统一由领域事件转换为对外事件：第一阶段经 ACP session update 发布，后续阶段由 SSE 传输（载荷结构保持一致）。

第一阶段事件：

```text
feature.created
feature.updated
feature.finalized

task.created
task.queued
task.started
task.updated
task.completed
task.failed
task.cancelled

execution.created
execution.started
execution.suspended
execution.resumed
execution.completed
execution.failed
execution.cancelled

interaction.created
interaction.resolved
interaction.rejected
interaction.expired
interaction.cancelled
```

事件示例：

```json
{
  "id": "event_001",
  "type": "interaction.created",
  "timestamp": "2026-12-30T10:00:00Z",
  "taskId": "task_001",
  "executionId": "execution_001",
  "data": {
    "interactionId": "interaction_001",
    "interactionType": "APPROVAL"
  }
}
```

要求：

- 事件必须携带 Task、Execution 关联 ID。
- 支持 Last-Event-ID 断线重连。
- 客户端不能依赖事件顺序之外的隐式状态推断，应能通过 REST 重新获取完整状态。
- 事件发布失败不能影响已经提交的领域状态。

## 11. 客户端状态展示

Android / Web 不应该再维护一套与服务端不一致的任务状态机。

服务端提供：

- Task 状态。
- 当前 Execution 状态。
- Pending Interactions。
- Display Status。

客户端只负责展示。

建议 UI 展示状态：

| Task / Execution / Interaction | UI 展示 |
|---|---|
| RUNNING + RUNNING | 执行中 |
| RUNNING + SUSPENDED + APPROVAL | 等待审批 |
| RUNNING + SUSPENDED + REVIEW | 等待审核 |
| RUNNING + SUSPENDED + USER_INPUT | 等待输入 |
| RUNNING + SUSPENDED + SELECTION | 等待选择 |
| COMPLETED | 已完成 |
| FAILED | 执行失败 |
| CANCELLED | 已取消 |

未声明 review 节点的任务流程不会出现「等待审核」；客户端不假设所有任务都经过固定流程，只按服务端给出的 status / displayStatus / pendingInteractions 渲染。

Interaction 处理完成后，客户端通过事件流（第一阶段 ACP session update，后续 SSE）接收恢复事件，而不是自行修改 Task 状态。

## 12. 分阶段实施计划

### Phase 1：领域模型定义

目标：明确领域对象及其职责。

工作项：

- 新增 TaskStatus、ExecutionStatus、InteractionType、InteractionStatus。
- 定义 Task、Execution、Interaction、Feature、FeatureTask、FeatureFinalize 数据模型。
- 定义 Feature 子任务在 Task 上的 additive 归属字段（featureId / taskKey / dependsOn / blockedReason / diffStat）。
- 定义各生命周期转换规则与 Feature 派生投影。
- 定义 DispatchOutcome。
- 明确 Runtime Suspend / Resume 契约。
- FeatureTask.review 声明（流程是否包含 review 节点）。

交付物：领域模型和状态机测试。

### Phase 2：Dispatcher 重构

目标：将 Task Lifecycle 与 Execution Lifecycle 分离。

工作项：

- Task 创建与状态管理迁移到 Task Application Service。
- Execution 创建、调度、挂起、恢复迁移到 Execution Coordinator。
- Dispatcher 只负责执行调度与结果协调。
- Runtime 返回统一 DispatchOutcome。
- 建立 Execution Retry 机制。
- 处理取消与终止传播。

交付物：新的 Dispatcher 主流程。

### Phase 3：Interaction Manager

目标：建立独立的人工交互管理能力。

工作项：

- 创建 Interaction Repository。
- 实现 Interaction Manager。
- 实现创建、查询、Resolve、Reject。
- 实现幂等响应。
- 实现 Interaction 与 Execution 的关联。
- 完成挂起与恢复。
- 支持服务重启后恢复待处理 Interaction。
- 将 ACP `session/request_permission` 收敛为 APPROVAL Interaction（Runtime Adapter 内部过渡）。

交付物：独立的 Interaction 生命周期管理。

### Phase 4：Feature 编排层

目标：Feature / 依赖调度 / 可选 review 节点 / 交付 / 收尾迁入新模型。

工作项：

- Feature、FeatureTask、FeatureFinalize 模型与 Feature Repository。
- manifest 导入校验、指纹、幂等；导入时定死每个任务的 review 节点声明。
- FeatureOrchestrator：事件驱动 tick、就绪 / 阻塞、共享 max_parallel、恰好一次、重启恢复。
- 可选 review 节点：按 FeatureTask.review 决定是否创建 REVIEW Interaction 并挂起 Execution。
- 交付节点：人工 Resolve 与自动交付共用同一实现（ff merge → 清理 → COMPLETED），共享状态迁移锁；自动交付失败转为 REVIEW Interaction。
- 级联取消 / 移除依赖（确认 + 审计）、finalize（聚合 diff、done / closed_partial、清理重试）。
- ACP 侧 Feature console 投影（catalog + action 路由）与领域状态对齐。

交付物：Feature 编排在新领域模型上跑通。

### Phase 5：REST + SSE 改造（目标形态）

目标：统一对外业务接口（第一阶段先以 ACP 等价接口交付，本阶段再接入 REST + SSE）。

工作项：

- 新增 Feature / Task / Execution / Interaction REST API。
- 统一领域事件模型。
- 发布 Feature / Task / Execution / Interaction SSE 事件。
- 支持事件断线重连。
- 提供 Display Status。

交付物：完整 REST + SSE 业务接口。

### Phase 6：客户端迁移

目标：Android 和 Web 统一使用新的领域模型。

工作项：

- Task 列表和详情改造。
- Execution 历史展示。
- Interaction 处理 UI。
- 事件消费（ACP → SSE）。
- 断线恢复与状态重新同步。
- 移除客户端对旧 Review Task 状态的依赖。

交付物：统一的任务和交互体验。

### Phase 7：旧模型清理与兼容

目标：移除旧状态模型，确保 Runtime 接入不受影响。

工作项：

- 清理旧 Task 状态枚举（awaiting_review / merging / rejected 等）。
- 清理将 Review / Approval 作为 Task 状态的逻辑。
- 迁移旧数据。
- 更新 ACP Runtime Adapter。
- 验证外部 Runtime 接入。
- 补齐恢复、重试、取消及并发测试。

交付物：完成领域模型迁移。

## 13. 关键测试场景

必须覆盖：

1. Task 正常执行并完成。
2. Execution 因 Approval 挂起，审批通过后恢复。
3. Execution 因 Review 挂起，审核不通过后 Agent 继续修改（交互层通用能力；Feature 子任务默认业务策略见 4.4）。
4. 用户拒绝工具调用，但 Task 继续执行。
5. Execution 失败，Task 保持 RUNNING 并创建新 Execution 重试。
6. 用户取消 Task，当前 Execution 和 Pending Interaction 正确终止。
7. 服务重启后恢复 Pending Interaction。
8. 两个客户端同时提交同一个 Interaction 响应，只允许一个成功。
9. SSE 断线后能够恢复事件和最新状态。
10. Runtime 不支持原生 Suspend / Resume 时能够通过 Adapter 实现恢复。
11. Task 已终态后不能再创建新的有效 Execution。
12. Execution 结束后不能继续处理其未完成的 Interaction。
13. Feature manifest 导入：非法清单整单拒绝并定位首个错误；同指纹幂等；同 requestKey 不同指纹 conflict。
14. Feature DAG 调度：双上游同时完成解锁下游恰好一次；max_parallel 与散任务共享；重启恢复不漏派、不重派、不错误解锁。
15. FeatureTask.review 关闭（流程无 review 节点）：执行成功直接交付并 COMPLETED，不创建 REVIEW Interaction，下游立即解锁。
16. FeatureTask.review 开启：执行成功创建 REVIEW Interaction、Execution 挂起；Resolve 后交付并 COMPLETED；Reject 后 Task FAILED（REVIEW_REJECTED）且下游阻塞。
17. 自动交付 ff 冲突：不丢产物，转为 REVIEW Interaction 交人工，下游保持阻塞。
18. 上游非 COMPLETED 终态：下游 blockedReason 正确；级联取消 / 移除依赖均需确认 + 审计。
19. Feature finalize：聚合 diff、done / closed_partial 判定（含非 COMPLETED 子任务不得显示完成）、清理失败可重试。
20. ACP 侧 Feature console 投影与领域状态零偏差；operator 动作按 allowed_actions 授权，只读角色无动作路径。

## 14. 第一阶段明确不做的事情

避免重构范围失控，第一阶段暂不实现：

- 完整 Event Sourcing。
- 任意多个 Interaction 并发执行。
- 复杂 Interaction Group / Workflow。
- 多级审批流。
- 通用人工工作流引擎。
- 跨 Task 的 Execution 共享。
- 客户端自行管理任务状态机。
- 可编程 review 流程（多级审批 / 条件节点 / 流程 DSL）；第一阶段只有「流程是否包含 review 节点」一个声明。

这些能力可以在当前模型上逐步扩展。

## 15. 最终架构原则

```text
Feature
  = What deliverable and its task dependency graph

Task
  = What needs to be done

Execution
  = How the work is executed

Interaction
  = What external participation is required
```

最终职责：

- Feature 编排层管理交付目标、任务依赖、可选 review 节点、交付与收尾；不侵入 Task 生命周期。
- Task Lifecycle 管理任务整体生命周期。
- Execution Runtime 管理 Agent 执行生命周期。
- Interaction Manager 管理外部协作生命周期。
- Dispatcher 协调 Execution 的调度、挂起、恢复和结束。
- Runtime Adapter 屏蔽不同 Agent Runtime 的协议差异。
- REST + SSE 向客户端提供统一的业务状态和事件（目标形态；第一阶段以 ACP 对外）。

这次重构的核心不是增加几个对象，而是建立稳定、独立、可以分别演进的领域边界。