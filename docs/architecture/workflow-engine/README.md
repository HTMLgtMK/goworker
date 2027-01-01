# Goworker Workflow Engine

> 状态：Architecture baseline + incremental implementation / 重构实施依据
> 范围：Goworker Dispatcher 与多 Agent Workflow 能力重构

## 1. 定位

Goworker 是 **Agent-agnostic Workflow Engine**。它负责持久化工作目标、规划与推进工作、协调多个 Agent/Runtime、处理人工交互，并向调用方反馈业务结果。

整体由三部分组成：

- **Workflow Domain**：表达 Feature、Workflow、Task、Execution、Interaction 和 Result。
- **Orchestration Engine**：根据事件和持久化上下文进行 Observe → Decide → Act，推进 Workflow。
- **Runtime Integration Layer**：通过统一 Runtime 接口接入 ACP、HTTP、Local 等 Agent Runtime。

对外主协议为 **REST + SSE**。ACP 保留为一种 Runtime 接入协议，不再定义 Goworker 的 Workflow 领域语义。

## 2. 设计原则

1. Feature 表达用户/调用方的目标；Workflow 表达一次目标执行过程；Task 表达可独立分派的工作单元；Execution 表达 Task 的一次执行尝试。
2. 一个 Task 可以有多个历史 Execution，但原则上同一时刻最多一个活动 Execution。
3. Execution 失败不自动等于 Task 失败。Retry / Failure Policy 与 Orchestrator 决定后续动作。
4. Task 创建时声明能力要求和偏好；最终 Agent 与 Runtime 在 Dispatch 阶段选择。
5. Runtime Adapter 不直接修改 Task、Feature 或 Workflow，只产生统一 RuntimeEvent。
6. Execution 完成后由 Orchestrator 重新观察 Workflow，并决定下一步；Execution Service 只负责 Execution 生命周期和结果持久化。
7. Orchestrator 可以动态修改 Workflow Plan，包括新增、删除 Task 和调整依赖；所有变更必须形成新的 Plan Revision，并通过 DAG 与运行态合法性校验。
8. Interaction 是独立领域对象。Review、Approval、UserInput、Selection 都是 Interaction 类型，不是 Task 状态。
9. Board 是 Feature / Workflow / Task / Execution / Interaction 的只读投影，不维护独立业务状态。
10. 外部业务事件与 Runtime 技术事件分离；对外事件持久化，SSE 支持断线重连和回放。
11. 一个 Application Command 通过 Workflow Unit of Work 原子提交状态、PlanRevision 与 WorkflowEvent；Domain Repository 不得自行 commit。
12. Workflow 存储面向 daemon 内多 Worker 并发与同机多进程访问；生产实现采用 SQLite（单连接 + `BEGIN IMMEDIATE` 串行化）、CAS、事务性 Outbox 和持久化事件回放。

## 3. 当前实现状态

领域模型、SQLite UoW / Outbox、Runtime 契约、ACP Adapter、Basic Rule Orchestrator、Action Queue、Interaction、REST + SSE 与 Board 投影已有代码基础。daemon 通过 `app.WithWorkflowService` 提供可注入的生命周期组合入口。

仍未达到生产完成：`workflow:` 配置段与 `dispatch/api.sock` listener 已接入 daemon；Runtime Adapter 与 Dispatch Worker 的接入、HTTP / Local Runtime、Webhook、旧 JSONL Importer 和旧 Dispatcher 灰度迁移尚未完成。详见 [实施计划](./implementation-plan.md)。

## 4. 文档导航

- [领域模型](./domain-model.md)：实体、关系、状态边界与结果模型。
- [Orchestration](./orchestration.md)：Orchestrator Loop、决策契约、Plan Revision、Turn 与 Action 执行。
- [Runtime 集成](./runtime-integration.md)：Agent / Runtime Registry、Adapter、RuntimeHandle 与恢复策略。
- [事件与结果](./event-and-result.md)：RuntimeEvent、WorkflowEvent、Result、REST + SSE 与 Webhook。
- [持久化与事务](./persistence-and-transactions.md)：Unit of Work、原子提交、旧 JSONL Store 边界与恢复要求。
- [实施计划](./implementation-plan.md)：阶段、依赖、验收标准与迁移策略。

## 5. 目标架构

```text
REST + SSE API
      |
Application / Command & Query Services
      |
Workflow Domain <----> Durable Workflow Event Log / Outbox
      |
Orchestration Engine
  Observer -> Context Builder -> Orchestrator -> Action Executor
      |
Dispatch / Execution Services
      |
Runtime Registry -> Runtime Adapter (ACP / HTTP / Local)
      |
External Agents / Agent Runtimes
```

Runtime 事件进入 Execution Service；Execution 状态与结果提交后产生内部领域事件，唤醒 Orchestrator。Orchestrator 输出 WorkflowAction，经 Application / Domain Service 执行。状态变更产生 WorkflowEvent，供 REST 查询、SSE 和可选 Webhook 使用。

## 6. 非目标与边界

- 不要求 Orchestrator 必须由 LLM 实现。Rule-based、LLM-based、Hybrid 都是可替换策略。
- 不把 ACP Session 等同于 Workflow、Task 或 Execution。
- 不把 Agent 内部工具权限审批与业务 Review 混为一谈；二者可复用 Approval Broker 能力，但生命周期和业务语义分开。
- 不在第一阶段引入通用 BPMN/工作流 DSL。WorkflowPlan 先采用受控的 Go 领域结构与版本化快照。
- 不把 SSE 视为可靠消息队列；可靠性由持久化事件日志、游标和回放保证。
