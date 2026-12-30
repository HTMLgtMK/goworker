# Workflow Engine — Events, Results & API

## 1. 三类消息边界

### RuntimeEvent（Runtime -> Goworker）

技术事件，包含 ExecutionID、ExternalID、Sequence、Runtime 来源和协议载荷。用于更新 Execution 与记录运行过程，不直接对外暴露为业务契约。

### Domain Event（领域内部）

由合法领域状态变更产生，例如 `execution.succeeded`, `task.completed`, `interaction.resolved`, `workflow.plan.updated`。用于唤醒 Orchestrator、更新投影和触发后续应用流程。

### WorkflowEvent（Goworker -> 外部）

稳定业务事件，表达 Feature / Workflow / Task / Interaction 的业务变化。示例：

- `feature.created`, `feature.completed`, `feature.failed`
- `workflow.started`, `workflow.waiting`, `workflow.completed`
- `workflow.plan.updated`
- `task.started`, `task.progress`, `task.completed`, `task.failed`
- `interaction.required`, `interaction.resolved`

外部默认订阅业务层事件；Execution 详细事件作为调试 / Observer 能力单独授权。

## 2. 结果层级

- `ExecutionResult`：单次 Runtime 尝试的摘要、结构化输出、Artifacts、Usage、起止时间。
- `TaskResult`：交付物、验收状态、产物清单和任务总结。
- `WorkflowResult`：Workflow 终态、Task 结果汇总、Artifacts、失败原因与摘要。
- `FeatureResult`：Feature 的总体结果与关联 Workflow Run 汇总。

Runtime 的 `Completed` 仅能使 Execution 成功；Task / Workflow / Feature 是否完成由 Orchestrator 和对应策略判定。

## 3. 可靠事件发布

状态写入与 WorkflowEvent 发布不能依赖两个独立、非原子的操作。采用 Transactional Outbox 或同等可靠机制：领域状态变更和待发布事件在同一持久化事务 / 原子提交边界内写入；Publisher 异步分发并记录投递状态。

SSE 不是消息队列。必须持久化事件 ID、支持 `Last-Event-ID` 回放，并提供查询快照作为断线恢复兜底。

## 4. Requester 与结果接收

创建者不一定是 Agent，也不一定是实际执行者。统一保存 `WorkflowRequester` / `Principal` 上下文：主体 ID / 类型、CorrelationID、默认事件偏好和可选回调引用。

默认异步：创建请求返回 Feature / Workflow ID，调用方可查询和订阅最终结果。若创建者需要依赖子任务结果继续自身编排，应等待或订阅；若只是委派并行工作，可立即返回并继续其他工作。

可选交付方式：

- Async + SSE / Query（默认）
- Wait：仅是 HTTP 请求层等待持久化终态；请求断开不取消 Workflow，超时返回 Accepted + ID。
- Callback：可选 Webhook，必须有签名、认证、幂等 Delivery ID、重试退避、失败重放和 SSRF 防护；不接受未经校验的任意 URL。

## 5. REST + SSE API 草案

- `POST /features`：创建目标并启动 Workflow。
- `GET /features/{feature_id}`：查询 Feature 与当前 Workflow 摘要。
- `GET /features/{feature_id}/result`：查询 FeatureResult。
- `GET /workflows/{workflow_id}`：查询 Workflow / Plan Revision。
- `GET /workflows/{workflow_id}/events`：SSE 事件流，支持 Last-Event-ID。
- `GET /tasks/{task_id}`：查询 Task / TaskResult。
- `GET /executions/{execution_id}`：查询 Execution / ExecutionResult。
- `POST /workflows/{workflow_id}/cancel`：取消 Workflow。
- `POST /interactions/{interaction_id}/resolve`：提交 Interaction 响应。

具体路径与版本策略在 API 阶段定稿；以上是领域能力边界，不代表所有端点必须一次实现。

## 6. 安全与权限

所有查询、订阅、取消、Interaction 响应和回调配置都必须按 Principal / Resource 做授权。SSE 订阅不得因为拿到 ID 就自动获得访问权。Webhook 需要目标注册或严格 allowlist / SSRF guard。
