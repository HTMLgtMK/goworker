# Workflow Engine — Events, Results & API

## 1. 三类消息边界

### RuntimeEvent（Runtime -> Goworker）

Runtime 技术事件，携带 Runtime 来源、WorkflowID、TaskID、ExecutionID、RuntimeEventID 和载荷。Runtime Event Receipt 按 Workflow / Execution / RuntimeEventID 去重。Runtime Event 不直接作为外部 API 契约。

### WorkflowEvent（Goworker -> 外部）

稳定业务事件，例如 `feature.created`、`workflow.created`、`workflow.started`、`workflow.plan_revised`、`execution.completed`、`task.completed`、`interaction.required`、`interaction.resolved`。事件带 Workflow 内单调 Sequence、Event ID、Correlation / Causation ID。

### Outbox

WorkflowEvent 与业务状态在同一事务中提交；Publisher 使用 Lease + `FOR UPDATE SKIP LOCKED`，语义为 at-least-once。OrchestrationEventRouter 将关键业务事件转换为持久化 OrchestrationTurn。

## 2. 结果层级

- `ExecutionResult`：单次 Runtime 尝试的摘要、结构化输出、Artifacts、Usage 和起止时间。
- `TaskResult`：任务交付结果与验收状态。
- `WorkflowResult`：当前 Workflow 的 TaskResult 汇总。
- `FeatureResult`：Feature 关联 Workflow Run 汇总。

`BuildWorkflowResult` / `BuildFeatureResult` 是只读投影；Runtime Completed 仅能使 Execution 成功，不自动完成 Task。

## 3. REST API

当前实现位于 `ai-dispatch/workflow/httpapi`，所有路由以 `/v1` 开头：

- Feature：创建（支持 `Idempotency-Key`，同 Key 不同请求体返回冲突）、读取、读取结果。
- Workflow：读取、读取结果、Plan Revision 历史、修改 Plan、Board。
- Task：列表与详情。
- Execution：列表与详情。
- Interaction：列表、详情、创建、解决。
- Events：SSE 流。

HTTP API 构造时必须注入 Authenticator 和 Authorizer。未提供身份认证或授权实现时拒绝创建 API Server，不存在默认放行模式。

## 4. SSE 回放

`GET /v1/workflows/{workflowID}/events` 接受 `Last-Event-ID`（Workflow Sequence）或 `?after=` 游标；服务端从 PostgreSQL EventsAfter 回放后继续轮询，并发送 Keep-Alive。断线后可从最后收到的 Sequence 继续。状态快照通过 Workflow / Board / Result 查询接口获取。

SSE 不是消息队列。客户端不能仅靠内存连接接收事件；持久化 Event Log 是唯一回放来源。

## 5. Requester 与结果接收

默认异步：创建请求返回 Feature / Workflow ID；调用方通过 Query / SSE 观察结果。Wait 只是请求层等待持久化状态，断开连接不取消 Workflow。

Webhook 尚未实现。未来 Webhook 必须有签名、Delivery ID、幂等、重试、死信、重放和 SSRF 防护。

## 6. 尚未实现

- Webhook Publisher。
- 完整 OpenAPI 文档、分页与过滤。
- Workflow / Feature Cancel API 和活动 Runtime 批量取消语义。
- 完整的 API 权限集成测试和 HTTP Listener 默认配置。
