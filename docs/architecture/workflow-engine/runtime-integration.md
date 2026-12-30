# Workflow Engine — Runtime Integration

## 1. Agent 与 Runtime 分离

- **Agent Definition**：Agent 的身份、能力、模型、标签、偏好与可用性。
- **Runtime Definition**：连接方式、协议、端点、启动配置、认证引用与运行能力。
- **Runtime Adapter**：把具体协议转换成 Goworker 统一 Runtime 接口与 RuntimeEvent。

Agent 可以由 ACP、HTTP、Local 或未来其他 Runtime 承载；同一 Runtime 也可以承载多个 Agent。不能把 Agent 名称硬编码成 Runtime 类型。

## 2. Runtime 接口草案

```go
type AgentRuntime interface {
    Start(ctx context.Context, req ExecutionRequest) (RuntimeHandle, error)
    Resume(ctx context.Context, handle RuntimeHandle, req ResumeRequest) error
    Cancel(ctx context.Context, handle RuntimeHandle) error
    GetStatus(ctx context.Context, handle RuntimeHandle) (RuntimeStatus, error)
}
```

Runtime 能力通过 Capability 声明，例如 `Resume`, `Cancel`, `StreamEvents`, `WebhookEvents`, `QueryStatus`。调用前必须检查能力；不支持 Resume 时由 Retry Policy 决定新建 Execution。

## 3. RuntimeHandle

```go
type RuntimeHandle struct {
    ExecutionID       string // Goworker 内部 ID
    RuntimeID         string
    ExternalID        string // Runtime 侧执行标识
    ExternalSessionID string // 可选协议会话标识
}
```

RuntimeHandle 与 Agent / Runtime 配置快照一并保存在 Execution，保证历史执行可追踪、可恢复。

## 4. RuntimeEvent

所有 Runtime 输出转换为统一事件：

```go
type RuntimeEvent struct {
    ID          string
    ExecutionID string
    ExternalID  string
    Sequence    int64
    Type        RuntimeEventType
    Timestamp   time.Time
    Payload     json.RawMessage
}
```

事件类型包括 Started、Progress、Output、InteractionRequested、Completed、Failed、Cancelled。事件处理必须校验来源与 Execution 关联，支持去重、序列处理和乱序容忍。

Runtime Adapter 只负责协议转换和事件提交，不直接修改 Task / Workflow。

## 5. 启动不确定性与幂等

外部 Runtime Start 超时并不代表远端没有接收请求。Start 请求必须携带稳定的 IdempotencyKey；若 Runtime 支持按 key 查询，应进行对账。否则 Execution 进入可恢复的不确定启动状态，由策略决定等待、查询或人工介入，不能盲目重复启动。

## 6. 初始 Adapter

- ACP Runtime：通过 ACP Client 驱动外部 Agent，处理 session/update、permission、stop reason 与 session/load。
- HTTP Runtime：以 HTTP 请求启动 / 恢复 / 取消，并通过 Webhook 或轮询接收事件。
- Local Runtime：管理本地进程或本地 Agent 实现。

Goworker 内部 Agent 也是 Runtime 接入的一种实现，不享有特殊领域地位。
