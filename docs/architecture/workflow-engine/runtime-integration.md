# Workflow Engine — Runtime Integration

## 1. Agent 与 Runtime 分离

- **Agent**：身份、能力、偏好和可用性。
- **Runtime**：协议、连接、端点、启动方式和运行能力。
- **Runtime Adapter**：把 ACP / HTTP / Local 协议转换为统一 AgentRuntime 和 RuntimeEvent。

TaskSpec 声明 RequiredCapabilities、PreferredAgents、PreferredRuntimes 和 WorkingDirectory。最终 Agent / Runtime 在 Dispatch 时解析，选择结果快照写入 Execution。

## 2. 当前 AgentRuntime 契约

核心类型位于 `ai-dispatch/workflow/runtime.go`：

```go
type AgentRuntime interface {
    ID() string
    Capabilities() []string
    Start(context.Context, RuntimeStartRequest) (RuntimeStartResult, error)
    Resume(context.Context, Execution, RuntimeHandle) (RuntimeStartResult, error)
    Cancel(context.Context, Execution, RuntimeHandle) error
    Inspect(context.Context, Execution, RuntimeHandle) (RuntimeInspection, error)
}
```

支持 `RuntimeStartAcknowledger` 的 Adapter 可以将实际 Prompt 延迟到 ExecutionRunning 与 RuntimeHandle 已经提交之后，避免极快 Runtime 回调先于启动确认写入。

`RuntimeRegistry` 负责 Runtime 注册和能力选择；`AgentCatalog` 负责 Agent 选择。`DispatchConstraints` 支持偏好上次 Agent / Runtime，以及 Retry 时排除上次 Agent / Runtime。

## 3. RuntimeHandle 与 Execution Snapshot

```go
type RuntimeHandle struct {
    ExecutionID       string
    RuntimeID         string
    ExternalID        string
    ExternalSessionID string
}
```

Execution 同时保存 AgentSnapshot、RuntimeSnapshot、RuntimeHandle。当前 ACP Adapter 使用 RuntimeSnapshot 保存 Prompt 与 WorkingDirectory，以便 session/load 后恢复原执行上下文。

## 4. ACP Adapter

实现位于 `ai-dispatch/workflow/adapters/acp`：

- 使用现有 `ai-acp.Client` 和 `dispatch.StartWorker` 启动外部 ACP Worker。
- Initialize 后创建 Session；持久化 RuntimeHandle 后再启动 Prompt。
- Resume 使用 session/load，并在 ExecutionRunning 提交后恢复 Prompt。
- SessionUpdate 转换为 RuntimeEvent Progress。
- Prompt 成功转换为 Completed；传输中断时记录 outcome_unknown，不直接判定为 Failed，避免重复执行。
- Permission 使用注入策略；未提供策略时沿用 ACP Client 的 deny-by-default 行为。
- Cancel / Inspect / Close 管理子进程与 Session。

当前 Adapter 的 Inspect 对远端 Session 存在但执行状态无法确定的情况返回 OutcomeUnknown。对于 Running Execution，不会因此盲目重新 Prompt；对于明确 Suspended 的 Execution，允许按 Resume 策略恢复。

## 5. RuntimeEvent

RuntimeEvent 带有 RuntimeEventID、WorkflowID、TaskID、ExecutionID、类型、时间、结果/失败与协议载荷。`RuntimeEventProcessor` 调用 Repository，在一个数据库事务中完成：

1. 插入 Runtime Event Receipt（重复事件忽略）；
2. 更新 Execution 状态、Version、Result / Failure / RuntimeHandle；
3. 追加 WorkflowEvent 与 Outbox。

Runtime Adapter 不直接修改 Task / Workflow。Execution 成功或失败后由 Orchestrator 决定 Task 是否完成、重试或失败。

## 6. 启动不确定性与恢复

- Runtime Start 前先持久化 ExecutionCreated / ExecutionStarting。
- RuntimeHandle 与 ExecutionRunning 原子提交后，才启动支持 `RuntimeStartAcknowledger` 的 Adapter 的实际 Prompt。
- Start 超时或连接中断不等于远端未执行；不确定时保留 Execution，不自动创建新 Execution。
- daemon 启动后扫描 RecoverableExecutions，并调用 Runtime Inspect。
- 支持 Resume 的 Runtime 恢复原 Execution；不支持 Resume 时交由 FailurePolicy 决定是否新建 Execution。

## 7. 尚未实现

- HTTP Runtime Adapter。
- Local Runtime Adapter。
- AgentCatalog 的持久化配置 / 动态健康与负载信息。
- ACP Worker 与真实数据库之间的多进程崩溃集成测试。
