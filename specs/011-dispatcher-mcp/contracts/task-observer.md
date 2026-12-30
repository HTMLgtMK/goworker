# Task Observer ACP v1

> **Superseded**: This contract assumes standalone task ownership and is not implemented. Read-only task detail/trace remains available only for Feature-owned tasks under [spec 012](../../012-feature-orchestrator/spec.md).

## Surface

对 Web/VS Code 的 dispatcher observer 增加 `x-goworker/task-observer` v1 能力，在已授权的 dispatcher ACP 连接上使用。保留同一条 ACP worker 上下行协议、同一份任务 EventLog；不把这个扩展放到外部标准 ACP 定义里。

| Direction / method | Contract |
| --- | --- |
| Host → dispatcher `x-goworker/task/attach` | `{sessionId, taskId, traceEpoch, afterSeq}`。`sessionId` 是本连接的 observer session，不是聊天/worker session。先验证连接 grant 和任务；响应 `{subscriptionId, traceEpoch, earliestSeq, latestSeq, executionState, integrity}`。宿主先安装 handler；订阅 ID 路由隔离，快照之后的事件可暂存在 host 并按序消费。 |
| Dispatcher → host `x-goworker/task/event` | `{subscriptionId, taskId, traceEpoch, seq, time, kind, payload}`。`acp_update` 的 payload 为持久化的原生 `session/update` body；每条任务 seq 单调且唯一，reset 不伪造旧 seq。MCP `read_task_events` 返回同形事件 item（无 subscriptionId）。 |
| Dispatcher → host `x-goworker/task/observerState` | `{subscriptionId, state, latestSeq, integrity, reason?}`；`caught_up`, `execution_finished`, `gap`, `closed`。`execution_finished` 只在已回放到执行结束的持久状态后发；观察连接可以保留到任务终态/主动 detach，继续收审核状态。`closed`、网络断开不等于执行完成。 |
| Dispatcher ↔ host `session/request_permission` | 只发给 operator observer：保留 ACP 原始请求与响应类型，扩展包含 taskId、稳定 permissionId、expiresAt。到期、撤销、其他窗口已决定时推脱敏 `permission_state`，清掉悬挂弹窗。仅认服务器当前允许的选项；不发 `allow_always` 给新入口。 |
| Host → dispatcher `x-goworker/task/detach` | `{subscriptionId}` 幂等。关闭观察者 session/连接也释放订阅、pending RPC 和权限路由，不取消任务。取消任务仅走单独的 operator 命令。 |

## Initial load, recovery and pagination

- `get_task` 的 `trace` 返回 `{epoch,earliest_seq,latest_seq,integrity,execution_finished}`。初次打开读 snapshot，在 `latest_seq` 处取一页尾部历史（`before_seq = latest_seq + 1`，空任务从 0），随即 attach `afterSeq = latest_seq`；服务端以单一读/订阅边界 catch up snapshot 之后已经发生的事件，再进入 live。可交错接收，host 按 seq 消费。
- 向上加载用最早已渲染的 seq 向前取页；向后恢复用**最后连续消费的 seq**，不是最大看到的 seq。载荷缺项/协议新类型保留可展开的可见事件或标记损坏。不因 UI 消费慢或翻页锁拖住 worker；超限断开观察并保留合法 cursor。
- 若 epoch 变、游标跑到有效区间外、确认了日志缺口，返回明确的 `trace_reset_required`/`gap`；View 显示「历史不完整」并按当前可用边界重载，不把未知前缀标成完整。事件 durable 后允许重新读；权限票据不做历史补发，只有未过期且仍在 broker 中的 live 请求可重投。
- 新 code/general worker 权限在有明确 `deny` 时直接拒绝；其余进入 task-scoped broker，等待获授权操作者（包括晚到或重连的观察者），直到实际超时。先通过 server 仲裁的有效答复赢；关单个页面/无权限应答不等同于用户拒绝，满期限无人答才拒绝。进程关闭/重启立即使旧请求无效，不自动重做需确认的动作。兼容模式的旧 worker 权限策略不暗改。
- 历史和 live 共用 `packages/core/src/views/taskTrace.ts` 处理原生 update；分页拼接不能破坏跨页 tool call/update 的合并。共享 trace reducer 以 `{taskId,epoch,seq}` 去重并对同一 ACP `toolCallId` 合并到同一条目，若先看到 update、后补历史，重建索引而不是新增一条伪调用。聊天的既有 trace 映射不分叉。
