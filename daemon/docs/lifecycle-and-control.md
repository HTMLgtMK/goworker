# daemon 会话生命周期与控制面

本文按当前 `daemon/internal/plugins/agent`、`daemon/internal/agentcontrol` 与 ACP handler 的实现说明宿主职责。Agent 执行内核及事件语义见 [`ai-runtime/docs/runs-and-events.md`](../../ai-runtime/docs/runs-and-events.md)，持久化见 [`ai-runtime/docs/persistence.md`](../../ai-runtime/docs/persistence.md)，客户端 wire contract 见 [`mobile/PROTOCOL.md`](../mobile/PROTOCOL.md)。

## 会话身份与连接绑定

持久化模式下，逻辑 SessionID 是跨连接定位会话的稳定身份；runtime 是宿主当前挂载的执行实例。`AgentPlugin` 通过 `SessionManager` 注册多个 runtime，路由时先解析当前便利 runtime，再查 manager 注册表。无持久化模式的 current 会话可使用宿主内部身份，不应把它当成跨进程稳定 ID。

ACP 连接与会话是多对多关系；同一连接可通过 `session/new` 或可写 `session/load` 持有多个会话的生命周期引用。事件 attach 持有独立引用，不与 new/load 引用混淆。`agentcontrol.BindingRegistry` 记录这些引用，供生命周期收口判断。`session/list` 的三态为：

- `active`：存在连接绑定、事件订阅引用或 Run 在飞；CLI/stdin 的 current 便利引用也会保持 current 活跃。
- `idle`：没有这些活引用；会话数据仍保留，可重新 load。
- `archived`：显式终态标记，只读保留，不可再提交新的 Run。

## 收口顺序

会话失去最后一个连接绑定后，daemon 会检查引用和执行状态：

- 仍有绑定，或是 CLI/stdin current 便利引用：保留 runtime。
- Run 仍在飞：登记延迟收口，Run 终态通知到达后再检查，不中止 Run。
- 引用归零且没有活动 Run：按 `Retire` → `SessionManager.Remove` → 关闭 EventHub → `Repository.CloseSession` 收口。Store 数据不会随收口删除；之后可通过 load 重新挂载。

`Retire` 和 runtime 的 Run admission 共用线性化锁。收口开始后，已取得旧 runtime 指针但尚未完成 Run 占位的请求会被拒绝，避免在 hub/store 关闭后写入。重开时会创建新的 runtime/hub，并从 journal Seq 范围播种事件序列。

显式归档会把会话标记为不可逆的只读终态，不会搬走数据或自动删除历史。若 Run 在飞，归档因 busy 拒绝；连接绑定可以继续存在，但写提交被拒绝。归档数据仍能通过只读历史重放和状态查询访问。

## 多客户端操作与会话提交

session lease 已移除，合法连接无需 attach 即可操作可路由会话。attach 的 control/observe 模式仅用于兼容，均不提供只读权限。订阅独立保活 runtime；detach 或断连释放本连接对应引用，不影响其他连接，也不取消已接受 Run。

同一 session 的短提交通过 session guard 串行化；不同 session 独立。审批按服务端记录的归属校验，首个有效决定生效。安全状态写入仍使用 revision CAS，同 session 仅允许一个活动 Run。`(sessionID, requestID)` 是 Run start 幂等键；同键同输入返回原 Run，不同输入拒绝；审批 requestID 使用独立命名空间。Provider 和全局配置写入仍使用独立的连接级 authorizer。

## 锁序、绑定与生命周期串行化

ACP handler 的 `h.mu` 保护本连接的订阅表和 closed 屏障。attach 锁外准备订阅，锁内通过 `lifecycleMu` 保留引用并提交替换；detach 在锁内释放订阅引用。`Close` 锁内设置 closed 并摘出订阅表，锁外停止订阅、释放引用和连接绑定。准备失败不改变旧订阅，收口后无法重新保留已退役 runtime。

`SessionGate` 是跨连接共享的 ACP 会话管理门禁，只用于需要串行化的会话创建、可写 load/重开和归档管理；占用时直接返回 busy，不排队，也不覆盖 prompt 执行。prompt 的同 runtime 串行由 runtime gate 负责，后台 Run 的接受、全局并发与 pending 配额由 `SessionManager` 负责；不要把这几种门禁混成一把锁。

`sessionGuards` 的表锁只管理每会话 guard 的查找和引用计数，不覆盖实际操作；各 session 分别串行化短提交，不持锁覆盖后台 Run。无使用者时 guard 从表中移除。plugin 的 `lifecycleMu` 串行化生命周期引用与 runtime 收口；收口重新检查绑定、current 引用和活动 Run。Run 在飞时延迟收口，终态 hook 再次检查。

`current` 的保护不是以 SessionID 字符串判等：plugin 检查 current runtime 指针是否就是待收口 runtime，只有同一个实例才享有 CLI/stdin 便利引用保护。已退役的旧实例不因 ID 相同而复活；持久化重开会创建新 runtime。

## 审批与客户端能力

HITL 审批由 runtime 的进程内 `ApprovalManager` 管理，requestID 记录服务端权威的 SessionID/RunID 归属，不绑定某条连接。审批 Wait 等待一次性决策；取消、超时默认拒绝，重启后待决审批不恢复。响应时在 session guard 内校验真实归属并提交，多个连接竞争时首个有效决策生效。

ACP 设备工具只在 initialize 协商了 `x-device` 且 reporter 支持反向调用时启用。每轮 prompt 探测设备工具规格后，plugin 按执行中的 runtime/session 和 connection 将工具名及 `DeviceCaller` 执行器登记到 `CapabilityRegistry`，同时构造稳定的代理工具；同一连接重复探测会刷新该会话下的绑定和 TTL。代理每次调用按 session/tool 查当前执行器；调用前无绑定时会等待显式重绑；调用已发出后不会因错误自动重试，后台 Run 可观察为 `waiting_capability`。新连接为同一会话绑定相同工具能力后唤醒等待者，再按当前注册表重查并调用；超时/取消会给 Agent 明确失败结果，不会静默切换到别的连接或会话。连接 Close 会解绑该连接的全部能力，等待中的调用继续等待重绑或超时。危险工具的权限元数据仍在每次调用时由常规 HITL/工具策略检查，重绑不跳过审批。

## ACP 与扩展边界

标准 `session/load` 用于对话历史重放；`x-goworker/session/attach` 用于事件流 Replay+Live 订阅，两者不互相替代。标准同步 `session/prompt` 和后台 `x-goworker/run/start` 最终共用同一个会话执行准入，避免同一 Session 并发写入；`prompt` 等待结果，`run/start` 接受后立即返回。

ACP handler 负责 wire 验证与响应；生产面的控制依赖通过 `model.RunControlSource` 提供，事件订阅结果携带 `agentcontrol.EventSubscription`（`Events()`/`Close()`），ACP 侧不直接依赖 `ai-runtime/agent` 的 `SessionRuntime` 或 `EventHub` 具体类型。扩展方法列表、字段形状、JSON-RPC 错误、`latestSeq`/`replayIntegrity`、客户端降级和 Android Host 行为统一见 [`mobile/PROTOCOL.md`](../mobile/PROTOCOL.md)。`ai-acp` 是通用 REV_1 JSON-RPC 协议库；PR #10/#11 的多会话、后台 Run 与订阅生命周期编排位于 daemon/runtime 层，当前没有额外的 `ai-acp` 模块主题文档需求。

## 持久化和迁移的宿主职责

daemon 启动时调用 session 布局迁移器，整理旧根槽、旧归档和 v1 命名布局。Repository 为每个逻辑会话管理 Store 生命周期；runtime 释放时先关闭事件 hub，再关闭 Store。重启时 Run journal 将未终结 Run 恢复为 `interrupted`，不会自动重跑可能产生外部副作用的操作。完整存储格式和恢复约束见 [`ai-runtime/docs/persistence.md`](../../ai-runtime/docs/persistence.md)。
