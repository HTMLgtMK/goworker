# Data Model and State Transitions

> **Superseded**: This model is for the frozen, unimplemented direct-task MCP proposal, not current behavior. Use [Feature orchestration data model](../012-feature-orchestrator/data-model.md).

## Canonical records

| Entity | Required semantics |
| --- | --- |
| **Task** | 现有 `task_id` 不变；追加 `revision`、`origin`（`agent` / `frontend` / `repl` / `acp`）、内部 `origin_session_id`、审计 actor 和请求指纹；保存 `workspace`、kind、worker、状态与时间。`revision` 仅随任务快照变更，不因 trace token 变化。`available actions` 是读时投影，不写入 store。 |
| **Workspace** | frontend 只选 profile 注册/批准的 `workspace_id`（id + label + 显示路径），或 host 当前可信会话工作区。服务拒绝模型路径、任意 `cwd`、越界符号链接/嵌套仓库根。code 保存归一化仓库、固定目标 ref、基线 commit、worktree、worker branch。general 分配独立 task 工作目录、不共享写入主工作区，无 Git 收尾。旧 CLI/ACP 既有 general 目录行为只保留在对应兼容入口。 |
| **Accepted request** | 键空间 `(profile, actor_scope, operation, request_key)`；同内容同回执，不同内容 `idempotency_conflict`。Agent 键由宿主从 run/tool call identity 派生，frontend 每个提交或人工动作生成稳定键，超时重试复用。任务项在同一条已同步快照中记录提交键；不要另建一个可能和任务分叉的幂等库。 |
| **Worker descriptor** | `id`, `label`, `availability`（`configured` / `unavailable`）, `is_default`，可选已批准的 kinds；不包含命令、参数、进程环境、凭证。`configured` 不是健康探测成功。显式 worker > 已有规则 > default。 |
| **Task event** | 每 task 单调 `seq`（十进制字符串传输，0 表示开始）及 `trace_epoch`，含时间、kind 和 payload。`input`、原生 `acp_update`、`status`、`permission_state`、`integrity` 进同一个日志；不持久化可执行权限票据、完整敏感审批输入或未交付给用户的模型内部数据。旧记录可投影原有 prompt 作为标明来源的头部，不伪造一个已落盘 seq。 |
| **Worker permission** | 带 `task_id`, `permission_id`, 允许的操作、截止时间与有权处理的 actor。有效请求由进程内 broker 持有；日志只保留必要、脱敏的状态，重启后旧请求失效。多个前端观察可同时显示；broker 只接受第一个授权决定并通知其他观察者。 |
| **Review & operation** | 审核摘要与 trace 共用日志；保存 `review_revision`（任务 revision + 产物身份）、合入目标、可用 actions；审批操作记录 actor、动作、预期 revision、决策结果、Git/清理进度与 reason code。客户端凭据、未经授权原文不进审计。 |

## State machine notes

- **受理**：事务边界为「权限 + 幂等检查 + 并发槽 + fsync queued 快照」。入队事件是派生记录，进程在快照与事件之间被杀后按持久快照修复，不新增第二个 task。先回状态 `queued` 的受理快照；后续 `get_task` 才是最新状态。停止后不受理；已提交任务不随连接退出；兼容同步 ACP 请求继续保留显式取消语义。
- **运行**：`queued → dispatching → working → awaiting_review`，出错 `failed`，取消 `cancelled`。去重、容量、运行登记/释放对所有入口共享；启动恢复先完成重建，超出活动上限的已受理记录等槽而非丢弃。Worker context 由 dispatcher 持有。
- **取消**：只在 `queued/dispatching/working` 暴露 Cancel；运行取消返回 `cancel_requested`，直至 worker 真的结束并确认终态。若执行已到 `awaiting_review`，需用 Reject，不把 Cancel 偷换成丢产物。
- **审核**：`awaiting_review` 是 worker 执行结束，不是任务终态。general 确认产物后 `done`；code 快进或人工确认成功才可进入完成。Code 无 commit：明确显示「无代码产物」，只能拒绝/结束审阅（经确认关闭为 `rejected`，不报合入）。
- **合入与收尾**：保存并核对派发时目标 ref、审核产物和最新 revision；只做 `--ff-only`，不自动切用户分支、不 rebase、不覆盖工作区。不支持用「已手工合入」口头确认替代验证；验证预期 commits 均可从目标分支追溯（本版不自动认定 squash/cherry-pick 等价）。已验证合入而清理失败留在 `merging`、`cleanup_state=pending`，显示「合入已完成，待清理」并允许再次 Complete（只补收尾）。拒绝/取消后的清理失败保留 artifact 引用和 `cleanup_state=pending`，只允许确认后的 Complete 重试清理，不能借此改变终态。失败未改 Git 时可返回 `awaiting_review`；结果不明需重新核验，恢复时不自动 merge。
- **冲突与取消并发控制**：所有写用同一 per-task transition guard，校验 `expected_revision`、授权及产物不变。两个浏览器各按不同请求键批准/拒绝时，仅一个操作提交，另一个得到 `stale_revision` / `invalid_state`。同键只返回已有结果或恢复状态，不再跑 Git。

## Persistence and visibility

- 复用现有 `tasks.jsonl`、`task-events.jsonl`、审计文件；不双写任务，不迁旧目录。保护 profile 目录和文件权限。旧快照缺 origin session 的任务仅 operator / viewer 可见，不能通过路径推断 Agent 所有权。
- 新事件序号显式持久化。旧日志没有序号时按有效记录确定兼容基线；若旧文件存在跳过行/丢写，标记 `unknown` 或 `incomplete`，不能把缺口重新编号后声称完整。未来发生截断或身份重建时换 epoch 或返回缺口，禁止悄悄夹到尾部。读页和 live 使用同一绝对序号。
- status 快照和派生日志不假装原子写两份文件；以任务快照为权威。关键状态事件包含 revision，可重放修复；若日志续写出错，暴露 integrity 降级和告警，状态查询仍返回真实状态。不把 worker trace 压成只剩小结。
