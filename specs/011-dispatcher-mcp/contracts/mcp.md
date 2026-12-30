# Dispatcher MCP v1

> **Superseded; not implemented.** Direct-task MCP is not a public surface. Feature orchestration uses the contracts in [spec 012](../../012-feature-orchestrator/contracts/feature-orchestration.md).

## Lifecycle and endpoints

- `initialize` → `notifications/initialized` → `tools/list` / `tools/call`（支持 `ping`）。互操作基线 MCP `2025-06-18`；应用 API 版本 `1` 独立于 MCP 版本。Agent 从真实 MCP server 发现工具；不是直接调 slash command 假装 MCP。
- 主 Agent 走 host 装配的进程内客户端。Web gateway 与 VS Code extension host 走 `<profile>/dispatch/mcp.sock` 上的 Streamable HTTP `/mcp`。首版只发 JSON 响应；不提供独立 GET SSE，按标准返回 405；客户端带 `Accept: application/json, text/event-stream` 和协商后的版本 header。加 Origin/Host、请求体和并发上限；不开放 TCP，不把 Unix MCP socket 转发给 browser/webview。
- 声明角色相应的 `inputSchema` / `outputSchema`。成功用 JSON object `structuredContent`；`content` 里的 text 由同一对象序列化作兼容，不写第二套语义。两端校验 schema，版本未知时停止写。工具异常走 JSON-RPC / MCP `isError` 的标准形状；业务错统一 `{code, message, retryable, details?}`，同时放可读文本。客户端检查 `isError` 再校验该工具的成功 schema。401/403、unknown method/tool、非法协议参数不塞进正常业务结果。

## Tool matrix

| Tool | Agent | Viewer | Operator | Input → success result |
| --- | --- | --- | --- | --- |
| `list_workers` | ✓ | ✓ | ✓ | `{}` → `{workers, can_submit}`；只有可公开的 worker 字段。 |
| `list_workspaces` | — | ✓ | ✓ | `{}` → `{workspaces:[{id,label,path,kinds}]}`；来自 host 批准列表，不读任意路径。 |
| `preview_task` | host 审批预检（不进模型清单） | — | ✓ | `{prompt,kind,worker?}`；frontend 带 `workspace_id` → `{preview_id,worker,workspace,kind,isolation,expires_at}`。只解析和验证，不占槽。 |
| `submit_task` | ✓，已获本轮批准 | — | ✓，经显式提交 | `{prompt, kind, worker?}`；frontend 还必须传 `{workspace_id, preview_id, request_key}` → `{task_id,status:"queued",revision}`。Agent 工作区、预检与幂等键由宿主提供。 |
| `list_tasks` | 本会话派生 | 同 profile | 同 profile | `{statuses?,worker?,kind?,source?,query?,cursor?,limit?}` → `{items,next_cursor?,catalog_revision,counts}`；Agent 不返回会话外计数。 |
| `get_task` | 本会话派生 | 同 profile | 同 profile | `{task_id}` → `{task}`；frontend 包含 `trace`、`pending_permission_count`、`allowed_actions` 和审核入口。 |
| `get_task_result` | 小结投影 | 审核投影 | 审核投影 | `{task_id}` → `{task_id,status,result_state,summary,artifacts,review_revision?}`；frontend 另有合入与清理状态。 |
| `read_task_events` | — | ✓ | ✓ | `{task_id,trace_epoch?,after_seq? \| before_seq?,limit?}` → `{events,trace_epoch,earliest_seq,latest_seq,has_older,has_newer,integrity}`。只读补页；live 另见 [task-observer](task-observer.md)。 |
| `cancel_task` | — | — | ✓ | `{task_id,expected_revision,request_key}` → `{task,operation}`，可先接受 `cancel_requested`，不返回假终态。 |
| `approve_task` / `reject_task` / `complete_task` | — | — | ✓ | `{task_id,expected_revision,request_key}`；approve/complete 要求当前审核产物的 `review_revision`（仅 cleanup 的 Complete 不需要）→ `{task,operation}`。 |

- `get_task` 的 `task` 基础字段：`id,kind,worker,status,source,created_at,updated_at,revision`；Agent 限长小结，不给 raw prompt、绝对 repo/worktree、来源会话或原始 ACP。Frontend 另有 `prompt,workspace,origin_session_id?`（调用方有该聊天访问权才给）、Git 产物、审阅字段、`cleanup_state`；本地路径只做文本，宿主只从已验证对象生成链接。审阅摘要/原始轨迹同源。
- `list_tasks` 按 `created_at desc, id desc`；筛选后返回各状态计数（不按当页计算），限定 page size（默认 50、最多 100；Agent 默认 10、最多 20）。Opaque cursor 绑定 profile、scope、过滤条件和 catalog revision。catalog 变了返回 `stale_cursor`，前端从头刷并保留筛选/选中任务。状态变化才更新列表版本；worker token 不触发列表抖动。
- `preview_id` 绑定归一化参数、resolved worker、工作区及 scope；过期或重新解析结果改变时返回 `preview_stale`，重新展示并人工确认。已受理的相同请求重放在当前授权检查之后优先命中原回执，不要求重做已消费的预检/HITL。
- `prompt` 去首尾空白后必填、上限 32 KiB UTF-8；`kind` 必填 `code|general`；拒绝未知字段和非法键。原始详情仅返回受控大小的已有字段；模型小结上限 4 KiB，`artifacts` 只给白名单摘要、提交引用的有限页/计数，不传 raw command、完整 trace。历史读取默认 100 条、上限 200 条且总字节有界；大 ACP 内容不得静默截断，存引用并经获同级授权的分段读取（`read_task_event_payload{task_id,trace_epoch,seq,offset,limit}`，viewer/operator only），缺失标 `incomplete`。单事件/单任务配额及降级在实现配置文档公布。
- 约定业务错误码：`unavailable`, `not_found`, `permission_required`, `invalid_workspace`, `no_worker`, `at_capacity`, `idempotency_conflict`, `preview_stale`, `stale_cursor`, `trace_reset_required`, `stale_revision`, `invalid_state`, `merge_conflict`, `manual_merge_unverified`, `cleanup_pending`, `persistence_failed`。Agent 越界 task 与不存在统一 `not_found`；用户可按 `retryable`/状态决定下一步。响应丢失的写重试必须复用 `request_key`；revision 过期后刷新并重新确认，不自动换 revision 重放。

## Authority boundary

| Actor | How it is established | Write policy |
| --- | --- | --- |
| Agent | 从 daemon 受信 Run、canonical session ID 及本轮已验证 workspace 绑定身份。不从 Tool JSON / `_meta` / `clientInfo` / MCP session id 获取。 | 只给 submit；宿主用统一 HITL 对**最终 prompt、kind、worker、workspace**做一次性确认。使用 host-attested tool policy；MCP server 入口验证绑定和调用授权，不能仅信 annotations，禁止客户端自报已审批。Auto 不弹框也不自动允准；strict/readonly 照旧拒绝此写。 |
| Viewer | 本机 operator 显式配置 scope 的 host credential；浏览器身份由 gateway 验证，VS Code 要求可信工作区与显式 profile 配对。 | 无任何变更或 worker 决策。 |
| Operator | 受信 frontend host 持有目标 profile 授权、且当前 Web 用户 / VS Code 工作台具备管理权限。daemon 每次复验，不能拿 Viewer 授权冒充。 | Gateway/extension host 只接受已注册 UI 操作；高影响操作必须经预览与用户确认、校验 revision 并审计。不提供 browser 任意 `tools/call` 代理。 |

- 授权由 daemon 建立，可撤销/轮换，区分 profile、audience 与权限；用成熟的本地随机凭据和常量时间比较。Web 启动器把配对凭据仅交 gateway；手动 gateway 与 VS Code 通过本机 owner 显式配对，VS Code 存宿主 SecretStorage；不进模型、worker 环境、browser payload、项目仓库、命令参数或日志。Web 复用网关认证，新增读/写角色分流；启用写必须配置显式 operator 认证，浏览器的状态变更校验同源和现有防跨站门禁，query token 不能单独授予写。ACP observer 验证同一 profile/grant，不能复用 MCP session token 作为权限。
- 宿主权限不等于 OS 隔离。默认无 tool 访问宿主 credential；受管 worker 不继承私有 socket/授权，允许 unattended 的 worker 必须经独立约束验证，不能把 Git worktree 或 UDS 文件权限当成对同 UID 任意本地进程的保护。宿主环境允许任意同 UID 代码的部署中显式标识本机信任边界；未验证 worker 配置不允许使用 MCP 自动委派路径。
- `dispatch.enabled` 控制 dispatcher 存在；`dispatch.mcp.enabled` 默认关闭，`dispatch.mcp.agent_enabled` 再单独 opt-in，默认关闭。`dispatch.mcp.workspace_roots` 只列允许从 frontend 选用的本地工作区；`dispatch.mcp.allowed_workers` 默认空，显式列出可接新任务的 worker。Agent 使用验证后的会话目录，role/worker 准入未通过不发布可写工具；未批准的 worker 不能靠关键词路由选中。`goworker acp` worker 不获得此 MCP client。
- 新模式下所有旧 ACP 入口也做 scope 检查（包括自由文本派发、`--attach` 权限及 `--events`）；外部 ACP 客户端要显式配对为其需要的提交/观察权限，不能自行升成 operator。旧指令在有同等 grant 时可保留兼容解析；缺 grant 就提示升级/配对。不在运行中从新模式自动退回不鉴权旧模式。CLI 本地人类路径共用 use case，不把 `/dispatch` 暴露为模型工具。
