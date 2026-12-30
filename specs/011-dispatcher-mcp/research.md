# Decisions & Repository Evidence

> **Superseded**: This research supports the frozen, unimplemented direct-task MCP proposal. Feature orchestration in [spec 012](../012-feature-orchestrator/spec.md) is the current design.

## Why a real MCP server

- **Decision**: Dispatcher 提供 MCP `initialize` / `tools/list` / `tools/call`，包括 `inputSchema`、`outputSchema`、`structuredContent` 和 `content` JSON fallback。角色隔离发生在 server，不是提示词或 frontend 隐藏按钮。
- **Evidence**: [MCP tools 2025-06-18](https://modelcontextprotocol.io/specification/2025-06-18/server/tools) 定义了这些标准字段。当前 `ai-runtime/mcp` 已有 stdio client；`types.go` 尚无结构化输出，`daemon/internal/plugins/agent/mcp.go` 只拼文本且对外部 MCP 默认 unclassified。`daemon/internal/plugins/agent/tools.go` 的通用 hub tool 路径会丢参数、执行 slash command，不能用于本功能。
- **Rejected**: 一组本地伪 MCP tool + 另一套 frontend REST 用例；这样会有两套数据投影、校验和权限。也不新起一个拥有 store 的 MCP 子进程。

## Transport and dependency gate

- **Decision**: Daemon 内部 Agent 用真实 MCP 生命周期的进程内 transport；frontend host 用私有 Unix socket 上的标准 [Streamable HTTP](https://modelcontextprotocol.io/specification/2025-06-18/basic/transports)（HTTP POST 为主，无通用 SSE）；不对浏览器发布 `/mcp`。协议最低互操作版本 `2025-06-18`。明确互操作验证，不把自定义 JSON-RPC 当 MCP。
- **Evidence**: [官方 Go SDK](https://github.com/modelcontextprotocol/go-sdk) 提供 MCP client/server 和类型化工具示例。实现时优先在 daemon adapter 复用官方 SDK，先量化传递依赖和 build-tag/mobile floor，通过后锁版本。若候选不能满足门禁，保持协议不变，需验证替代方案并更新本决策；不把依赖塞进 `ai-dispatch` 或通用 runtime。`gh search repos/code` 在规划环境返回 `gh: command not found`；未安装工具，改查官方仓库与规范。依赖尚未引入或构建验证。
- **Rejected**: 开 localhost/LAN MCP 只为浏览器方便，或每次调用 fork 一个 dispatcher。浏览器只连现有 gateway，VS Code WebView 只连 extension host；两个 host 可共享 MCP client 与契约校验。

## Use the existing frontend, not a new task console

- **Decision**: 共享 `@goworker/core` dispatcher client、`@goworker/acp-ui` control-panel 与 task detail 映射。Web gateway 和 VS Code extension host 仅做 transport、宿主授权、导航/窗口适配。
- **Evidence**: 实际运行的 Web 是相邻 `goworker-vscode-extension/apps/web` + `apps/web-host`，不在空的 `goworker-web` 仓库。`packages/core/src/acp/dispatcherClient.ts:82` 走 `--console/tasks` / `--console/task`；`:90` 走 `--attach`。`apps/web-host/src/gateway.ts:693` 已有 control-panel / task WS；`apps/web-host/src/taskChannel.ts:71` 当前会在观察 handle 建立时发 trace completion，这是新合同要回归的行为，不是可靠的终结信号。VS Code task detail 已有 ACP 权限承接（`src/views/taskPanel.ts`），Web 要接同一请求/答复形状，不做第二套权限组件。
- **Rejected**: 新建独立 SPA、只交 Web、或 task detail 退化成状态表。Android AAR 默认 `goworker_no_dispatcher`，保留聊天与构建回归，不新建任务 UI。

## Replay and permissions are not MCP progress

- **Decision**: MCP 返回单次快照与有界历史页；live/断线续接及权限保留 ACP。两者引用同一条 task event timeline。当前已有 EventLog 的原子历史/订阅信号机制；补绝对序号、页边界、integrity 和明确完成语义。
- **Evidence**: [MCP progress](https://modelcontextprotocol.io/specification/2025-06-18/basic/utilities/progress) 只属于活动请求。当前 `--events` 能传 cursor，但不挂权限观察路由；`--attach` 能答权限，但从头回放且没有标准续接序号。必须合成一个 typed ACP observe 契约。`task/event_log.go` 当前会跳过损坏行；不能把「未报错」当「轨迹完整」。
- **Rejected**: 用 `notifications/progress` 扮演持久 trace；用 UI 猜状态已终止；序列化一份新的 trace 给 MCP、再从 ACP 生成另一份。

## Admission and human decisions

- **Decision**: 单 dispatcher service 服务所有入口。并发占槽、稳定请求键与已落盘的 `queued` 快照组成受理边界；服务内进行状态迁移、worker 过程控制、审核及清理。前端只按 `allowed_actions` 决定展示，不替 service 做授权。
- **Evidence**: `dispatcher/plugin.go` 的 `atCapacity` / `launch` 分离，提交回答先于异步 orchestrator 落盘；现有 task store 是 JSONL，append 后未同步，不能直接承诺 durable ACK。`doApprove` / `finishCodeTask` 现有逻辑还不能保证用户声明的人工合并已发生，清理错误也未反馈。统一用例必须补这些边界，不能适配一下旧打印结果就发布。统一 tool policy 的 `always_hitl` 在 Auto 不弹框、strict/readonly 不被新能力放宽。
- **Rejected**: 在 MCP adapter、gateway、slash command 各写一次权限或状态机；复制 worker `on_permission: allow` 到新入口；启用 MCP 以后留下一个无需同等授权的旧管理 socket。
