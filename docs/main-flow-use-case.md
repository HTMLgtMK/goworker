# Goworker 主流程测试用例

## 目的与测试约定

本文件把 Goworker 的端到端主流程拆成独立、可判定通过/失败的测试用例。每个用例包含 ID、目标、前置条件、执行步骤、预期结果与清理要求；步骤中的 `Given / When / Then` 分别对应初始状态、用户/外部事件和可观察结果。

所有桌面集成测试使用独立临时 profile；除专门的外部依赖测试外，provider、reviewer、MCP server 和 worker 均用本地可控 fixture，不调用真实模型、不产生外部费用、不接触日常配置。浏览器用例须在 Chrome 中实际操作 Web 工作台，并记录页面截图、mock 请求计数和对应 daemon 日志。每个用例须使用新 profile，除非步骤明确要求重启并复用同一 profile。

| 字段 | 含义 |
|---|---|
| ID / 优先级 | 稳定标识；P0 为主路径门禁，P1 为可选或异常路径 |
| 类型 | 自动化集成、Chrome 手工/浏览器自动化、设备专项 |
| Given | 可复现的前置状态与 fixture |
| When | 有序、可实际执行的动作 |
| Then | 可观察且可断言的结果 |
| 清理 | 测试结束后释放的进程、profile 或临时产物 |

### 公共 fixture

- `PROFILE`：权限为 `0700` 的临时目录，通过 `GOWORKER_CONFIG_DIR` 指定；测试不得使用默认用户目录。
- `FakeProvider`：本地 OpenAI-compatible HTTP fixture，按测试预置文本、工具调用、错误或延迟响应，并记录请求次数和请求体；请求按普通对话、工具循环、会话标题等用途分别计数；不得配置真实凭据。
- `FakeTool` / `FakeMCP`：调用可计数，所有文件操作限定在测试临时 workspace。
- `FakeWorker`：ACP worker fixture，按测试脚本返回进度、产物、权限请求或失败。
- `WebHost`：daemon 与 gateway 指向同一 `PROFILE`；Chrome 使用 gateway 启动日志打印的地址，不硬编码当前端口。
- 默认记忆配置：`memory.backend=service`、`memory.service.automatic=false`、`memory.service.http.enabled=false`。

## P0：主成功链路

### TC-001 新 profile 使用默认 MemoryService

**目标**：验证不提供 backend 配置时，真实 daemon 装配使用 service，而不是只验证显式 YAML 选择。

**类型**：自动化集成。

**Given**
- 新建空 `PROFILE`，其中没有 `config.yaml`、`memory/` 或 owner manifest。
- FakeProvider 已启动，但不会主动收到请求。

**When**
1. 使用 `GOWORKER_CONFIG_DIR=PROFILE` 启动完整 daemon。
2. 等待 app startup 完成，再读取运行配置与 profile 文件。

**Then**
- 运行配置的 backend 为 `service`，`automatic=false`，`http.enabled=false`。
- `PROFILE/memory-profile.json` 与 `PROFILE/memory/service.sqlite` 均存在且为私有权限。
- memory HTTP socket 不存在，FakeProvider 请求数为 0，SQLite job 表无自动任务。
- agent 与 ACP 服务正常启动；配置/owner/store 任一初始化错误均不得以 legacy 或备用目录继续启动。

**清理**：优雅停止 daemon，删除测试 profile。

### TC-002 Chrome Web 工作台连接到 daemon

**目标**：验证浏览器入口实际加载 SPA，并连接到同一 profile 的 daemon。

**类型**：Chrome 浏览器测试。

**Given**
- TC-001 的 daemon 正常运行，`PROFILE/frontend/acp.sock` 可连接。
- Web gateway 以同一个 `GOWORKER_CONFIG_DIR` 启动；端口从 gateway 启动日志获取。

**When**
1. Chrome 打开 gateway 日志中的根地址。
2. 等待页面完成加载，并观察 Connection 区域和新建聊天面板。

**Then**
- `GET /api/health` 返回 HTTP 200 且 JSON `ok=true`。
- 页面显示 GOWORKER 工作台；聊天 composer 可用，agent 与 frontend 状态为已连接。
- 在 no-dispatcher 裁剪构建中，worker orchestration 不可用且 profile 中无 dispatch socket；这应被判定为符合构建配置，不得误报成 Agent/Web 主链路失败。
- 页面加载失败、agent socket 错误或不同 profile 的 socket 被误用均判失败。

**清理**：关闭 Chrome 测试 tab，停止 gateway；daemon 按用例组统一停止。

### TC-003 Web 新会话获得 provider 回复

**目标**：验证从 Chrome 输入到 Agent 回复的真实主链路。

**类型**：Chrome 浏览器测试 + FakeProvider。

**Given**
- TC-002 页面已加载且 agent/frontend 已连接。
- Profile 配置指向 FakeProvider；FakeProvider 预置一条文本回复 `main-flow-ok`。

**When**
1. 在 Web 工作台创建新聊天。
2. 输入 `Reply with exactly: main-flow-ok` 并发送。
3. 等待当前 Run 到达终态。

**Then**
- 用户消息和 assistant 回复 `main-flow-ok` 均显示在当前聊天。
- Run 进入成功终态；FakeProvider 对该用户 prompt 恰好收到 1 次对话请求，会话标题请求单独计数。
- UI 不显示工具调用或 approval，因为 fixture 只返回文本。

**清理**：停止 FakeProvider；删除临时 profile。

### TC-004 允许的工具调用完成 ReAct 循环

**目标**：验证 Agent 能调用获准工具、观察结果并继续生成最终回复。

**类型**：Chrome 浏览器测试 + FakeProvider / FakeTool。

**Given**
- FakeTool 已注册，读取临时 workspace 内的 `fixture.txt`，内容为 `fixture-value-42`；调用计数为 0。
- FakeProvider 第一轮返回该工具的结构化调用，第二轮返回 `observed-fixture-value-42`。
- 当前策略明确允许这个只读工具。

**When**
1. Chrome 中发送请求，要求 Agent 读取 `fixture.txt` 并报告内容。
2. 观察工具卡片、工具结果和最终回复。

**Then**
- Web UI 显示工具调用及结果；FakeTool 恰好执行 1 次。
- 第二轮对话 provider 请求包含工具结果，assistant 最终回复包含 `fixture-value-42`；会话标题请求单独计数。
- 执行路径没有访问 workspace 之外的文件，也没有绕过策略直接调用工具。

**清理**：移除临时 fixture 和 workspace。

### TC-005 用户拒绝 HITL 时工具不执行

**目标**：验证需要人工审批的操作被拒绝后不会落到工具执行层。

**类型**：Chrome 浏览器测试 + FakeProvider / FakeTool。

**Given**
- FakeTool 调用计数为 0，策略将该操作路由到 HITL。
- FakeProvider 第一轮返回调用 FakeTool 的工具请求；第二轮收到拒绝结果后返回固定文本 `tool-was-not-run`。

**When**
1. Chrome 发送触发工具调用的请求。
2. 在审批卡中选择 Reject。

**Then**
- UI 显示审批请求和拒绝结果；FakeTool 调用计数仍为 0。
- 第二轮对话 provider 请求包含拒绝结果；assistant 显示 `tool-was-not-run`，Run 进入 completed。
- 两轮对话请求共 2 次；会话标题请求单独计数。不得静默批准、重试工具或把拒绝记录成已执行。

### TC-006 用户批准 HITL 后只执行一次

**目标**：验证批准路径只授权当前调用，不扩展成永久权限。

**类型**：Chrome 浏览器测试 + FakeProvider / FakeTool。

**Given**
- FakeProvider 第一轮返回 FakeTool 调用，批准后第二轮返回固定文本 `approved-tool-result-42`。
- 当前 policy 将该调用路由到 HITL，FakeTool 调用计数为 0。

**When**
1. 发送触发工具调用的请求。
2. 对当前审批选择一次性批准。
3. 执行 `/security rules` 检查当前 session 的持久规则。

**Then**
- 当前工具调用恰好执行 1 次，结果进入第二轮对话 provider 请求；assistant 回复 `approved-tool-result-42`。
- `/security rules` 中没有因一次性批准新增的持久 grant；后续相同权限仍须重新走策略/审批。
- 两轮对话请求共 2 次；会话标题请求单独计数。

## P1：会话、记忆与集成能力

### TC-007 会话消息在重启后恢复

**目标**：验证持久化会话在新进程中可重放，而不重复调用 provider。

**类型**：Chrome 浏览器测试 + FakeProvider。

**Given**
- 新 profile 开启 session persistence。
- FakeProvider 对唯一 prompt 返回固定回复并记录请求数。

**When**
1. Chrome 创建会话，发送唯一 prompt，等待回复和 Run 终态。
2. 优雅停止 daemon/gateway，再以相同 profile 重启。
3. Chrome 重新打开原 session。

**Then**
- 原 user/assistant 消息顺序与内容恢复；session ID 不变。
- 加载/重放不触发新的对话请求；FakeProvider 的请求数与重启前相同（会话标题请求单独计数）。
- 在途 Run 不得自动重新执行。

### TC-008 Web 手动记忆读写与重启持久化

**目标**：验证默认 service backend 的手动记忆路径可从 Web ACP 使用且不需要模型调用。

**类型**：Chrome 浏览器测试 + SQLite 检查。

**Given**
- 使用 TC-001 的新 profile；自动处理和 HTTP 均关闭。
- FakeProvider 记录请求数为 0；记忆内容使用唯一标记 `manual-mainflow-<run-id>`。

**When**
1. 在 Web chat composer 执行 `/memory add manual-mainflow-<run-id>`。
2. 执行 `/memory list`，再执行 `/memory search manual-mainflow-<run-id>`。
3. 执行 `/task start main-flow-task-<run-id>`，从成功回显记录 task ID，再执行 `/task list`。
4. 执行 `/task end <task-id>`，再执行 `/memory tasks`。
5. 重启 daemon，重新连接相同 profile 后再次 list/search/tasks。
6. 从 list 输出取得 memory item ID，执行 `/memory forget <id>`，再 list/search。

**Then**
- memory add 返回成功和 item ID；list/search 返回唯一标记，重启后仍可查到。
- task start 返回 task ID，`/task list` 显示标题；end 成功后 `/memory tasks` 显示已关闭的 task history。
- forget 返回成功，后续 list/search 不返回该 memory item 内容；关闭 task 不会删除 task history。
- 整个过程 FakeProvider 请求数保持 0；自动任务队列为空；没有 memory HTTP socket。

### TC-009 profile owner 不匹配时记忆拒绝访问

**目标**：验证 owner binding fail closed，不泄漏、不重建或覆盖他 profile 的数据。

**类型**：自动化集成。

**Given**
- `PROFILE_A` 已通过 TC-008 写入唯一 sentinel 并正常关闭。
- `PROFILE_B` 有独立 owner manifest，但其配置错误地指向 A 的 memory data directory。

**When**
1. 使用 `PROFILE_B` 启动 daemon。
2. 尝试通过 `/memory list` 或 memory capability 读取 sentinel。

**Then**
- 启动/记忆初始化报告 owner mismatch 并拒绝该访问。
- A 的数据库和 manifest 字节不变；B 不生成新 owner 来绕开冲突，不创建空 fallback store。
- sentinel 不出现在 B 的输出、日志或搜索结果中。

### TC-010 相关记忆只读注入到匹配请求

**目标**：验证相关的手动事实会进入 Agent 输入，且不提升模型权限。

**类型**：自动化集成 + FakeProvider。

**Given**
- service store 中有一条 global fact `release channel is canary`；没有其他匹配项。
- FakeProvider 捕获完整请求体并返回固定文本。

**When**
1. 提交与 release channel 相关的 prompt。
2. 检查 provider 收到的输入与工具权限集合。

**Then**
- 输入投影中包含该事实且只出现一次；不匹配的事实不注入。
- 注入内容作为上下文，不授予 bash/MCP/device 权限、不改变 session security 或 dispatch policy。

### TC-011 MCP 工具经过同一安全门

**目标**：验证 MCP 注册工具进入 Agent 工具循环，并遵循相同风险和授权策略。

**类型**：自动化集成 + FakeMCP / FakeProvider。

**Given**
- 本地 FakeMCP 提供 `lookup_value` 工具，返回 `mcp-fixture-7`；MCP tool 按未分类外部工具处理。
- FakeProvider 请求调用该工具。

**When**
1. 启动配置了 FakeMCP 的 profile。
2. 通过入口发送要求调用 `lookup_value` 的请求，并按当前 Manual 策略处理审批。

**Then**
- 工具出现在已注册工具清单；未批准前 FakeMCP 调用计数为 0。
- 明确批准后调用恰好 1 次，结果进入后续 provider 观察。
- FakeMCP 断开或权限拒绝时，Agent 返回失败结果，不静默放行。

### TC-012 session security revision 与会话隔离

**目标**：验证会话安全状态按 session 隔离，并使用当前 revision 做乐观并发控制。

**类型**：ACP/CLI 集成测试。

**Given**
- 创建 session A、B，二者初始为 Manual；无预先导入的旧全局 grant。

**When**
1. 以 controller 身份显式 attach 到 A，读取 A/B 的安全状态和 revision。
2. 对 A 使用当前 revision 设置支持的 `auto` mode。
3. 再用旧 revision 更新 A；读取 A/B 状态；最后请求设置 `accept_edits`。

**Then**
- A 的 mode/revision 按响应更新；stale revision 被拒绝。
- B 仍为 Manual，A 的规则或 mode 不跨会话泄漏；没有 control lease 的连接不能读取或修改 A 的控制状态。
- `accept_edits` 返回明确拒绝，因为当前控制面不支持该 mode。

### TC-013 reviewer 失败时 fail closed

**目标**：验证 reviewer 只参与合格的 Auto 决策，失败不会退回人工或直接执行。

**类型**：自动化集成 + FakeReviewer / FakeTool。

**Given**
- Auto mode 仅对配置允许且 reviewer-eligible 的工具请求生效。
- FakeReviewer 返回 timeout、malformed output 或 deny 之一；FakeTool 调用计数为 0。

**When**
1. 提交会触发 reviewer 的工具请求。
2. 等待 reviewer 超时/拒绝结果。

**Then**
- 工具不执行；Run 收到明确拒绝/错误结果。
- 不产生 HITL 请求；reviewer 请求不包含未允许的数据，不拥有工具执行能力。
- 不适用或 force-human 的请求不会调用 reviewer。

## P1：Feature orchestration

### TC-014 Feature orchestration default-on with Agent main chain

**Goal**: Verify the public Feature surface is available without enable gates and does not disrupt ordinary Agent use.

**Type**: Chrome browser test.

**Given**
- A new profile with no orchestration enable flag; agent/frontend sockets are healthy.

**When**
1. Open the Web workbench in Chrome.
2. Confirm the Feature control panel is available and complete the simple conversation from TC-003.

**Then**
- `/orchestration list` is available by default without an enable flag.
- Agent/frontend remain connected and the TC-003 conversation succeeds.

### TC-015 Feature general child reaches review

**Goal**: Verify a general worker task can only be submitted as a Feature child and reviewed through Feature-scoped actions.

**Type**: Chrome browser test + FakeWorker.

**Given**
- FakeWorker can complete ACP initialize/session/prompt and returns fixed progress and `worker-result-19` without network access.
- A valid manifest contains one `kind: general` child with key `T001`.

**When**
1. Import the manifest using `/orchestration import <manifest.json> --confirm` and record `feature_id`.
2. Observe the child until awaiting review.
3. Review it using an action scoped to that Feature and `task_key: T001`.

**Then**
- `--console/orchestration/tasks` exposes the child with both `feature_id` and `feature_task_key`; the update discriminator is `goworker_orchestration_task_list`.
- The worker receives one prompt and returns `worker-result-19`; the child is not done before the allowed Feature action.
- A task not owned by the supplied Feature and an action absent from daemon `allowed_actions` are rejected.

### TC-016 Feature code child worktree and review gate

**Goal**: Verify a Feature-owned code child runs in an isolated worktree and does not merge before review.

**Type**: Automated integration + FakeWorker + temporary Git repository.

**Given**
- A temporary Git repository has a committed baseline; FakeWorker is configured and can create a commit in its assigned worktree.
- A valid manifest contains one `kind: code` child with key `T001`.

**When**
1. Import the manifest through `/orchestration`.
2. Check worker cwd, worktree, branch, and baseline commit.
3. Before review, check the main worktree HEAD; then test reject and approve in separate runs using `feature_id + task_key`.

**Then**
- The child uses an isolated worktree; the main worktree is unchanged before review.
- Reject does not merge; approve follows the configured merge policy and reports the actual result.
- Finalize cleans up the Feature child worktree; no standalone task command or recovery path is involved.

## P1：故障、入口与生命周期

### TC-017 Provider 错误与 Run 取消

**目标**：验证外部失败和用户取消都能形成明确终态，不伪造成功或自动重跑。

**类型**：Chrome/ACP 集成 + FakeProvider。

**Given**
- FakeProvider 可分别触发 HTTP 500 和延迟响应；会话持久化开启。

**When**
1. 发送第一条 prompt，FakeProvider 返回 500。
2. 发送第二条 prompt，等待 provider 延迟期间取消 Run 或断开该 ACP 会话。
3. 重新打开 session。

**Then**
- 第一条 Run 为 failed 并显示错误，不能显示 completed。
- 第二条 Run 为 cancelled/interrupted 等当前协议规定的终态；对应用户 prompt 不得被重复提交给 provider，会话标题请求单独计数。
- 重开 session 不自动重跑任一失败/取消 Run；已提交消息与终态可查。

### TC-018 TUI 与 ACP 入口使用相同应用语义

**目标**：验证除 Web 外的正式入口走同一 Agent/Memory backend 与会话语义。

**类型**：CLI/TUI 自动化、ACP 协议集成。

**Given**
- TUI 与 ACP 测试各使用独立 profile、同版本 full daemon 和 FakeProvider。

**When**
1. TUI 中启动新会话并执行一条 prompt 与 `/memory add <unique text>`。
2. ACP client 完成 initialize、session/new、session/prompt，并调用支持的 memory 命令/能力。

**Then**
- 两个入口都走 `service` backend，回复与手动记忆结果符合相同合同。
- 每个 profile 的 owner、数据库、session 互不共享；协议不支持的能力应通过协商或明确错误表达。

### TC-019 ACP transport 未授权时管理操作拒绝

**目标**：验证连接来源不会仅凭连接或 session ID 获得记忆管理权限。

**类型**：ACP 协议集成。

**Given**
- 使用未知/未授权 ACP transport grant 建立连接；profile 中有一条非敏感 sentinel memory。

**When**
1. 尝试通过该连接执行 `/memory list` 或等价管理操作。
2. 使用 host 授权的连接重试同一只读操作。

**Then**
- 未授权连接收到明确 unauthorized/permission denied；响应不包含 sentinel 内容。
- host 授权连接按策略可访问；授权只绑定当前连接，不从 session ID 推导。

### TC-020 HTTP memory listener 默认关闭，授权启用后正确 drain

**目标**：验证默认关闭边界与显式启用后的认证、读写和关闭收敛。

**类型**：自动化集成 + Unix socket HTTP client。

**Given**
- 默认配置 profile 不含 token file 和 `memory.sock`。
- 第二个独立 profile 显式启用 HTTP，token 文件权限为 `0600` 且有足够熵。

**When**
1. 默认 profile 请求 HTTP socket，确认 socket 不存在。
2. 显式启用 profile 分别发送无 token 和有效 token 请求。
3. 在一个已认证写请求处理中开始 Application shutdown，再发一个新请求。

**Then**
- 默认 profile 没有监听；显式启用 profile 无 token 返回 401、正确 token 可读写 owner 数据。
- shutdown 拒绝新请求；已准入请求完整提交，或在 drain 超时后取消且没有部分写入。
- plugin/store/profile 关闭前 HTTP handler 已退出。

### TC-021 profile 锁与错误恢复

**目标**：验证 profile 单写者和失败关闭行为。

**类型**：自动化集成。

**Given**
- Profile A 的 daemon 已持有 profile/data-dir 锁；Profile B 指向相同数据目录。

**When**
1. 同时启动 Profile B。
2. 在另一 fixture 中分别破坏 manifest、owner 对应关系或数据库可读性并启动。

**Then**
- 第二 writer 启动失败；锁文件不能被 unlink 后绕过。
- malformed/missing expected metadata、owner mismatch 和 unavailable store 均拒绝记忆访问。
- 不自动分配新 owner、不建 fallback database、不破坏既有数据。

### TC-022 Shutdown 释放在途资源

**目标**：验证正常关闭时停止新准入并等待在途 Run/worker/handler 收敛。

**类型**：自动化 race/integration。

**Given**
- FakeProvider、FakeWorker 或 authenticated HTTP handler 可阻塞在可控 barrier；Profile 与 store 均处于有效状态。

**When**
1. 启动一个在途 Run、worker job 或 HTTP mutation。
2. 开始 Application shutdown。
3. 尝试提交新请求，随后释放或取消 barrier。

**Then**
- shutdown 开始后不再接受新工作。
- 在途操作按对应合同完成或取消；不存在部分写入、遗失锁或访问已关闭 store 的 goroutine。
- `Application.Stop` 返回后相关 socket 关闭；同一 profile 可由新进程重新打开。

### TC-023 Android Host service 启动与关闭

**目标**：验证 Android 入口使用真实链接的 SQLite driver 和同一 owner-bound service backend。

**类型**：设备/授权测试；无设备时标记未执行，不以桌面测试代替。

**Given**
- driver-linked AAR 已构建；Android instrumentation 使用独立 app-private profile，不装入用户日常 profile。

**When**
1. 调用 `Mobile.newHost`、`Host.start`。
2. 在 host 生命周期内经 ACP 验证服务可连接；关闭 host。
3. 复用 app-private profile 重启 host。

**Then**
- 首次启动产生 owner manifest 与非空 `memory/service.sqlite`，Host.close 正常返回。
- 重启可打开同一 owner/database；不存在 second writer、owner 重置或遗留后台 worker。
- 若未执行设备测试，结果记录为 NOT RUN，并列出设备/构建证据缺口。

## P1：会话命令

### TC-024 新建会话入口符合 TUI 与 ACP 协议语义

**目标**：验证 TUI 的 `/new` 与 ACP 的标准新会话请求各自创建独立会话，并拒绝把 ACP prompt 当成 TUI 命令入口。

**类型**：TUI 自动化 + ACP 协议集成。

**Given**
- 使用开启 session persistence 的独立 profile，已有一个包含 `session-before-new` 对话的活动会话 A。
- FakeProvider 记录请求数；新会话 prompt 的预置回复为 `session-after-new`。

**When**
1. 在 TUI 会话 A 执行 `/new`，记录新会话 ID，再提交 prompt `new-session-marker`。
2. 通过 ACP 对同一 daemon 发送标准 `session/new`，记录返回的新 session ID，并提交相同 prompt。
3. 在另一个 ACP prompt 中输入 `/new`，观察命令响应。

**Then**
- TUI `/new` 切换到新会话；新会话 ID 与 A 不同，发送 prompt 后只在新会话出现对应消息。
- ACP `session/new` 返回新的 session ID，与 A 不同；对新 session 的 prompt 正常获得 `session-after-new`。
- ACP prompt `/new` 明确返回不支持/请使用标准 `session/new` 的错误，不新建或切换 session。
- 重读会话列表后，A 与新会话均可恢复且内容互不串线；两个新会话 prompt 各有且仅有 1 次对话请求，会话标题请求单独计数。

**清理**：关闭 TUI/ACP 测试连接，停止 daemon 并删除 profile。

### TC-025 Web `/compact` 压缩长会话

**目标**：验证 Web 中手动压缩会话能减少当前上下文，同时保留摘要供后续对话使用。

**类型**：Chrome 浏览器测试 + FakeProvider。

**Given**
- Chrome 已连接开启 session persistence 的独立 profile；当前会话包含 3 轮已完成的 user/assistant 对话，且超过配置的保留轮数。
- FakeProvider 对 `/compact` 的摘要请求返回固定摘要 `compact-summary-marker`，并可检查请求体和请求计数。

**When**
1. 记录压缩前会话消息数及早期唯一内容 `compact-detail-marker`。
2. 在 Web chat composer 执行 `/compact`，等待命令完成。
3. 再提交与摘要相关的 prompt `recall compact summary`。

**Then**
- `/compact` 显示成功；当前会话历史短于压缩前，包含 `compact-summary-marker`，而不是仍保留全部被折叠的早期消息。
- 后续 FakeProvider 请求包含压缩摘要；后续回复可基于该摘要继续工作。
- `/usage` 显示一次 compaction 记录及当前 history 估算；压缩结果不会创建额外 MemoryService 自动任务。
- 从执行 `/compact` 前到后续 prompt 完成，FakeProvider 恰好收到 1 次摘要请求和 1 次对话请求；测试按该时间窗计算增量，不计此前会话标题调用；不会因加载或检查历史而重复调用。

**清理**：关闭测试 tab，停止 FakeProvider、daemon 和 gateway，删除 profile。

### TC-026 Web `/rewind` 恢复历史检查点

**目标**：验证用户可列出会话检查点并将会话视图回溯到指定历史点。

**类型**：Chrome 浏览器测试 + FakeProvider + session persistence。

**Given**
- Chrome 已连接开启 session persistence 的独立 profile；当前会话至少有 3 轮已完成对话，每轮提交后均形成 checkpoint。
- 每轮内容分别含唯一标记 `rewind-round-1`、`rewind-round-2`、`rewind-round-3`；FakeProvider 为每轮返回固定回复。

**When**
1. 在 Web chat composer 执行 `/rewind`，记录输出中编号与 preview 的对应关系。
2. 确认 `#1` 对应最新检查点、`#3` 对应最旧检查点后，执行 `/rewind 3`。
3. 检查当前会话消息，再执行 `/rewind invalid` 和超出范围的编号。

**Then**
- 无参 `/rewind` 列出最近检查点，编号从最新到最旧；preview 与各轮 sentinel 对应。
- `/rewind 3` 成功后当前会话视图恢复为第一轮检查点内容；第二、三轮的消息不在当前活动视图中。
- 无效文本与越界编号返回明确用法/范围错误，不改变当前会话 head 或消息视图。
- 列表、回溯和错误输入不触发 FakeProvider 请求，不改动 MemoryService 中的手动记忆或 task 数据。

**清理**：关闭测试 tab，停止 FakeProvider、daemon 和 gateway，删除 profile。

### TC-027 Web 和 VS Code Feature Review Console 截图验收

**目标**：验证 Web 与 VS Code 对同一 Feature 快照的呈现一致，且两端 Feature Review Console 可从正式入口打开并归档真实界面证据。

**类型**：Chrome 浏览器测试 + VS Code Extension Development Host + FakeWorker + 临时 Git repo。

**Given**
- 新建权限为 `0700` 的独立 `PROFILE` 与临时 Git repo；使用 default-on `orchestration:` 配置，不设置 dispatcher 或 Feature enable flag。
- FakeWorker 使用本地 ACP fixture，不访问网络或真实模型；清单含一个可运行的 code task `T001` 和依赖它的 queued task `T002`。
- Web gateway、Web SPA 与 VS Code 扩展均构建自当前待验收 checkout，并指向相同 `PROFILE` 的 daemon sockets。

**When**
1. 在扩展仓库运行 `npm test`、`npm run typecheck`、`npm run build` 和 `bash ../goworker/specs/012-feature-orchestrator/check-fixture-sync.sh`。
2. 使用独立 profile 启动当前源码 daemon/TUI，通过 `/orchestration import <manifest.json> --confirm` 导入清单；等待 T001 到达 `awaiting_review`，记录 `feature_id` 和 `task_key`。
3. 在 Chrome 通过 Web 控制面板的 feature 行打开审查台，并直接访问 `/feature-console/<feature_id>` 确认深链路由。
4. 在同一 workspace 启动 VS Code Extension Development Host，从 feature 行运行 `GOWORKER: Open Feature Review Console`。
5. 在两端分别确认选中 T001 的待审材料，并截图保存至 `specs/012-feature-orchestrator/feature-console-web.png` 和 `specs/012-feature-orchestrator/feature-console-vscode.png`。

**Then**
- 四项自动化检查全部通过；Web 控制面板能列出 feature，深链路由返回正常页面并成功载入 Feature 快照。
- Web 与 VS Code 显示相同的 `feature_id`、标题、rollup 计数、T001/T002 状态和待审材料；T001 显示审查动作，T002 显示依赖 T001 的 queued 状态。
- 两端没有 `unknown directive` RPC 错误、断线重连循环、空白页或未结束的加载态；截图内容是实际 Feature UI，不是错误页或静态 mock。
- 两张截图位于指定路径，并能看出各自宿主（浏览器地址栏或 VS Code 工作台边框）。记录 daemon/扩展构建版本、profile 标识、feature ID 和截图路径。

**清理**：关闭 Chrome 测试 tab 与 VS Code Extension Development Host；优雅停止 gateway、TUI/daemon 和 FakeWorker；删除临时 profile、Git repo 与测试 worktree。不得复用日常 profile。

## 执行顺序与结果记录

1. 先执行 P0：TC-001 至 TC-006；失败时停止该主链路后续项。
2. 再执行会话/记忆和主要集成项：TC-007 至 TC-013。
3. Dispatcher 分支执行 Feature-only TC-014 至 TC-016；TC-014 验证默认配置下 Feature surface 与 Agent 主链路都可用。
4. 最后执行故障、协议、HTTP、生命周期和平台专项：TC-017 至 TC-023。
5. 会话命令专项执行 TC-024 至 TC-026。
6. Feature Console 发布验收执行 TC-027；先确认自动化构建门禁通过，再运行 Chrome 与 VS Code 两端并归档截图。
7. 每项记录 `PASS / FAIL / BLOCKED / NOT RUN`、运行环境/构建 tag、profile ID、FakeProvider/MCP/worker 调用计数、截图或日志路径。失败必须引用具体 TC-ID 与预期结果，不用“基本正常”代替。

## 格式依据

单条测试用例按 ISTQB 的 preconditions、inputs、actions、expected results、postconditions 组织；交互行为用 Given/When/Then 表达初始状态、动作和可观察结果。

- [ISTQB Glossary: Test Case](https://glossary.istqb.org/en_US/term/test-case?exact_matches_first=true)
- [Cucumber: Gherkin Reference](https://cucumber.io/docs/gherkin/reference/)

## 相关资料

- [Architecture](architecture.md)
- [Dispatcher](dispatcher.md)
- [MemoryService specification](../specs/010-memory-service/spec.md) 与 [quickstart](../specs/010-memory-service/quickstart.md)
- [Session security quickstart](../specs/009-session-security-engine/quickstart.md)
- [Android ACP protocol](../daemon/mobile/PROTOCOL.md)
