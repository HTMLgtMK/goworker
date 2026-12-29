# goworker Android 前端协议（ACP over 进程内管道）

Android app 是一个 **ACP Client**，goworker 是 **ACP Agent**。与 VS Code 扩展、
ZCode dispatcher 共享同一套协议语义（`ai-dispatch/protocol`），区别仅在传输层：
不 spawn 子进程，worker 经 gobind 嵌入 app 进程，本包（`daemon/mobile`）只桥接
字节流。

```
┌─────────────────────────── Android App ───────────────────────────┐
│  Kotlin ACP Client (JSON-RPC 编解码 / session 生命周期 / HITL UI)   │
│        ▲ Write(chunk)                │ OnData(chunk) ▼            │
│  ┌─────┴──────────── daemon/mobile (gobind bind 面) ────────────┐  │
│  │      io.Pipe 桥 → app.Application(WithACPConnection)         │  │
│  │      （Engine + 插件 + services）→ ACP service                │  │
│  │      → ConnectionListener（进程内管道，无 Unix socket）        │  │
│  └──────────────────────────┬───────────────────────────────────┘  │
│                             ▼                                      │
│        app-service 后端（ai-runtime Session：LLM/工具/沙箱/HITL）    │
└───────────────────────────────────────────────────────────────────┘
```

## 帧格式

换行分隔的 JSON-RPC 2.0（与 `ai-dispatch/protocol.Conn` 一致，每条消息一行）。
`Host.Write` 负责出方向定界：**一次 Write 一条完整消息**，追加 `\n`；
入方向 `OnData` 是原始字节切片，**可能含半条消息**，客户端必须按行累积组帧。

## 方法面（client → agent）

| 方法 | 说明 |
|---|---|
| `initialize` | 能力协商，首条必发；params 带 `clientCapabilities`（见下节），响应含 `agentCapabilities`（loadSession 等） |
| `session/new` | **真新建**会话，params `{cwd, mcpServers, _meta?}`；响应 `{sessionId, modes?}`。草稿审批模式可通过能力门控的 `_meta` 扩展指定，见「客户端草稿的审批模式」；不传则使用创建时的全局默认值。返回的 `sessionId` 是 `ai-session.SessionManager` 的 canonical ID，同时用于持久化、runtime、标准 ACP 和扩展协议；新会话只新增本连接的绑定，不影响既有会话或其他连接 |
| `session/load` | 按请求中的 canonical `sessionId` 恢复/重开历史会话，响应可带 `{modes?}`；归档会话只读重放；仅当 agentCapabilities 声明 `loadSession` 时可用 |
| `session/list` | 会话清单（全仓并集扫描，`updatedAt` 降序，条目含三态 `state`，见下） |
| `session/prompt` | 提交一轮对话，阻塞到回合结束返回 stop reason |
| `session/cancel` | **通知**（无响应）：取消进行中的 prompt —— Android 停止按钮发这个 |
| `session/set_mode` | 未注册（method-not-found 诚实失败） |

**会话三态（session/list 条目的 `state` 字段，Plan A3）**：

- `active` = 后端仍视为 live：有连接绑定、有在飞 run/待完成的延迟收口，或是
  当前 session。成功的事件 attach 也持有独立生命周期引用。
  字段 omitempty 兼容旧客户端（不识别的实现按无字段组收下）。
- `idle` = 无引用无在飞（收口前后过渡态）。
- `archived` = 显式归档终态（见 x-goworker/session/archive），只读保留。
- `cwd`：会话最近一次声明的执行目录——active 会话以运行时声明为最新事实；
  idle/archived 会话从持久化 workspace 记录读（重启后仍有值）。

**多会话并行语义**：ACP `sessionId` 就是 canonical session ID，不存在 transport→runtime ID 映射。同一连接可持有多个不同会话；多个连接也可绑定同一 canonical 会话。不同 session 可并行执行，单个 session 同时只接受一个 run（标准 prompt 与后台 Run 共用该执行权）。

- **按 canonical ID 路由**：`session/prompt`、`session/load` 和 `x-goworker/*` 使用请求中的同一个 `sessionId` 寻址，不使用连接级「最近活动会话」或全局 current。`session/new` 返回 manager 分配的 canonical ID，并只新增该连接对它的绑定；不会改写 ID、顶掉或解绑已有会话。对未知或已收口 ID 的 prompt 明确失败，不会悄悄路由到 current；成功 `session/load` 可重新建立可写绑定。
- **管理门禁**：`session/new` / `session/load`（可写 load 分支）/
  `x-goworker/session/archive` 是管理操作，全局互斥——并发管理操作返回
  -32000 "session busy"（瞬态，稍后重试）。管理操作不与 prompt 共用此门禁，
  因此在飞 prompt 不会阻塞新建或加载；归档只读重放不需要管理门禁。
- **CLI `/new` 与 ACP `session/new` 共用同一 `ai-session.SessionManager` 创建会话，但选择行为不同**：CLI `/new` 创建并选择新会话作为 CLI current；ACP `session/new` 创建新会话并将新 ID 绑定到响应连接，旧 ID 和其他连接绑定原样保留。
- 在 ACP `session/prompt` 中执行 `/new` 会明确报错并提示调用标准 ACP `session/new`。它不会创建会话、修改 CLI current、清空绑定或使旧 session 失效；客户端应通过 `session/new` 获得新 ID。
- 同一 runtime 的并发 prompt/后台 Run 不排队：先成功预留执行权的 run 执行，另一
  个请求失败；不同 runtime 可并行，但仍受后台 Run 的全局并发/排队限额约束。

**缺省执行域（tmp workspace，Plan A4 已知语义）**：从未声明 cwd 的会话
（`session/new` 不带 cwd、`session/load` 无声明可恢复、CLI `/new`），daemon 自动
注入 `<系统 tmp>/goworker-workspaces/<uid>/<sessionID>/`（MkdirAll 0700）作为
工具执行域——**重启即失是有意语义**（系统 tmp，避免遗留垃圾；tmp 只是执行域，
不存历史，会话数据仍在 sessions 目录）。要点：

- **显式声明始终覆盖注入**：`session/new` 的 cwd、`session/load` 的重申落到
  workspace 记录（持久事实）；注入域不写记录——清单 cwd 与重启恢复以用户
  显式声明为唯一持久事实，从未声明的会话重启后回到注入域（新建的空目录）。
- **沙箱第二边界**：配置了 `AllowedWorkDir` 的部署上，缺省执行域根自动成为
  第二放行边界（否则注入即无效标记）；显式声明越界（两个边界之外）仍拒。
- **启动迁移（一次性、幂等）**：旧布局（根槽 `current.jsonl`、根目录
  `archive/*.jsonl` 存量归档、v1 文件名/目录名错位）在 daemon 启动时自动迁入
  per-id 目录——存量归档以 `archived` 态回归 `session/list`；迁移失败条目直接
  丢弃（逐条独立，不阻断启动）。

## x-goworker 扩展协议（后台 Run 与事件流）

标准 ACP 方法面向同步交互（`session/prompt` 阻塞到回合结束）。`x-goworker/*`
是 daemon 侧的**增量扩展协议**（`x-` 前缀 = goworker 应用层扩展，与 x-device
同款先例，不进 `ai-dispatch/protocol` 标准面）：把「提交一轮对话」变成后台
Run（立即返回，不等 LLM 完成），并把会话事件流（工具调用/流式文本/审批/
run 生命周期）以持久化游标暴露给任意连接——断线重连不丢事件。

**标准方法与扩展**：不调用 x- 方法的旧客户端仍可使用标准 ACP。本文另定义
`session/request_permission` 的可选 `content` 扩展；旧客户端不发送该字段时，
原有应答方式不变，详见「agent → client」。

### 方法面

| 方法 | 方向 | 入参 | 响应 | 权限边界 |
|---|---|---|---|---|
| `x-goworker/capabilities` | 请求 | `{}` | `{methods: [...], notifications: [...]}` | 不需要（只读发现面） |
| `x-goworker/run/start` | 请求 | `{sessionId, input, requestId}` | `{runId, state}` | 可路由 session；无需 attach |
| `x-goworker/run/get` | 请求 | `{sessionId, runId}` | `{state, result?, latestSeq, replayIntegrity}` | 不需要（只读观察面） |
| `x-goworker/run/cancel` | 请求 | `{sessionId, runId}` | `{accepted}` | 可路由 session；无需 attach |
| `x-goworker/session/attach` | 请求 | `{sessionId, afterSeq, mode?}` | `{currentRun, latestSeq, replayIntegrity, tookOver?}` | 建立事件订阅和独立生命周期引用；mode 不影响操作权限 |
| `x-goworker/session/detach` | 请求 | `{sessionId, mode?}` | `{detached}` | 移除本连接的订阅及其独立引用；mode 不影响操作权限 |
| `x-goworker/session/archive` | 请求 | `{sessionId}` | `{archived}` | 可路由 session，无需 attach |
| `x-goworker/greeting/generate` | 请求 | `{draftId,cwd,locale,timezone}` | `{greetingId,greeting}` | 不需要（仅草稿，不创建会话） |
| `x-goworker/session/greeting/get` | 请求 | `{sessionId}` | `{greeting: Greeting 或 null}` | 不需要（只读） |
| `x-goworker/session/title/get` | 请求 | `{sessionId}` | `{title, titleVersion}` | 不需要（只读，支持清单 50 条之外的会话） |
| `x-goworker/session/title/set` | 请求 | `{sessionId, title}` | `{updated}` | 可路由 session，无需 attach；标题去除首尾空白，1–80 个 Unicode 字符 |
| `x-goworker/session/title/generate` | 请求 | `{sessionId}` | `{title, source}` | 可路由 session，无需 attach；按需用会话首个 user/assistant 轮生成并追加标题，标题为纯 last-wins，手动与自动生成不设优先级 |
| `x-goworker/approval/respond` | 请求 | `{sessionId, requestId, decision}` | `{accepted}` | 可路由 session，无需 attach |
| `x-goworker/session/modes` | 请求 | `{}` | `{currentModeId, availableModes}` | 不需要（只读展示面） |
| `x-goworker/session/defaults/get` | 请求 | `{}` | `{approvalMode}` | 不需要（全局只读；无需 session 或 control lease） |
| `x-goworker/session/defaults/set` | 请求 | `{approvalMode}` | `{approvalMode}` | connection-level 全局配置写授权（与 provider 写入相同）；无需 session 或 lease |
| `x-goworker/session/security/get` | 请求 | `{version, sessionId}` | `{version, sessionId, approvalMode, revision, persistenceAvailable, rules}` | 可路由 session；只读查询当前 session 安全状态 |
| `x-goworker/session/security/set` | 请求 | `{version, sessionId, expectedRevision, approvalMode}` | `{version, sessionId, approvalMode, revision}` | 可路由 session；revision CAS；模式更新对下一轮生效 |
| `x-goworker/session/security/rules/list` | 请求 | `{version, sessionId}` | `{version, sessionId, revision, rules}` | 可路由 session；只读查询当前 session 规则 |
| `x-goworker/session/security/rules/revoke` | 请求 | `{version, sessionId, ruleId, expectedRevision}` | `{version, sessionId, ruleId, revision}` | 可路由 session；revision CAS |
| `x-goworker/session/security/legacy/preview` | 请求 | `{version, sessionId}` | `{version, sessionId, candidates}` | 可路由 session；只读预览，不授予权限 |
| `x-goworker/session/security/legacy/import` | 请求 | `{version, sessionId, expectedRevision, ruleIds}` | `{version, sessionId, revision, imported}` | 可路由 session；只导入所选规则到该 session，revision CAS |
| `x-goworker/commands/list` | 请求 | `{}` | `{commands: [{name, description, source}]}` | 不需要（全局只读清单；无需 session） |
| `x-goworker/providers` | 请求 | `{}` | `{revision, current, providers}` | 不需要（只读） |
| `x-goworker/provider/detail` | 请求 | `{name}` | `{revision, current, provider}` | 不需要（只读） |
| `x-goworker/provider/current/get` | 请求 | `{}` | `{revision, current}` | 不需要（只读当前选择） |
| `x-goworker/provider/current/set` | 请求 | `{revision, provider, model}` | `{revision, current}` | connection-level 全局配置写授权 |
| `x-goworker/provider/upsert` | 请求 | `{revision, name, type, endpoint, endpointAction?, authType?, secretAction, apiKey?, models, current?}` | `{revision, current, provider}` | connection-level 全局配置写授权 |
| `x-goworker/provider/remove` | 请求 | `{revision, name}` | `{revision}` | connection-level 全局配置写授权 |
| `x-goworker/session/events` | **服务端通知** | `SessionEvent`（原样 JSON，蛇形键；逐事件投递；标题更新为 `seq:0` 的 live-only 通知，不进入回放） | — | attach 建立订阅后下行；observe/control 均可收 |
| `x-goworker/session/security/updated` | **服务端通知** | `{version, sessionId, revision}` | — | client 在 initialize 声明匹配版本的通知能力，且已 attach 订阅该 session 时下行 |

- `x-goworker/session/security/updated` 是 security 状态的**失效提示**，不是状态快照或授权凭证。payload 为 `{"version":1,"sessionId":"session-A","revision":9}`；收到后按 `sessionId` 标记状态过期；可路由该 session 的连接可重新读取安全状态，不要把通知当作当前状态。通知只在服务端后端声明支持、客户端在 initialize 明确协商支持且该连接已通过 `x-goworker/session/attach` 订阅对应 session 时发送；attach 的 observe/control 模式均可订阅。当前可依赖的通知触发操作仅包括成功的 revision-fenced approval-mode 更新和持久化 scoped-rule 撤销。命令 Allow always 和其他 security mutation 的通知目前不保证发布；客户端在自己完成授权或导入后应主动刷新，不得只依赖通知。
- session-security API 版本独立于通用 `x-goworker` 发现协议版本，当前为 `version: 1`。服务端仅在该连接具备安全状态后端时，在 initialize 的 `agentCapabilities` 中声明 `x-goworker.session-security: {"version":1}`，并把可用请求方法加入 `x-goworker/capabilities.methods`。客户端必须同时检查 initialize capability 和动态方法清单；后端缺少 legacy preview/import 等可选能力时，对应方法不会注册或列出。所有这些请求的 `sessionId` 都是 canonical session ID，服务端以请求中的 ID 路由，无需先 attach；revision 用于并发冲突检测，不是授权凭证。归档 session 只读，变更会被拒绝。写请求携带 `expectedRevision`，成功响应返回新 revision；revision 冲突时客户端应重新读取状态再决定是否重试。当前 ACP `session/security/set` 支持 `manual`、`accept_edits` 和 `auto`；服务端按 revision 持久化模式更新。
- 旧客户端忽略未知 initialize capability 即可继续使用标准 ACP；不支持或未声明 security API 的客户端不得调用这些扩展方法。服务端缺少安全后端时不会广告 capability 或方法，调用未注册方法得到 method-not-found。通知是另一项独立的客户端 opt-in：旧客户端未在 initialize 声明通知能力时不会收到通知，且 `x-goworker/capabilities.notifications` 不会列出它。客户端不要仅凭本地协议目录推断当前连接支持；必须查动态能力清单。

调用顺序示例（省略 initialize 报文；只有动态方法清单包含目标方法时才调用）：

```json
→ {"jsonrpc":"2.0","id":2,"method":"x-goworker/capabilities","params":{}}
← {"jsonrpc":"2.0","id":2,"result":{"methods":["x-goworker/session/attach","x-goworker/session/security/get","x-goworker/session/security/set"],"notifications":["x-goworker/session/events","x-goworker/session/security/updated"]}}
→ {"jsonrpc":"2.0","id":3,"method":"x-goworker/session/attach","params":{"sessionId":"session-A","afterSeq":0,"mode":"control"}}
← {"jsonrpc":"2.0","id":3,"result":{"latestSeq":12,"replayIntegrity":"complete"}}
→ {"jsonrpc":"2.0","id":4,"method":"x-goworker/session/security/get","params":{"version":1,"sessionId":"session-A"}}
← {"jsonrpc":"2.0","id":4,"result":{"version":1,"sessionId":"session-A","approvalMode":"manual","revision":7,"persistenceAvailable":true,"rules":[]}}
→ {"jsonrpc":"2.0","id":5,"method":"x-goworker/session/security/set","params":{"version":1,"sessionId":"session-A","expectedRevision":7,"approvalMode":"accept_edits"}}
← {"jsonrpc":"2.0","id":5,"result":{"version":1,"sessionId":"session-A","approvalMode":"accept_edits","revision":8}}
← {"jsonrpc":"2.0","method":"x-goworker/session/security/updated","params":{"version":1,"sessionId":"session-A","revision":8}}
```

设置模式成功后，已经开始执行的 Run 继续使用执行开始时捕获的安全状态；仍在等待的 Run 使用实际执行时的最新安全状态。遇到 stale revision 时先重新读取状态，不要用旧值盲目重试。旧版本服务端可能同样声明 session-security version 1，但拒绝 `accept_edits`；客户端必须以实际请求结果为准，失败时保留原模式并提示不支持，不能仅凭版本号假定设置成功。legacy preview 只展示候选项；客户端明确选择候选 ID 后，才可用当前 revision 调用 legacy/import，导入结果仅归属请求中的 session，原全局配置不变。

#### 审批模式与风险分流

`approvalMode` 是 session 级设置，不能与下面的旧 `sandbox.mode` 混为一谈。三种模式都先执行硬拒绝、宿主范围和 `strict` / `readonly` 限制；显式强制人工的策略优先于 session 授权。适用的 session 授权必须匹配工具、范围、风险和副作用，不能越过这些限制。`strict` / `readonly` 下，缺少宿主可信能力和副作用证明的外部工具一律拒绝，即使工具声明风险为 `low`；普通模式仍按声明分流。

| session `approvalMode` | 没有命中更高优先级策略或有效授权时 |
|---|---|
| `manual` | 确定性低风险操作可放行；其余操作请求人工审批。普通 `requires_permission` 声明也请求人工。 |
| `accept_edits` | 根据最终风险等级和服务端配置的 reviewer 区间，选择确定性放行、reviewer 或人工审批，见下表。普通 `requires_permission` 不再无条件转人工；明确的 `always_hitl` 仍要求人工。 |
| `auto` | 确定性低风险操作可放行，其余交 reviewer；明确强制人工的操作直接拒绝，不弹人工审批。 |

`accept_edits` 的风险包含策略评估与副作用带来的风险下限，不一定等于工具声明的等级：

| 最终风险 / 操作 | 处理方式 |
|---|---|
| 低于 `reviewer_min_risk` 的普通有界操作 | 确定性放行 |
| `[reviewer_min_risk, reviewer_max_risk]` 闭区间内 | 交给 reviewer |
| 高于 `reviewer_max_risk`，或 `unclassified` / `reserved` | 请求人工审批 |
| 复杂或无法限定范围的 shell，风险不高于上界 | 交给 reviewer，即使低于下界也不直接放行 |

以上是前置约束和有效授权之后的分流，不是客户端自行批准工具的依据。宿主可信结构化文件能力的敏感路径写操作始终请求人工，已有 session grant 不能覆盖；文件操作未经宿主声明或无法验证时按 `unclassified` 处理。这不改变 MCP/设备工具按自报等级分流的约定。reviewer 只有明确的 `allow` 才放行；`deny`、`uncertain`、无效响应、超时或不可用都直接拒绝，**不转人工**。实际结果以服务端的审批请求、事件和工具结果为准。

服务端在 `<configDir>/config.yaml` 中配置区间，与 `reviewer` 和 `session` 同级；两项默认均为 `medium`：

```yaml
session:
  default_approval_mode: accept_edits
sandbox:
  reviewer_min_risk: medium
  reviewer_max_risk: medium
```

上下界只接受 `benign`、`low`、`medium`、`elevated`、`high`、`critical`，且下界不能高于上界；字段省略时各自默认为 `medium`，显式空字符串、`null`、非法类型或其他非法值会导致配置加载失败。旧的 `sandbox.auto_max_risk` 已删除，残留该字段会报错，须删除并迁移到新字段。两个阈值只控制 session `accept_edits`，旧 `sandbox.mode: auto` 固定放行 `low` 及以下、更高风险走人工，不调用 reviewer。每个 Run 在开始时捕获审批模式和配置快照，后续变更不影响该 Run。

#### Auto / Accept Edits reviewer：服务端配置

Reviewer 使用服务端配置，不是 ACP 请求参数。**默认无需添加 `reviewer`**：Auto 和 Accept Edits 在每个 Run 开始时复用该 Run 配置快照中的当前聊天 provider 和 model，使用独立审查请求；切换聊天 provider/model 后，后续 Run 的 reviewer 随之切换，已开始的 Run 不变。默认审查限额为 15 秒、输入 4096 字节、输出 1024 字节、并发 2。

要使用不同的模型或已注册服务，在传给 `NewHost(configDir, callbacks)` 的 `<configDir>/config.yaml` 中配置如下，`reviewer` 与 `llm` 同级。连接信息和密钥只在 `llm.providers` 中配置一次：

```yaml
llm:
  current:
    provider: openai
    model: chat-model
  providers:
    openai:
      type: openai
      endpoint: https://api.example.com/v1
      api_key: "<YOUR_API_KEY>"
      models:
        chat-model: {}
        reviewer-model: {}

reviewer:
  provider_name: openai
  model: reviewer-model
  # 可选：自定义时四项都要填正数
  # timeout_seconds: 15
  # max_input_bytes: 4096
  # max_output_bytes: 1024
  # max_concurrent: 2
```

`provider_name` 和 `model` 必须同时填写，分别指向 `llm.providers` 中的 provider 和该 provider 的模型；只填一个会校验失败。两者都不配置时才跟随聊天选择。显式选择后，切换聊天 provider/model 不会影响 reviewer；引用的 provider 或模型被移除时审查失败并拒绝，不会回退到聊天模型。修改配置文件后应重新启动 Host。

`timeout_seconds` 是单次审查的总超时（含并发排队和可能的降级请求），`max_input_bytes` 限制待审操作文本的字节数，`max_output_bytes` 在工具模式下限制决策工具参数与附带文本的总字节数，在 JSON 降级模式下限制响应文本的字节数，`max_concurrent` 限制并发审查数。注册表方式未填写四项限额时使用上面的默认值；自定义时四项都必须填写正数。旧版内联 `reviewer.provider` 对象仍然兼容，须配合 `model` 和四项正数限额，不能与 `provider_name` 混用。密钥是敏感信息，应保存在应用私有目录，不能照抄占位符或提交到版本库。

Reviewer 默认要求模型通过唯一的虚拟工具 `submit_review` 提交决策；该工具不会执行真实操作。本地只接受一次工具调用中的合法 verdict。仅当 provider 返回 HTTP 400 且错误信息明确表明工具调用或强制工具选择不受支持时，才在同一超时和并发额度内重试一次纯 JSON 请求；不暴露工具，要求返回仅含 `verdict` 的 JSON 对象。降级响应也必须正常结束、没有工具调用，且严格符合字段、取值和大小限制。首次请求成功但响应格式异常、其他错误或超时不会触发降级；降级失败直接拒绝，不再重试。无法识别的不支持错误也会直接拒绝。

JSON 模式和禁用工具的设置并非所有 provider 都支持；Anthropic 的 JSON 模式依靠指令而非强制 schema。部分 Anthropic 模型不支持强制工具调用；支持的模型强制调用时可能跳过 thinking，选模型时应考虑审查质量。工具 schema 和 JSON 格式约束都不能保证决策正确。

Auto 和 Accept Edits 的 reviewer 审查命令时发送完整命令，审查其他工具时发送工具名、描述和完整参数。它们可能包含秘密，远端可能留存并产生费用；输入超限、服务故障、超时或输出无效均拒绝操作，不回退人工审批。

#### Session security：客户端实现要点

- `approvalMode` 与 `sandbox.mode`、`x-goworker/session/modes` 的 provider/model 选择是三件事。新 session 默认使用 `session.default_approval_mode`（未配置为 `manual`）；控制面接受 `manual`、`accept_edits` 和 `auto`。Auto 和 Accept Edits 对需要审查的命令发送完整命令，对外部工具发送工具名、描述和完整调用参数给独立 reviewer；这些数据可能包含秘密并由远程服务留存，也可能产生费用，应在启用前提示用户。超出 reviewer 输入上限时拒绝，不截断后审批。reviewer 缺失、拒绝或失败时直接拒绝，不弹人工审批。该策略不是 OS 沙箱，实际文件、网络和设备边界由工具宿主负责。
- `get` / `rules/list` 的 `rules` 是当前 session 的授权数组，每项包含 `id`、`origin`（`manual` 或 `legacy_import`）、`toolId`、`scope`（JSON 对象）、`risk`，以及可选 `sourceRuleId`、`effects`、`createdAt`。客户端应展示完整 scope、风险和副作用，不要把 `id`、工具名或 risk 单独当作授权范围。`sourceRuleId` 是旧规则来源 ID；撤销用的是 session 规则的 `id`。
- 命令授权的 scope 示例为 `{"kind":"command_tokens","tokens":["git","status"]}`，表示精确命令 token 序列，不是任意字符串前缀；复杂 shell、引号、转义及不支持的空白无法安全表达为持久命令授权。是否显示 Allow always 以服务端本次审批 `options` 为准，不由客户端推测；强制人工、无法持久化或作用域不可信时不可提供。成功持久化的本轮授权可供同一 Run 后续调用使用；外部导入和撤销按下一轮快照生效。
- `persistenceAvailable` 是服务端返回的持久化能力字段，不是客户端自行推断的状态。为 `false` 时审批模式及 revision 只保存在该内存 session 中，重启后不会恢复；切换模式仍可用，但持久化规则的添加、导入和撤销不可用。
- `legacy/preview` 的 candidate 包含 `id`、`source`（`sandbox.allow_rules` 或 `sandbox.tool_allow_rules`）、`importable`，还可能有 `commandPrefix`、`toolId`、`scope`、`risk`、`effects`、`reason`。展示原因及完整范围；`importable:false` 不可选择。导入时服务端重新验证；旧命令前缀仅在可安全表达时收窄为精确 token 序列，旧工具 key 当前不可导入。预览不授予权限。
- `legacy/import` 的 `ruleIds` 接受 1–256 个不重复 ID，使用最近一次读取到的 `expectedRevision`。响应中 `imported` 的每项含 `sourceRuleId`、新 session `ruleId`，重复导入时可能带 `deduplicated:true`。多条导入不是全有或全无：校验后的逐条持久化过程中仍可能部分成功；发生错误后重新 `get` / `rules/list` 和 preview，再决定是否重试。跨 session 的规则不会自动复制。
- 查询和修改无需 attach；revision 用于并发冲突检测。归档或无运行时/持久存储的会话可能拒绝安全状态操作；不要承诺归档后仍能通过此 API 读取规则。持久化安全记录损坏或存储处于不确定状态时，`get` / `rules/list` 返回错误，不应把错误当成 revision 0 的正常空状态；执行侧仍回退 manual 且不加载授权规则。

规则预览、导入和撤销示例（ID 仅作示意；前提是方法均在本连接的动态清单中，且 session-A 可路由）：

```json
→ {"jsonrpc":"2.0","id":6,"method":"x-goworker/session/security/legacy/preview","params":{"version":1,"sessionId":"session-A"}}
← {"jsonrpc":"2.0","id":6,"result":{"version":1,"sessionId":"session-A","candidates":[{"id":"legacy-example","source":"sandbox.allow_rules","commandPrefix":["git","status"],"toolId":"bash","scope":{"kind":"command_tokens","tokens":["git","status"]},"risk":"low","effects":["file_read"],"importable":true,"reason":"legacy prefix will be narrowed to this exact command token sequence"}]}}
→ {"jsonrpc":"2.0","id":7,"method":"x-goworker/session/security/legacy/import","params":{"version":1,"sessionId":"session-A","expectedRevision":8,"ruleIds":["legacy-example"]}}
← {"jsonrpc":"2.0","id":7,"result":{"version":1,"sessionId":"session-A","revision":9,"imported":[{"sourceRuleId":"legacy-example","ruleId":"import_legacy-example"}]}}
→ {"jsonrpc":"2.0","id":8,"method":"x-goworker/session/security/rules/list","params":{"version":1,"sessionId":"session-A"}}
← {"jsonrpc":"2.0","id":8,"result":{"version":1,"sessionId":"session-A","revision":9,"rules":[{"id":"import_legacy-example","origin":"legacy_import","sourceRuleId":"legacy-example","toolId":"bash","scope":{"kind":"command_tokens","tokens":["git","status"]},"risk":"low","effects":["file_read"],"createdAt":"2026-01-01T00:00:00Z"}]}}
→ {"jsonrpc":"2.0","id":9,"method":"x-goworker/session/security/rules/revoke","params":{"version":1,"sessionId":"session-A","ruleId":"import_legacy-example","expectedRevision":9}}
← {"jsonrpc":"2.0","id":9,"result":{"version":1,"sessionId":"session-A","ruleId":"import_legacy-example","revision":10}}
```

实际 revision、ID、候选项和时间都以服务端响应为准；通知与请求响应的到达顺序不作为同步保证。

- **`x-goworker/commands/list`** 返回 daemon 全局 slash command 清单，不依赖 session，也不需要先调用 `session/new`。`name` 不含前导 `/`；别名展开为独立条目，描述为 `(alias of /主命令)`；`source` 为 `daemon`。其条目与会话收到的 `available_commands_update.availableCommands` 完全一致，可用于新建会话前的草稿输入框补全。仅限本地 CLI 的适配命令（如 `/greeting`、`/resume`、`/cron`、`/security`）及其别名不会下发；ACP 客户端应使用对应协议方法。
- 客户端先检查 initialize 的 `agentCapabilities.x-goworker.version`，再读
  `x-goworker/capabilities.methods`；只有方法清单包含 `x-goworker/commands/list` 时才调用。
  方法未列出时，不要探测调用。
- **`/auto` 和 `/manual`** 切换当前 session 的审批模式，沿用 security revision，成功后对下一轮 Run 生效。ACP 不需要先 attach。`/security mode <manual|accept_edits|auto>` 可在 CLI 草稿中选择创建模式；对现有 CLI session 使用 `/security mode <manual|accept_edits|auto> <revision>` 做 revision-fenced 更新。CLI 草稿执行命令只设置草稿字段，不创建 session；首条真实 prompt 创建 session 时应用该选择，失败则保留草稿并且不提交 prompt。`/new` 重置草稿选择。`/security take-control` 和 `/security release` 仅为兼容保留，均不改变任何权限或订阅。

### 客户端草稿的审批模式

客户端的草稿保存在客户端，不需要先创建服务端 session。显式选择 `manual`、`accept_edits` 或 `auto` 时，检查 initialize 响应的 `agentCapabilities["x-goworker.session-create"].version == 1`，然后在标准 `session/new` 的 `_meta` 中传入：

```json
← {"jsonrpc":"2.0","id":1,"result":{"agentCapabilities":{"x-goworker.session-create":{"version":1}}}}
→ {"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace","mcpServers":[],"_meta":{"x-goworker.session-create":{"version":1,"approvalMode":"auto"}}}}
← {"jsonrpc":"2.0","id":2,"result":{"sessionId":"实际服务端返回的ID"}}
```

服务端在发布 runtime、接纳首轮 Run 之前初始化该模式；有持久化时随 session 保存，重载不重新套用默认值。此扩展只控制本次创建，不改变全局默认值。客户端未指定时省略整个 `x-goworker.session-create` 项，服务端在创建时读取当前全局默认；之前 `defaults/get` 的结果可能已经过期。扩展项一旦提供，`version` 和 `approvalMode` 必须齐全且有效；null、空值和未知版本均报错，不会创建 session。其他 `_meta` 扩展不受影响。

`x-goworker.session-create` 是 initialize 的 agent capability，不需要客户端在 `clientCapabilities` 中声明；它不是独立 JSON-RPC 方法，也不会出现在 `x-goworker/capabilities.methods` 中。

旧服务端可能忽略未知 `_meta`，因此客户端**必须先检查 capability 和版本**。服务端未声明支持时，不能发送显式选择后假定生效；应保留草稿并提示不支持，不能在创建后再 set 冒充等价方案——其他连接可能抢先启动 Run。旧客户端不发送扩展时保持原有默认行为。创建成功后要更改已有 session，仍使用 revision-fenced `session/security/set`，只影响后续 Run。

- **`x-goworker/session/defaults/get`** 返回查询时新 session 的全局默认审批模式，无需创建 session 或持有 lease。客户端先通过 `x-goworker/capabilities.methods` 检查方法是否存在；无该方法时不应假设服务端默认值。配置省略时服务端明确返回 `manual`。该结果不是已有 session 的模式，也不会覆盖草稿的显式选择；配置可能在创建前变化，需要最新值时重新查询。当前没有全局默认值变更通知。

```json
→ {"jsonrpc":"2.0","id":10,"method":"x-goworker/session/defaults/get","params":{}}
← {"jsonrpc":"2.0","id":10,"result":{"approvalMode":"auto"}}
→ {"jsonrpc":"2.0","id":11,"method":"x-goworker/session/defaults/set","params":{"approvalMode":"manual"}}
← {"jsonrpc":"2.0","id":11,"result":{"approvalMode":"manual"}}
```

- **`x-goworker/session/defaults/set`** 原子保存全局配置 `session.default_approval_mode`，只接受 `manual`、`accept_edits` 或 `auto`；缺失、空值和其他值均拒绝。保存失败不会发布新默认值。无需 session 或 control lease，但需要与 provider 写入相同的 connection-level 全局配置写授权。私有 Unix socket 默认信任本地连接；Mobile Host 对自己创建的进程内管道显式授权；其他注入连接默认拒绝。未授权或没有可写配置后端时方法不会注册或出现在动态清单中。并发写入按服务端提交顺序 last-writer-wins，不使用 revision。成功响应是本次写入的值，之后可能被其他写入覆盖；需要最新值时重新 `get`。当前没有全局默认值变更通知。

- 新 session 默认使用配置 `session.default_approval_mode`（`manual`、`accept_edits` 或 `auto`；省略为 `manual`）。CLI 或客户端草稿显式指定的模式优先。默认值在创建时确定，之后修改配置不影响已有 session；加载旧 session 也不会重新套用当前默认值。无持久化时模式仅保存在该内存 session 中。

- **`state` 取值**：`queued` / `running` / `waiting_input`（HITL 等审批）/
  `waiting_capability`（设备工具等重绑）/ `completed` / `failed` /
  `cancelled`。
- **`requestId` 是幂等键，与 JSON-RPC id 不同**：连接断开后客户端不知道
  run/start 是否成功时，用**同一个 requestId** 重试——daemon 返回原 runId
  与该 run 的当前状态快照，绝不创建第二个 Run。requestId 缺省/空串被 -32000
  拒绝（放弃幂等键 = 放弃重试保护）。注意 `approval/respond` 里的
  `requestId` 寻址的是**待决审批**（`permission.requested` 事件 payload 的
  `id` 字段，`req-N` 命名空间），与 run/start 的 requestId 是两个命名空间。
- **run/start 立即返回**：Run 被接受并持久化登记后即响应（提交时 state 恒
  `queued`），不等 LLM 完成；后续进展经 `x-goworker/session/events` 或
  run/get 观察。
- **`x-goworker/session/archive`（Plan A3）= 显式归档终态**：
  - 语义：把会话落为 `archived` 终态（session/list 立即反映）——**只读保留、
    不可逆、无 unarchive**。归档后 `session/load` 仍可只读重放历史；prompt 与
    run/start 一律拒绝（写提交面同源执法，-32000，文案含 `archived`/
    `read-only`），无论该连接此前是否 load 过它；run/cancel、run/get、attach
    等只读/终态管理面照常可用（只读保留 ≠ 下线不可触达）。
  - 归档与同会话短提交串行化；归档也是管理操作，受全局管理门禁（满即 -32000 "session busy"）。
  - run 在飞 → -32000 busy（文案含 `busy`）：在飞 run 即事实活跃，等 run 终态
    后重试；终态与在飞 run 并存会让只读执法与事件流失真。
  - 绑定中的会话**允许**归档：绑定保留、prompt 转只读拒绝、引用归零后由
    daemon 正常收口（数据保留）。
- **错误约定**：沿用 -32000 + 明确文案（不新增标准错误码）。游标超前 → 文案含 `cursor expired`；未知 run → 文案含 `not found`。

### 事件订阅与多客户端操作

session control lease 已移除。合法连接可以直接操作可路由的 session，不必先 attach；多个连接可同时操作同一 session。`attach` 只建立事件回放与实时订阅，并持有独立的 session 生命周期引用。

- `mode:"control"`、`mode:"observe"` 和省略 mode 仅为 wire 兼容，行为相同。**observe 不代表只读，也不限制 run、审批或安全状态操作。** `tookOver` 不再为 true，通常省略。
- detach 或连接关闭只释放该连接的订阅引用，不影响其他连接，也不释放本连接通过 `session/new` / `session/load` 持有的独立引用。已接受的后台 Run 不因断连取消。
- 审批以服务端记录的归属为准，跨 session、重复和迟到的应答被拒绝；首个有效决策生效。安全状态更新仍受 revision CAS 约束；同 session 只允许一个活动 Run，幂等键按 `(sessionId, requestId)` 生效。
- 这是单用户 daemon 的信任模型，不提供基于身份的 session 只读或多用户授权。Provider 和全局配置写入仍由独立的连接级 authorizer 控制。

### attach：原子 Replay+Live 与 latestSeq 语义

- `attach {sessionId, afterSeq}` **原子建立「回放 + 实时」订阅**：先重放
  `(afterSeq, latest]` 的持久化事件，再无缝续上此后实时产生的事件——无缺、
  无重、无乱序。`afterSeq` 是客户端已确认游标（0 = 从保留最早开始）。
- **`replayIntegrity` 是回放完整性三态**（attach 响应与 run/get 响应均携带，
  取值 `complete` / `unknown` / `incomplete`；I4 修正后替代旧 `eventsComplete`
  布尔——布尔在 daemon 重启后失真：旧纪元的落盘失败不延续，新进程恒报「完
  整」）：
  - `complete` = daemon 本进程未观察到任何事件写侧失败，且无可疑历史（空
    历史/纯内存）——本进程观察面即全部；
  - `unknown` = journal 存在跨进程纪元的既有历史（daemon 重启后 attach 到旧
    会话即此形态），旧纪元内是否发生过落盘失败无从验证——诚实优先，客户端
    按「可能缺段」消费或按 `afterSeq:0` 全量重放后自行核对终态；
  - `incomplete` = 本进程发生过事件落盘失败（关键事件 durable-first 拒绝，
    或高频 delta 合并落盘失败——重放缺 delta 段），粘滞标记，不因后续成功
    翻回。
  非 `complete` 时**不得把收到的事件当完整历史**。
- **标题更新不回放**：`session.title.updated` 是 `seq:0` 的 live-only 通知，payload 为 `{title, source, titleVersion}`，不进入事件 journal，也不推进 `latestSeq` 或客户端游标。`session/list` 的每项和 `title/get` 快照都携带 `titleVersion`；清单最多 50 条，任意会话使用 `title/get`。
- **标题版本合并**：每次成功追加标题，版本按该会话持久化顺序递增；旧记录及首条用户消息回退标题的版本为 0。客户端先 attach 再获取 `title/get`，为每个会话维护独立的「已初始化」标记和版本：未初始化时接受首个快照或事件，即使版本为 0；之后通常只接受版本严格更大的快照或事件。**唯一例外**：已初始化的标题为空、版本为 0，收到非空标题的版本 0 快照时应接受（首条消息可能在空快照之后才落盘）；反向的空快照不得覆盖已有非空标题。回退标题不是标题更新事件；初始标题为空时，首轮结束后应重新读取 `title/get` 或刷新清单。快照与事件可能任意顺序到达，断线重连后重新 attach 并读取快照。`title/set` 和 `title/generate` 的响应不是带版本的快照，不要用响应中的标题覆盖已有状态；通过事件或 `title/get` 更新。忽略版本的旧客户端仍可能显示乱序通知中的过期标题。
- **响应的 `latestSeq` 仅描述 attach 时刻事件流的位置，不是游标授权**：
  客户端不得把本地游标直接跳到 latestSeq——只有真正应用了对应事件之后，
  才能按逐事件 `seq` 推进本地 cursor。
- 游标超前保留窗口 → -32000（文案含 `cursor expired`），订阅不建立；客户端
  修正游标（或按 0 全量重放）后重新 attach。attach 失败（会话/游标校验）时
  该连接的既有订阅与生命周期引用 **原样保持**——换代只在订阅建立成功后
  提交。
- **run/start|status|cancel 与 attach 按 sessionId 寻址**（C3 修正，不再限当
  前会话）——**多 Session 路由**：x-goworker 方法寻址**任意已注册会话**
  （daemon 侧会话注册表权威，不限当前会话；标准面行为不变）。会话在引用归零
  （绑定解除且无在飞 run）后从注册表**收口**——此后对已收口旧 sessionId 或
  任意未注册 id 的 x-goworker 寻址
  **诚实失败**：-32000（文案含 `session not found`），历史走
  `session/load` 重开或只读重放。分工：`session/load` = 历史对话重放/重开，
  `x-goworker/session/attach` = 事件游标（Replay+Live）。`requestId` 幂等键
  按 (sessionId, requestId) 组合寻址，幂等作用域是**会话**：同会话同键同
  input 重试返回原 run、同键不同 input 返回 -32000 显式冲突；不同会话各自
  局部递增的 requestId 互不影响（跨会话复用同一 requestId 是两个独立操作，
  组合键保证绝不误返他会话的 run）。
- 同连接重复 attach 同一会话 = **换代**：旧订阅收掉、按本次 afterSeq 重建，
  每连接每会话至多一条事件流；`detach` 或断连收掉订阅。
- **与标准方法的共存语义**：`x-goworker/run/start` 与标准
  `session/prompt` 最终都通过同一 runtime 的 SessionManager 预留执行权。该
  runtime 已有活动 run 时，竞争的 prompt 或 run/start 会被拒绝，不会等待/排队；
  反之先进入的 prompt 或后台 Run 也不会被后来的同会话请求并发执行。它们不共享
  ACP 前端的 session 管理门禁，但共享 per-runtime 单活动 run 限制。

### 事件语义（逐事件投递与断点恢复）

`x-goworker/session/events` 下行的普通 `SessionEvent` 均为**单条逐事件**形状：
`seq` 即该事件自身序号，wire 上单条与批次不可区分，不存在批量/聚合形态。
标题更新是例外：使用 `seq:0` 的 live-only 通知，不进入回放游标。
高频 delta（`text.delta` / `thinking.delta` / `usage.progress`）在**持久化侧**按窗（50ms/4KB）合并为批次
记录以压缩落盘条数，但批次只存在于存储面——服务端回放时把批次展开为原始
per-seq 事件后逐条下行，与实时流形状完全一致。

- **游标只按普通事件推进**：客户端仅对 `seq > 0` 的事件逐条推进本地 cursor；`seq:0` 的标题 live 通知不得推进游标。禁止按 `latestSeq` 批量前移。
- **断点恢复精确到 seq**：断线重连 `attach(afterSeq=N)` 时，服务端重放所有
  `seq > N` 的事件——合并批次内 `seq > N` 的部分逐条重发、`seq <= N` 的部分
  不再重发，不重复、不丢失（游标停在批次中间也能精确续传）。

### Auto / Accept Edits 工具决策事件

启用 Run 事件流时，Auto 和 Accept Edits 模式下的非人工工具前置授权结果通过 `x-goworker/session/events` 投递：确定性策略决策和 reviewer 审查结果会产生 `security.auto_decision`。Accept Edits 路由到人工审批的请求不产生该事件，仍使用 `permission.requested` / `permission.resolved` 表示请求和人工响应：

```json
{"jsonrpc":"2.0","method":"x-goworker/session/events","params":{"session_id":"session-A","run_id":"run-001","seq":42,"type":"security.auto_decision","time":"2026-12-02T12:00:00Z","payload":{"tool_call_id":"call-123","tool_name":"sys_camera","decision":"deny","source":"reviewer","reason_code":"reviewer_error"}}}
```

- `decision` 为 `allow` 或 `deny`。这是执行**之前**的授权结果；`allow` 不代表工具已执行或执行成功，执行结果另见 `tool_result`。
- `source` 为 `policy`（规则、边界和输入校验）或 `reviewer`（进入 reviewer 审查路径）。`reviewer` 也包括 reviewer 不可用的情况，不代表模型一定收到请求。
- `reason_code` 是机器可读原因码。reviewer 路径包括 `reviewer_allow`、`reviewer_deny`、`reviewer_uncertain`、`reviewer_invalid_verdict`、`reviewer_unavailable`、`reviewer_error` 和 `reviewer_resolution_failed`；规则原因码可能扩展，客户端遇到未知值应回退到通用展示。
- `tool_call_id` 和 `tool_name` 在无法识别工具时可能缺省。按 `tool_call_id` 关联工具调用，并容忍决策事件与 `tool_call` 的到达顺序不同。事件只携带工具标识和原因码，不携带工具参数、命令或模型原始回复；工具名称和 ID 本身仍是元数据。
- Manual 不发送此事件。Accept Edits 仅对确定性策略决策和 reviewer 结果发送此事件；进入人工审批时改由 `permission.requested` / `permission.resolved` 表示。它是 Run 关键事件，支持 `attach` 游标回放；事件持久化或发布失败不改变授权结果，也不保证该事件能被观察到。应结合 `replayIntegrity` 判断历史是否完整，不能把事件流当成独立的安全审计保证。

### 交互示例（对齐总方案 §7，键名为 daemon 实际 wire 形状）

```json
→ {"jsonrpc":"2.0","id":1,"method":"x-goworker/run/start","params":{"sessionId":"session-A","input":"分析当前项目架构","requestId":"client-req-001"}}
← {"jsonrpc":"2.0","id":1,"result":{"runId":"run-001","state":"queued"}}
← {"jsonrpc":"2.0","method":"x-goworker/session/events","params":{"session_id":"…","run_id":"run-001","seq":1,"type":"run.started","time":"…","payload":{"state":"running"}}}
```

断线重连（从 `permission.requested` 事件 payload 的 `id` 取审批 requestID）：

```json
→ {"jsonrpc":"2.0","id":2,"method":"x-goworker/session/attach","params":{"sessionId":"session-A","afterSeq":120,"mode":"control"}}
← {"jsonrpc":"2.0","id":2,"result":{"currentRun":{"runId":"run-001","state":"waiting_input"},"latestSeq":145,"replayIntegrity":"unknown"}}
→ {"jsonrpc":"2.0","id":3,"method":"x-goworker/approval/respond","params":{"sessionId":"session-A","requestId":"req-7","decision":{"interrupt_id":"req-7","type":"approve"}}}
← {"jsonrpc":"2.0","id":3,"result":{"accepted":true}}
```

- **`x-goworker/session/modes`（Plan B 任务3）**：数据源 cfg.LLM providers
  （`currentModeId` = current provider），纯展示面，无门禁。
- **Provider 管理面（连接级授权 + revision 乐观并发）**：`providers`/`provider/detail` 返回
  全局 Provider 注册表与 `current {provider, model}`；模型属性
  （`name`（可选展示名；客户端可在缺省时显示模型 ID）/`contextWindow`/`thinking`/`maxTokens`）
  挂在每个 model 条目下，models 的 JSON key 是模型 ID（身份）。
  **写权限由独立的连接级授权决定**：每条 ACP 连接由服务端注入的
  `ProviderWriteAuthorizer(connectionID)` 单独授权；未授权连接的
  `provider/current/set`、`provider/upsert`、`provider/remove` 不注册，也不会出现在
  该连接的 `x-goworker/capabilities` 方法清单中。调用未注册方法得到 method-not-found。
  revision 只做并发冲突检测，绝不是授权凭证；即使能操作某个 session 或拿到最新 revision，也不会因此获得 Provider 写权。读取方法仍可单独发现与调用。
  默认信任路径是 daemon 自己创建的 Unix socket（socket mode 0600；新建父目录 0700，
  按单用户本机信任模型视为本地可信）；经 `WithACPConnection` 注入的 pipe/其他来源
  缺少可验证的 peer identity，默认拒绝 Provider 写操作。仓库内 Android `mobile.Host`
  只把自己创建并持有的进程内管道视为可信，并显式启用写授权。其他宿主可通过
  `app.WithACPProviderWriteAuthorizer` 注入逐连接策略；授权仅基于宿主实际信任的
  连接身份/传输事实，不能把客户端自报字段当身份。
  模型切换走 `provider/current/set`（高频操作，不扛整个 upsert）：带读取时的
  `revision` 切换到已注册的 `{provider, model}`，同一事务内校验模型归属。
  已授权写操作（current/set、upsert、remove）必须携带读取时的 `revision`，
  版本不匹配返回 -32000（文案含 revision/conflict），不执行变更。约束：不允许
  删除 current provider、不允许空 `models`、`current.model` 必须属于对应
  provider——切换与删除在同一笔提交中原子完成。`secretAction` 三态：
  `keep`（保留现有 key，不可携带 apiKey）/ `replace`（必携新 key）/ `clear`
  （清除）；**明文 key 永不出现在任何响应中**（仅 `hasApiKey` 状态位）。API
  key 写入即时持久化，运行中 Run 使用启动时的配置快照不受影响，下一轮 Run 生效。
  `endpointAction` 可选为 `keep` 或 `replace`：`keep` 保留现有 endpoint，不能用于新建
  Provider；`replace` 将 `endpoint` 作为真实值写入。旧客户端省略该字段时维持兼容语义：
  对已有 Provider，若 `endpoint` 等于读取时返回的脱敏值，则视为 round-trip 并保留原值；
  否则视为替换。由于该脱敏值也可能是合法真实 URL（如路径恰为 `/%5Bredacted%5D`），
  新客户端必须在有意设置此类值时传 `endpointAction: "replace"`，不能依赖字段省略。

### 能力通告与降级（两阶段发现）

**initialize 通告 + ready 后动态发现**，与 x-device 的"声明后探测"同型：

1. **握手通告**：daemon 在 initialize 响应的 `agentCapabilities` 中声明
   `x-goworker: {version: 1}`（发现协议版本）。未声明即视为对端无此扩展
   （老 daemon / stdio worker 形态），客户端不要假设方法存在。
2. **动态发现**：initialize 响应收到后调用 `x-goworker/capabilities`，daemon
   返回**本连接实际可用**的方法与通知清单——清单来自连接级注册表，与真实
   注册同源：后端接口缺失或授权缺失的方法不注册、不列出（如无 RunControlSource 时无
   run/* 方法，无 ProviderControl 时无 provider 方法；Provider 写授权缺失时只省略
   provider 写方法）。客户端按发现结果启用功能，发现清单不构成授权；Provider 写授权仍在服务端执行。
3. **降级路径**：initialize 未声明 x-goworker 时，旧客户端可保留试探性 attach
   （吃 `-32601` 即回退纯标准面：prompt 阻塞语义 + session/update 流）；新实现以
   握手通告为准，不做方法级试探。对于无 `x-goworker/commands/list` 的旧 daemon / 较早
   版本，客户端不要发起该请求；等创建会话后使用标准 ACP 的
   `available_commands_update` 填充或更新补全清单。若该 session 尚未推送命令清单，
   草稿阶段保持无命令补全即可，不能把 `-32601` 当成空清单覆盖缓存。

`version: 1` 定义发现协议本身的兼容性；方法清单向后兼容地增删，未知方法由
客户端忽略，不因增方法升版本。已知方法目录的唯一事实源是
`daemon/xgoworker/protocol`（gomobile 侧 `mobile.XGWorkerMethod*` 导出同一
目录），**本地目录 ≠ 当前端支持**——运行时可用性以发现响应为准。

## 能力协商（initialize）

完整报文示例（客户端视角，逐字段可抄）：

```json
→ {"jsonrpc":"2.0","id":1,"method":"initialize","params":{
     "protocolVersion":1,
     "clientCapabilities":{"mobile":true,"x-device":{"tools":true},"x-goworker.session-security-notifications":{"version":1}}
   }}
← {"jsonrpc":"2.0","id":1,"result":{
     "protocolVersion":1,
     "agentCapabilities":{"loadSession":true,"x-goworker":{"version":1},"x-goworker.session-security":{"version":1},"x-goworker.session-create":{"version":1}}
   }}
```

`x-goworker.session-security` 只会在当前连接的安全状态后端可用时出现。initialize 响应后仍须调用 `x-goworker/capabilities` 并检查实际注册的方法；此 capability 只表示后端支持，不是授权凭证。

**clientCapabilities（client 声明）**

- `mobile: true` 表示该 ACP 连接运行在受限移动端环境。该连接的 `session/prompt` 与
  `x-goworker/run/start` 不注册 runtime 默认的 `bash`、`read_file`、`write_file` 工具；
  其他连接不受影响。插件工具、MCP 工具及 `x-device` 设备工具仍按原能力协商提供，
  即使它们与默认工具同名也不会被误过滤。仅 JSON boolean `true` 生效，缺失、false
  或其他 JSON 类型均按普通客户端处理。每次建立 ACP 连接都要重新声明；这是客户端
  能力声明，不是授权凭证或安全隔离机制。`mobile` 与 `x-device` 相互独立：不需要
  设备工具的客户端可以只声明 `{"mobile":true}`。
- `x-device` key 存在性即门控，value 当前不解析。`{"x-device":{"tools":true}}`
  是现行声明形状；服务端不会检查嵌套的协议版本或 `sessionRunIdentity`。
- `x-goworker.session-security-notifications` 是客户端对
  `x-goworker/session/security/updated` 通知的显式 opt-in，必须声明
  `{"version":1}`；缺失或版本不匹配时，服务端不会发送该通知，也不会在
  `x-goworker/capabilities.notifications` 中广告。声明此能力不自动订阅任何会话：
  客户端仍须对目标 `sessionId` 成功调用 `x-goworker/session/attach`，detach 或
  连接关闭后不再收到该 session 的通知。通知只携带 revision 失效提示；收到后可重新查询该 session 的状态，observe 和 control 连接均可查询。
  旧客户端无需改动，行为保持兼容。
- 声明 `x-device` 等同于承诺完整实现 `x-device/tools` 和当前版本的 `x-device/call`
  （含 `sessionId` / `runId` 必填字段及不确定结果不重试语义）。只支持旧
  `{name, arguments}` 形状的客户端已不兼容，必须先更新处理器再声明该 key。
  发送 initialize **之前**必须完成反向请求 handler 注册：服务端写出 initialize
  响应后即可发起探测，客户端应用层可能尚未处理该响应。
- **不声明的后果（app-service 路径）**：agent 不发探测请求，设备工具静默为零
  —— 不报错、不降级提示，LLM 只是看不到任何 `sys_*` 工具。这是能力协商的
  预期行为（VS Code 等标准客户端就是这条路）。
- 旧 AAR（ServeACPWorker 路径）不检查此字段；但没有 managed runtime identity 的
  worker relay 会在发出 `x-device/call` 前 fail closed。

**agentCapabilities（agent 声明）**

- 客户端**必须保存** initialize 响应并据此降级，不要对能力面做硬编码假设：
  - `loadSession` 缺失 → 藏掉/禁用「恢复历史会话」入口，别发 `session/load`
    吃 -32000。
  - `x-goworker.session-create` 的版本为 1 → 可在 `session/new` 携带草稿审批模式；缺失或版本不匹配时，不要假定显式选择生效。
  - 两条 Go 路径的能力面不同（ServeACPWorker 无 load/list；app-service 全有），
    客户端同一份代码要能对着任意一份 AAR 跑。（当前 mobile Host 已切 app-service
    路径；ServeACPWorker 仅剩 stdio worker 形态在用 —— ZCode dispatcher spawn
    的无人值守进程。）

**客户端迁移清单（旧 AAR → capability 门控版 AAR）**

1. 纯移动端在 initialize params 声明 `clientCapabilities: {"mobile": true}`，避免默认桌面工具进入模型工具集。需要设备工具时，再同时声明 `"x-device": {"tools": true}`；仅在客户端已实现本节的新 `x-device/call` wire contract 后声明该 key。现有服务端不解析 `x-device` 的嵌套版本字段。
2. 在发送 initialize 前注册 `x-device/tools` / `x-device/call` handler，处理 `sessionId`、`runId`；设备调用的 `sessionId` 是 canonical session ID，可据此关联该会话的 workspace。
3. 保存 initialize 响应的 `agentCapabilities`，UI 按能力降级；保留 -32601 兜底、权限对话框语义。对已发出但结果不确定的设备调用不得自动重试。
4. 新 AAR（app-service 路径）要求客户端声明 `clientCapabilities`（见上节），未声明时设备工具静默为零；Host 侧已强制启用 ACP service —— 显式注入连接时 `frontend.acp.enabled` 开关无效，装配层无视该开关注册 service。

## agent → client

| 方法/通知 | 说明 |
|---|---|
| `session/update`（通知） | 流式增量：`agent_message_chunk` / `agent_thought_chunk`（thinking）/ `tool_call` / `tool_call_update`（状态 in_progress→completed） |
| `session/request_permission`（请求） | params 含 `sessionId` / `toolCall` / `options[{optionId,...}]`；客户端弹对话框，返回选中的 optionId；超时/取消一律按拒绝语义 |

**工具调用事件（`session/update`）**

- `tool_call`：`title` 只放工具 function name（设备工具保留 `sys_` 前缀，如 `sys_search_poi`），不拼接参数；调用参数走 `rawInput`——合法 JSON 对象内嵌为对象，其余原样字符串，无参数时省略；`status` 为 `in_progress`。
- `tool_call_update`：不携带 `title`（客户端保留 `tool_call` 阶段的工具名）；结果文本走 `rawOutput` 字符串；`status` 为 `completed`。后续状态变化只带 `status`。
- 客户端用 `toolCallId` 关联调用与结果，用 `title` 展示工具名；不要从 `title` 解析参数或结果。实时流与 `session/load` 历史回放的字段形状一致。
- `completed` 只表示工具执行结束，不代表业务成功：执行错误也会以文本结果返回。

`session/request_permission` 支持 goworker 扩展反馈：在现有 `reject_once` 选项的
selected outcome 中附带字符串 `content`，例如：

```json
{"outcome":{"outcome":"selected","optionId":"reject_once","content":"请先解释这一步的影响"}}
```

这是扩展字段，不是标准 ACP 字段。后端不执行本次工具调用，将反馈作为 tool result
返回模型；不创建授权，也不切换会话模式。反馈去除首尾空白后必须非空，原始
UTF-8 字符串不得超过 64 KiB（65536 字节）；无效反馈、取消、或者把 `content`
与其他选项组合均按拒绝处理。旧客户端仍可发送原有不带 `content` 的应答；
Android UI 尚未接入反馈输入。

`toolCall` 的 `toolCallId` 是本次审批 ID；`title` 和 `name` 均为工具的 function name，不拼接参数或风险原因。其他字段均可选：

- `name`：原始工具名，设备工具保留 `sys_` 前缀；它不是展示标题。
- `rawInput`：工具参数。bash 使用 `{"command":"原始命令"}`；其他工具的合法 JSON 直接作为 JSON 值发送，无法解析时保留原始字符串；没有输入时省略。
- `_meta.goworker.riskReason` / `_meta.goworker.riskLevel`：独立的风险原因和等级，缺失时省略。

例如 `toolCall` 可以是 `{"toolCallId":"req-1","title":"bash","name":"bash","rawInput":{"command":"ls"},"_meta":{"goworker":{"riskReason":"review","riskLevel":"high"}}}`。客户端应使用结构化字段展示参数和风险信息；没有匹配工具 schema 时展示原始参数。仅显示 `title` 的旧客户端无法展示参数及风险原因。`sys_` 仅针对已知设备工具的 schema 查找做前缀映射，不修改原始名称。标准 ACP 审批支持上述可选反馈，但不支持通过该响应编辑命令。

**后台 Run 的反馈是另一种报文**：从 `permission.requested` 事件取审批 ID，可经 `x-goworker/approval/respond` 发送 `decision.type: "respond"` 和 `message`。它同样中止工具并将消息返回模型，不是批准，也不创建授权：

```json
→ {"jsonrpc":"2.0","id":10,"method":"x-goworker/approval/respond","params":{"sessionId":"session-A","requestId":"req-7","decision":{"interrupt_id":"req-7","type":"respond","message":"请先解释这一步的影响"}}}
← {"jsonrpc":"2.0","id":10,"result":{"accepted":true}}
```

后台应答支持 `approve`、`approve_always`、`reject`、`edit`、`respond`；其中 `approve_always` 仍受服务端实际审批选项和持久化条件约束，`edit` 的 bash 命令须再次通过捕获的 session 策略。后台 `respond` 使用 `message`，不是 ACP 的 `content`；当前 ACP 反馈的 64 KiB 校验不能当作该后台接口的限制。不要同时通过两条应答路径重复提交同一审批，首个有效决策获胜。

## 线程模型

- `OnData` / `OnClose` 来自后台 goroutine —— Kotlin 碰 UI 必须切主线程
- `session/prompt` 是阻塞请求：Kotlin 用独立读循环 + 挂起请求表（id → pending），
  不要在主线程同步等响应
- `session/request_permission` 阻塞 worker 侧直到应答：Kotlin 收到后必须
  **最终**回一个 response（超时由 worker 侧 `ExpiresAt` 兜底判拒），
  否则该轮工具调用永远挂起
- `x-goworker/session/events` 是**异步服务端通知**，消费注意（与上一条同样
  独立于 request/response 挂起请求表）：通知可能在任意时刻到达（不限于某个
  请求在飞），Kotlin 读循环收到后分发订阅回调即可，不要在回调里反压读循环
  ——daemon 侧对慢消费者直接背压断流（断线窗口内的事件由下次 attach 带已
  确认游标补齐），事件处理应投递到独立队列/协程
- Go 侧全部导出方法有 recover 壳；Kotlin 回调里抛异常同样不会崩 worker

## 生命周期

```
NewHost(configDir, callbacks)   只存 configDir 与回调，不校验配置
                               （GOWORKER_CONFIG_DIR 注入；GOWORKER_SANDBOX_MODE
                                可收紧沙箱门禁，Start 时经 app.New 校验）
  → Start()                     io.Pipe 桥 + app.New 同步装配（配置/日志 →
                                Engine → 插件 → services.Start）
  → initialize → session/new → (session/prompt ⇄ update/permission)* → …
  → Close()                     幂等；之后 OnClose 恰好回调一次
```

配置文件落在 `configDir`（`config.yaml`），LLM endpoint 等可经 ACP 无关路径
预置（app 首启引导生成），或后续经 agent 的命令通道设置。**会话持久化现在真的
生效**：旧 worker 路径 Store=nil 纯内存，重启进程即丢；app-service 路径经
session store 落 JSONL，同一 configDir 重建 Host 后 `session/load` 可恢复。

### 应用层管理用户画像与指令

应用可直接编辑传给 `NewHost(configDir, callbacks)` 的目录下两个 UTF-8 文件：

- `<configDir>/USER.md`：用户画像与偏好。文件名是单数 `USER.md`，不是 `USERS.md`。
- `<configDir>/AGENTS.md`：全局 agent 行为指令。两者缺失时对应内容为空，不阻止启动。

`config.yaml` 中 `memory.enabled` 必须为 `true`，否则两个文件都不会注入。默认
`memory.user_max_chars` 为 1500、`memory.agents_max_chars` 为 4096，单位都是
Unicode 字符；手写内容超限时注入内容会被截断。agent 的 `profile` 工具仍可能修改
`USER.md`，应用保存时应考虑与 agent 写入发生冲突，不能假设文件只由 UI 修改。

指令在资源加载时形成不可变快照，**编辑文件不会实时更新现有快照**。ACP
`session/new` 当前复用已有资源快照，不能依靠新建会话刷新。移动端要确保新内容
生效，应保存文件后关闭并重新创建 Host，再重新连接；需要继续历史会话时使用
`session/load`。可在目标会话发送 `/rules` 查看其实际指令快照。

全局 `AGENTS.md` 之外，后端还会从进程当前工作目录向上查找最近的项目级
`AGENTS.md` 并合并；这个查找不以 ACP `session/new` 的 `cwd` 为起点。移动端
需要全局一致的配置时，应编辑上述 `<configDir>/AGENTS.md`。

## 系统能力工具：x-device 扩展（已实现）

设备能力只有 client（app 进程）可调用，走 **client-ward 扩展方法**（Zed `fs/*` 模式）。
方法名带 `x-` 前缀 = goworker 应用层扩展，**不进 `ai-dispatch/protocol` 标准面**；
不支持该扩展的标准 ACP 客户端会对探测返回 method-not-found，agent 不会注册设备工具。

```
initialize 响应写入 transport 后（app-service 路径）：
                 agent ── x-device/tools（探测请求）──→ client
                 ← {tools: [{name, description, schema, risk_level}]}
                 （method-not-found / 超时 → 无设备工具；非法条目跳过）

LLM 调 sys_<name> → 统一 HITL 门控（risk_level × 沙箱模式，见下）→ 通过后：
                 agent ── x-device/call ──→ client 执行
                 ← {result: "<文本结果回给 LLM>"}
```

### Canonical session identity

`session/new` returns the ID created by `ai-session.SessionManager`. That exact canonical ID is the ACP `sessionId`, persisted session ID, runtime ID, and ID accepted by x-goworker and x-device. `session/load` addresses the same ID; no `_meta` alias or transport-to-runtime mapping is used.

Clients use the canonical `sessionId` for ACP prompts and x-goworker calls. For device workspace selection, clients may maintain an explicit canonical-session-ID-to-workspace association; they must not infer a session identity from cwd, recent selection, or process-global current. Archived read-only sessions have no executable runtime and cannot invoke device tools.

### `x-device/call` wire contract

实际 JSON 字段使用 camelCase；Go 结构体字段名分别是 `SessionID` / `RunID`：

```json
{
  "sessionId": "session_0123456789abcdef0123456789abcdef",
  "runId": "run-opaque-123",
  "name": "read_file",
  "arguments": {"path": "src/main.go"}
}
```

- `sessionId` 和 `runId` 均为必填、非空的顶层字符串；旧 `{name, arguments}` 形状不兼容。身份来自 Go 侧 managed Run 的可信 context，不是模型可填写的 `arguments`。
- `sessionId` 是本次调用所属的 canonical ACP/persisted/runtime session ID；没有独立的 transport ID 映射。`runId` 是该 managed Run 的执行 ID；同一 Run 的所有设备工具调用复用该值。
- Go 在没有有效 managed Run identity 时会在 client 调用前失败，不会发送缺字段或空字段请求。`acpWorker`/raw relay 若没有可信 session/run identity，设备调用 fail closed；不能把 cwd 或 process-global current 冒充 session identity。
- 这是 wire 破坏性变更：旧客户端若只理解 `{name, arguments}` 不兼容，必须先升级 handler，再声明 `clientCapabilities.x-device`。现有 initialize 门控只检查 `x-device` key 是否存在，嵌套值不解析；当前没有单独的 `sessionRunIdentity` 版本门控。不要让旧客户端与新 agent 执行设备工具。
- 客户端按 canonical `sessionId` 查找该会话关联的 workspace，再应用原有 workspace/path 边界；未知、空值或有歧义的关联必须拒绝。`runId` 只用于执行关联，不是授权凭证。

**调用结果不确定时禁止自动重试**：能力代理在 Invoke 前找不到绑定时，可以按现有等待策略等待同一 runtime session 的兼容绑定；但一旦 `x-device/call` 已发出，返回错误/超时无法证明设备端没有执行。仅能确认连接已关闭时，托管 capability proxy 才使当前失败绑定失效；业务错误、超时及其他无法确定的错误保留绑定。raw relay 只返回调用错误。两条路径都不会把同一请求重发到替换连接。客户端和宿主不得因结果不确定而自动重放副作用调用；由上层决定是否以新的用户/模型操作重试。

- **工具名强制 `sys_` 前缀**（worker 添加）：与 bash/mcp 命名空间隔离。单次探测最多接收前 256 条工具声明；无效或重名条目会被跳过。
- **能力门控（app-service 路径）**：客户端在 initialize 的 `clientCapabilities` 中声明 `x-device` 才会探测；value 当前不解析。设备工具清单只在连接 initialize 后探测，按 runtime session 绑定；`session/new`、`session/load`、`x-goworker/session/attach` 和 `x-goworker/run/start` 在会话确定后使用该清单。探测失败时会话仍可用，只是没有已绑定能力；连接关闭时清理该连接绑定。
- **metadata 声明**：客户端发送 `risk_level: benign..reserved`；relay 对非 legacy `never` 的工具启用 legacy 权限门控。`allow_always_key: sys_<name>` 仅是声明值，不是授权，不代表客户端可以获得永久授权。

  `x-device/tools` 响应示例（`schema` 是 JSON Schema **字符串**，不是 JSON 对象）：

  ```json
  {"tools":[{"name":"read_file","description":"Read a workspace file","schema":"{\"type\":\"object\",\"properties\":{\"path\":{\"type\":\"string\"}},\"required\":[\"path\"]}","risk_level":"low"}]}
  ```

  等级从低到高为 `benign`、`low`、`medium`、`elevated`、`high`、`critical`、`unclassified`、`reserved`；后两者表示未知或保留，不是可配置的 reviewer 上下界。各 session 审批模式统一使用注册设备工具提供方声明的风险等级；缺失或无效等级按 `unclassified` 处理，仍由审批模式、权限门控和更高优先级边界决策。服务端不验证扩展声明的真实性：声明低风险可能导致自动放行，工具实现方必须如实声明并自行执行文件、网络和设备权限边界。

  MCP 工具在 `tools/list` 的单个工具 `_meta` 中声明同一等级，字段名是项目扩展 `x-goworker/risk_level`，不是 schema 或工具描述：

  ```json
  {"name":"example_tool","description":"Example","inputSchema":{"type":"object"},"_meta":{"x-goworker/risk_level":"medium"}}
  ```

  注册时统一归一为 `risk_level`，各 session 审批模式均使用该声明；缺失、非字符串或无效值按 `unclassified` 处理，不根据名称、描述或 schema 猜测等级。注册提供方负责声明真实性。现有权限门控不变。
- **兼容旧描述符值**：`never → low`、`mode → unclassified`、`always → critical`，其中 `always` 仍需审批，但不再映射为 `always_hitl`；旧值只在 relay 边界转换。

- **legacy 工具策略参考**：下表的 `mode` 指旧 `sandbox.mode`，不是 session 的 `approvalMode`。它描述 legacy policy 的一般路径，不能单独用于推断已启用 session policy 时的最终结果：

  | mode | benign/low | medium-reserved |
  |---|---|---|
  | normal | 放行 | HITL |
  | auto | benign/low 放行，其余进入 HITL | HITL |
  | strict / readonly | 放行 | 拒绝 |
  | off | 放行（`always_hitl` 仍询问） | 放行（`always_hitl` 仍询问） |

  `accept_edits` 使用 `sandbox.reviewer_min_risk` / `reviewer_max_risk`（含两端，默认 medium）路由 reviewer；普通有界命令低于下限确定性放行，区间内进入 reviewer；复杂 shell 命令在不高于上限时仍进入 reviewer，即使低于下限；高于上限进入 HITL。设备及 MCP 的有效风险声明是各模式的风险等级输入；缺失或无效按 unclassified 处理，不授予资源能力。
  `sandbox.mode: strict/readonly` 拒绝未知风险，以及缺少宿主可信能力和副作用证明的外部工具；明确的 `always_hitl` 策略在 Auto
  下拒绝而不请求人工。UI 必须以实际审批请求及其 options 为准，不能拿上表自行批准。

- **等待重绑与不确定结果边界**：Invoke 前查不到会话对应的能力绑定时，设备工具可等待重绑（默认 45s）；新绑定必须属于同一个 runtime session 且工具 schema/policy 兼容。等待期间 run 状态为 `waiting_capability`。一旦 Invoke 已调用，任何传输错误都不重发，哪怕刚好有新连接绑定；设备可能已完成副作用但响应丢失。
- **单次调用权限语义**：正常工具策略仍在每次工具调用前裁决。一次已获批的调用在 Invoke 前等待重绑时沿用本次裁决，不会再弹一次；重绑后的下一次调用重新裁决。身份字段不绕过权限策略。
- **等待预算**：`config.yaml` 的 `session.capability_wait_timeout`，默认 45 秒；显式值 >55 秒钳到 55 秒并记录 warning，给 ai-core 60 秒工具执行预算中的 Invoke 留 5 秒；<=0 回落到默认值。等待预算只覆盖尚未进入 Invoke 的能力等待，不是失败后的自动重试预算。
- **多绑定选择**：同一 runtime session 有多个兼容绑定时，registry 当前按 connection ID 字典序选择；不保证优先选择原连接或当前控制连接。实际使用约定仍是一个 Session 对应一个设备。
- **实现位置**：中继 `daemon/internal/core/acpworker/sys_relay.go`；托管 identity `ai-runtime/agent`；能力绑定 `ai-runtime/agent/capability.go`；客户端执行器在 Android `DeviceTools`。

**客户端义务**：对不认识的带 id 请求必须自动回 `-32601`（JSON-RPC 标准行为），避免探测无谓等待；支持 `x-device` 的客户端还必须实现上述新 `x-device/call` 字段和失败语义。

## Android 构建与 Host 适配

AAR 默认只编入 Agent：

```bash
daemon/mobile/build-aar.sh
# 等价于在 daemon 目录执行：
# gomobile bind -target=android -javapkg=dev.tinguo.goworker -tags=goworker_no_dispatcher -o ../build/goworker-agent.aar ./mobile
```

脚本在 bind 前检查依赖图：必须包含 `daemon/internal/plugins/agent`，不得包含
`daemon/internal/plugins/dispatcher`。可用 `GOWORKER_MOBILE_GO_TAGS` 覆盖 Go tags，
但脚本仍会拒绝包含 Dispatcher 的组合，避免把 full 产物伪装成 Agent-only AAR。

Host 只负责进程内管道和 ACP 帧桥接，Android 侧负责能力适配：

- `configDir` 应指向 app 的持久化目录；同一目录用于进程重建后的 session/config 恢复。
- 文件、权限、设备 Tool 与 MCP 能力通过 `x-device/*` client-ward 请求提供；不支持的
  方法必须返回 JSON-RPC `-32601` 或明确的工具错误，不能回退到桌面文件系统/命令执行。
- Activity/Service 停止时调用 `Close()`，销毁后不得继续 `Write()`；重新创建 Host 时复用
  持久化目录并重新完成 `initialize`，不要持有旧 Host 或旧回调引用。
- `OnData`/`OnClose` 来自 Go 后台 goroutine，回调实现必须切回 Android 主线程后再更新 UI。

AAR 的 API 只暴露 `NewHost`、`Start`、`Write`、`Close` 和 `Callbacks`，不把 Go 的
`context.Context`、channel 或 runtime 内部对象直接穿过 gobind 边界。

## 仓库外依赖：Android App 跟进清单（goworker-android 仓库）

本文件上述 P5 协议面落码后，Android App（独立仓库）需要跟进的改动清单；
daemon 侧已全部实现并有协议级集成测试覆盖（`xgw_integration_test.go`）：

1. **事件流消费（`x-goworker/session/events`）**：注册通知回调，按 `seq`
   逐事件推进本地 cursor（`latestSeq` 只描述位置，不得跳游标，见
   「x-goworker 扩展协议」节）；断线重连走 `session/attach {afterSeq: 已确认
   游标, mode}` 原子续传，吃 `-32601` 回退纯标准面。
2. **后台 Run 与审批应答（`run/start` / `approval/respond`）**：run/start 携带
   客户端生成的 `requestId`（幂等键，重试复用同一值）；HITL 决策可从
   `permission.requested` 事件取 `id` 经 `approval/respond` 应答（请求须带 `sessionId` = 审批归属会话，见「x-goworker
   扩展协议」节方法表），或继续走标准 `session/request_permission` 同步应答
   ——两条路都在，按 UI 形态选。
3. **断连等待文案**：设备工具断连后 run 会停在 `waiting_capability` 等待重绑
   （默认 45s，见「系统能力工具」节），UI 需要新的等待/失败文案与状态展示；
   失败文本形如 `device tool sys_<name> unavailable: connection lost, waited Ns`。
4. **断连=宿主停机的边界不变**：Host.Close → 整个后端销毁，后台 Run 存活与
   `waiting_capability` 等待期依赖 Android 侧 RuntimeService（进程内形态会被
   进程死亡截断）——需要后台 Run 在断连后继续跑的话，属 Android 侧独立工程项。
5. **Session security 与反馈**：按 initialize capability 和动态方法清单逐项启用；
   按 session 维护 revision，展示规则 scope 并明确选择导入；
   将标准 ACP 的 `reject_once + content` 或后台 Run 的 `respond + message` 作为
   未执行工具的反馈，不解释为批准。旧后端缺少能力时显示不支持，不假报成功。
6. **草稿审批模式**：在客户端草稿中保存可选的 `approvalMode`；未选择时省略创建扩展，显式选择时先确认 `agentCapabilities["x-goworker.session-create"].version == 1`，再随 `session/new` 发送。创建失败或服务端不支持时保留草稿，不提交首轮 prompt。

## 演进规则

- 标准 ACP 的 wire 类型以 `ai-acp/protocol` 为准；goworker 的可选扩展以本文件及对应实现为准，不能把扩展字段冒充标准 ACP
- 新增 client-ward 能力方法时，在对应协议实现中定义方法常量与类型，并同步更新 Kotlin 客户端；`x-device/*` 和标准 ACP 分别属于不同能力面
- **x-goworker 归属**：`x-goworker/*` 是 daemon 侧 agent-ward 的应用层扩展
  （agent 发起/承载的后台 Run 控制与事件流），**不进 `ai-dispatch/protocol`
  标准面**——方法常量与 wire 类型在 daemon 侧自持
  (`daemon/internal/core/service/acp/xproto.go`)，与 x-device（client-ward
  扩展，不进标准面）同款先例；标准面回归由集成测试钉死
  （`TestXGWStandardMethodsUnaffected` 等）
- 破坏性变更：`protocolVersion` 递增，Kotlin 客户端按 initialize 协商降级

## 个性化欢迎语（Greeting V1）

欢迎语是 session 级展示元数据，不是 ACP message、Run、Turn 或 Journal item。
生成动作不创建 session，不经过 Agent.Run、middleware、工具调用或记忆提取。
客户端只能在动态方法清单同时包含下列两个方法时启用该流程：

| 方法 | 参数 | 响应 |
| --- | --- | --- |
| `x-goworker/greeting/generate` | `{draftId, cwd, locale, timezone}` | `{greetingId, greeting}` |
| `x-goworker/session/greeting/get` | `{sessionId}` | `{greeting: Greeting \| null}` |

### 新草稿

App 打开到无会话草稿或用户显式新建草稿时，生成客户端唯一 `draftId`，异步发起：

```json
{"jsonrpc":"2.0","id":1,"method":"x-goworker/greeting/generate","params":{"draftId":"draft-uuid","cwd":"/project","locale":"zh-CN","timezone":"Asia/Shanghai"}}
```

```json
{"jsonrpc":"2.0","id":1,"result":{"greetingId":"greeting_opaque","greeting":{"text":"早上好！今天想继续推进项目吗？","suggestions":["继续上次的任务","查看待优化事项"],"generatedAt":"2026-12-23T09:00:00+08:00","source":"llm_greeting_api"}}}
```

- `draftId` 是连接内的草稿身份，不是 session ID。重试同一草稿复用 ID；切换 workspace、Agent、语言或时区时新建 ID，旧请求返回后只有在仍匹配当前草稿时才展示。
- 新草稿生成时实时读取当前配置目录的 `USER.md`、`AGENTS.md`，若声明有效 cwd 则在配置的 workspace 沙箱边界内查找最近的项目指令（拒绝越界链接与非普通文件，单文件读取上限 64 KiB）；不使用正式会话冻结的指令快照，也不刷新已有会话。开启 Memory 后加入最近的少量 LTM facts 和 open tasks：指定 cwd 优先当前工作区，未指定工作区仅使用全局及默认临时工作区任务，不引入其他已声明项目的任务。关闭 `memory.enabled` 时不读取上述个性化材料。
- PC TUI 可执行 `/greeting [locale] [timezone] [cwd]`（例如 `/greeting zh-CN Asia/Shanghai`）独立预览正文、suggestions 和 source；每次调用使用新 draftId，不绑定或创建 Session，也不进入对话历史。未指定 locale / timezone 时使用终端 locale / 本机时区，未指定 cwd 时使用全局上下文。

- 相同连接、cwd、资源版本和 `draftId` 的请求复用同一结果；需要重新生成（例如新草稿、Locale/Timezone 或个人资料变化后主动刷新）应使用新的 `draftId`。响应 `source` 可区分 `llm_greeting_api` 与 `fallback`；服务端 debug 日志记录上下文数量和失败原因码，不输出欢迎语请求/响应正文。

- `greetingId` 为服务端颁发的不透明临时凭证，绑定生成时的连接、声明的 cwd 与 agent resource snapshot，30 分钟 TTL，仅可成功绑定一个 session。重连/daemon 重启/过期或不匹配时不再有效。缓存满时只提前淘汰最早被 claim 的已生成结果；未 claim 或仍在生成的结果不参与容量淘汰。若创建回滚时原结果已被淘汰，无法重新绑定该结果，仍可正常聊天。
- 优先请求 JSONMode；兼容端点明确拒绝 response_format（HTTP 400）时，在原有超时内仅重试一次普通 JSON Prompt，两次均保持正文脱敏和严格结果校验。模型故障、超时或格式错误返回 `source: "fallback"`；容量限制等 RPC 失败则由客户端直接展示默认欢迎语。生成过程中不禁用输入框，也不要求先收到结果才能发送消息。
- UI 把 `greeting` 放在独立的 Header/Welcome component；最多三条 suggestions，点击只填入输入框，用户确认发送才成为真实 user message。

### 首条真实消息

若欢迎语在首条真实消息发送前已获取，标准 `session/new` 附带：
```json
{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/project","mcpServers":[],"_meta":{"x-goworker.session-greeting":{"version":1,"greetingId":"greeting_opaque"}}}}
```
可同时携带现有 `x-goworker.session-create` 审批模式元数据，互不影响。
若未生成完成则立即正常创建 session，不附带 greetingId，丢弃旧草稿晚到响应。
会话创建成功后按正常 ACP 流程提交 `session/prompt`，不要发送欢迎语生成 Prompt。
客户端应查询 `session/greeting/get` 确认最终持久化结果；未知、过期或已消费的 ID 不阻止 session 创建，查询返回 null 即未绑定。未发出的 session/new 响应触发事务回滚时，成功回滚会释放同一草稿的绑定保留。

### 恢复会话

```json
{"jsonrpc":"2.0","id":3,"method":"x-goworker/session/greeting/get","params":{"sessionId":"sess_canonical"}}
```

`greeting` 是不可变的结果对象，或 null（老会话、未绑定的新会话）；重入、重连、归档、compact、rewind 不重新生成。
服务端独立写入 session JSONL 的 `kind: "greeting"` 行，而非 message。消息流、LLM 正式上下文、记忆提取、run token 用量不包含欢迎语生成数据。仅有 greeting 的空 session 不因此变成有效历史会话。V1 不包含流式欢迎语、历史编辑、定时刷新及自动执行 suggestions。

## Scheduled tasks (optional)

Cron starts automatically with the persistent Agent host; no additional configuration is needed. When available, `x-goworker/capabilities` lists `x-goworker/cron/*`. See [Scheduler V1 wire contract](../../docs/scheduler-v1.md#ACP-and-Agent-tools). Use an explicitly loaded session; `cron.updated` is a live-only session event (seq=0). `run.started.payload.input_metadata` carries generic `{source,source_id,request_id}` for all managed inputs; scheduled runs set `source:"scheduled"` with Schedule ID and Execution ID as the two identifiers, and also publish `payload.input` (text). History replay includes `_meta["x-goworker.input"]` with the same metadata. The Go host timer is not an Android process-wake guarantee.
