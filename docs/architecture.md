# Architecture

```
ai-memory/                      [module github.com/tinguo/goworker/ai-memory] 零依赖
  memory.go store.go retriever.go consolidate.go ...  # MTM + LTM，逻辑独立

ai-sandbox/                     [module github.com/tinguo/goworker/ai-sandbox] stdlib only
  spec.go config.go safe.go policy.go assess.go risk.go audit.go  # 命令安全层

ai-core/                        [module github.com/tinguo/goworker/ai-core] 零 goworker 依赖
  core/             # Tool, Message, Usage, Compressor, RuntimeEvent（spec.go 集中类型）
  agent/            # ReAct 引擎本体（无 DefaultTools，sandbox/memory/config 无关）

ai-dispatch/                    [module github.com/tinguo/goworker/ai-dispatch] stdlib only
  protocol/         # ACP wire 层：JSON-RPC 2.0 双端 Conn + REV_1 类型与方法
  task/             # 领域模型：Task（created→queued→running→completed|failed|cancelled）、Execution（可 suspend/resume，重试新 ID）、
                    # Interaction（approval/review/user_input/selection，幂等）、Feature 派生投影 + 各自 JSONL 快照 store + 事件契约
  outcome.go        # DispatchOutcome（Continue/Suspend/Complete/Fail）+ AgentRuntime Suspend/Resume 契约
  service.go        # TaskService 写路径 + ExecutionCoordinator（创建/启动/挂起/恢复/结束/重试）
  interaction_manager.go  # Interaction 应用服务（创建/查询/Resolve/Reject/幂等结算）
  event_bus.go      # 统一领域事件总线（SSE 回放窗口 / Last-Event-ID）
  client.go         # ACP Client 角色：spawn worker 子进程、驱动任务回合、权限反向应答
  server.go         # ACP 协议与 session/cancel、Reporter 进度流
  orchestrator.go   # 驱动单次 Execution：prepare（worktree/BaseCommit）→ spawn → prompt → 收集产物 → DispatchOutcome
                    # Task 终态由 Feature 编排层的 review/交付节点推进（无 awaiting_review 任务状态）
  scheduler.go      # Feature DAG 调度（纯函数）与状态投影
  workspace.go      # git 操作：DetectGit / HeadCommit / AddWorktree / RemoveWorktree / CollectCommits

ai-runtime/                     [module github.com/tinguo/goworker/ai-runtime] 聚合层
  config/           # LLM/Memory/Sandbox/Session/MCP/Orchestration 配置 + Paths + 事件契约
  provider/         # LLM 协议适配层：BaseProvider + openai/ + anthropic/（thinking 归一化与 Custom 回放）
  hitl/             # HITL 协议与 DecisionProvider
  agent/            # agent SDK：Session + SessionDeps + RunRequest/RunCallbacks + DefaultTools
                    # （纯 Go API，零宿主 plugin 协议依赖；宿主自行做 plugin 封装）
  middlewares/      # HITL/usage/iteration/compression/memory runtime 中间件
  session/          # 会话持久化 store（checkpoint/rewind/compact）
  mcp/ skills/ logger/ fakeserver/

daemon/                         [module github.com/tinguo/goworker/daemon] agent 后端 + 前端壳 + orchestration 宿主
  cmd/goworker/main.go          # CLI 壳：app.New 装配 + `acp` worker 模式 + stdin 前端 + OS 信号
  mobile/                       # Android Agent-only 壳（gobind Host + ACP 管道桥）
  internal/app/                 # 装配层：Application（配置→日志→Engine→RegisterPlugins→StartAll→Stop）
  internal/app/config/          # 顶层平铺 config.yaml 解析 + ToRuntime/ApplyRuntime + SaveConfig
  internal/core/engine/         # Engine：插件生命周期、命令路由、中间件链、事件广播（AddEventListener）
  internal/core/model/          # 通用插件/能力/命令/前端上下文协议
  internal/core/acpworker/      # 轻量 ACP worker 与设备 Tool relay（不实例化内置插件）
  internal/plugins/agent/       # /agent 插件：Session 装配、命令注册、生命周期
  internal/plugins/dispatcher/  # orchestration 插件：Feature 命令、可选 review 节点、交付节点（唯一 deliverTask）、
                                # ACP console + REST/SSE API（api.sock）、agent 工具、事件驱动调度
  internal/cli/                 # stdin REPL + statusbar（addon 订阅 ai-runtime 事件）；外部编辑器经 internal/core/service/acp 的 frontend/acp.sock 接入
```

## 模块文档（当前实现）

上面的模块图概览依赖方向；多会话运行时的现行行为以模块文档和源码/测试为准：

- [`ai-runtime` 文档](../ai-runtime/docs/README.md)：Session Runtime、Run/事件流、会话持久化与迁移。
- [`daemon` 文档](../daemon/docs/README.md)：会话绑定与收口、Control Lease、ACP 控制面。
- [Android ACP 协议](../daemon/mobile/PROTOCOL.md)：标准 ACP 与 `x-goworker/*` wire contract、事件续传和兼容行为。

`docs/multi-session-runtime-plan.md` 与 `docs/multi-session-p*-implementation.md` 是历史设计/实施记录，不是当前 API 或 wire 规范。两个工具安全策略功能的批准计划仍分别位于 [`001-command-decision-engine`](../specs/001-command-decision-engine/plan.md) 和 [`005-unified-tool-risk-policy`](../specs/005-unified-tool-risk-policy/plan.md)。

依赖方向（禁止反向）：

```
daemon ──→ ai-runtime ──→ ai-core ──→ (zero goworker deps)
    │         ├──→ ai-memory
    │         └──→ ai-sandbox
    └──→ ai-dispatch ──→ (stdlib only)
```

- ai-core/agent 与 ai-memory、ai-sandbox、ai-runtime 零耦合：DefaultTools 在 ai-runtime/agent，MemoryClient 为 runtime 本地接口 + ai-runtime adapter。
- 配置不跨层上溯：LLM/Memory/Sandbox/Session/MCP/Orchestration 在 ai-runtime/config；daemon 负责 YAML 兼容（risky_patterns 双格式）与本机路径派生。
- 事件契约倒置：ai-runtime/config 定义 EventUsage/EventIteration + UsageEvent；ai-dispatch/task 定义 EventTaskStatus/EventTaskProgress（契约跟 Task 类型走）。前端 addon 订阅渲染，statusbar 不进 SDK。
- 事件桥接分两路：/agent 走命令 Context 注入的 ctx.Publish（随命令生命周期）；Feature 子任务经 ACP worker 执行，状态与进度通过 hub.Notify → Engine.AddEventListener → 前端桥接（常驻，零协议改动）。
- SDK/插件边界：ai-runtime/agent 是纯 Session SDK（零宿主协议依赖），model.Plugin 适配器在 daemon/internal/plugins/agent；宿主换协议（HTTP/MCP/mobile 等）只需重写 adapter，SDK 不动。ACP worker 模式（`goworker acp`）由 daemon/internal/core/acpworker 独立装配 runtime Session，不实例化 Engine 或内置插件。
- orchestration 执行底座：ai-dispatch 是独立模块（stdlib only），ACP Client 驱动 worker；daemon/internal/plugins/dispatcher 负责 Feature 生命周期、worker 调度与 Feature console。Orchestration 默认注册，没有 runtime enable gate；Feature 子任务依赖 worktree 隔离和人工审批（设计见 docs/dispatcher.md）。

---

## Session security control

Session approval mode is separate from the legacy `sandbox.mode`. The shared
control plane currently permits `manual` and `auto` changes; `accept_edits` is
rejected even though the policy engine defines it. Manual bash uses the session
engine, including hard-deny checks even when legacy `sandbox.mode` is `off`;
permission-gated external tools retain their declared risk-policy path, with
human confirmation in Manual + `off`. Auto's review path is
currently limited to host-bound `bash`; unsupported tools and force-human calls
are denied rather than falling back to human approval. This policy is not OS or
process isolation: the tool host must enforce filesystem, network and device
boundaries.

CLI `/security` and capability-gated ACP methods share session control leases,
revision checks and persisted session rules. Legacy global grants are previewed
and explicitly selected for import into a specific session, never silently
migrated. An independent reviewer must be configured for Auto calls requiring
review; a remote provider receives command data and may incur cost. Failure or
absence of that reviewer fails closed. See the [security quickstart](../specs/009-session-security-engine/quickstart.md)
and [ACP protocol](../daemon/mobile/PROTOCOL.md) for actual availability and
verification steps.

## 生命周期架构

所有前端的生命周期由 main 统一管理，前端只负责 I/O 和交互逻辑。

```
┌──────────────────────────────────────────────┐
│                   main()                      │
│  NewEngine() + defer StopAll()               │
│  Register plugins → StartAll()               │
│  Launch frontend goroutine ← errCh           │
│  select { ← sigCh                            │
│    case <-errCh:  ← frontend 正常/异常退出     │
│    case <-sigCh:  ← OS 信号                   │
│  }                                            │
│  ↓ return → defer StopAll()                  │
└──────────────────────────────────────────────┘
         │ signal (SIGINT/SIGTERM)
         ▼
┌──────────────────┐     ┌─────────────────────┐
│   frontend/      │     │   core.Engine        │
│   (goroutine)    │     │   - plugin lifecycle │
│   stdin / tui    │     │   - middleware chain │
│   只做 I/O       │     │   - command routing  │
│   不碰信号/退出  │     │   - event broadcast  │
└──────────────────┘     └─────────────────────┘
```

### 关键约定

1. **前端只做 I/O** — 不注册信号监听、不调用 StopAll、不发起进程退出。所有信号统一由 main 处理
2. **生命周期归 Engine** — `defer engine.StopAll()` 在 main 入口注册，覆盖所有退出路径
3. **前端通过 errCh 向 main 报告退出** — 正常退出发 nil，异常退出发 error
4. **Error 不 panic** — 启动阶段的错误用 `log.Printf` + `return`（defer 会自动触发 StopAll），不直接用 `log.Fatal`

---

## 中间件链（洋葱模型）

```
注册: [middleware A, middleware B, middleware C]
执行: A → B → C → handler → C → B → A
```

中间件注册顺序 = 进入顺序。每个 middleware 调 `next()` 进入下一层，`next()` 返回后执行收尾逻辑。

---

## Agent Plugin

`/agent` 命令启动 ReAct 循环：

```
User Input → system prompt + tools → LLM
  ↑                                    ↓
  │                              Tool Calls?
  │                              ├─ no  → 返回结果
  │                              └─ yes → 执行工具 → 追加结果
  └──────────────────────────────────────────┘
```

最大 15 轮迭代。工具集可扩展：默认内置 bash、read_file、write_file，插件可通过 Hub 注册额外工具。

### 旧全局命令与工具策略（sandbox）

bash 工具执行前经结构化决策链路（`ai-sandbox` 独立 module）；MCP、sys 和显式注册的外部工具通过 `core.Tool.Metadata` 接入同一策略：

```text
命令 → Assess（风险分级 benign-reserved + 副作用 Effects）→ Policy 决策矩阵 → allow / hitl / deny
工具 → NormalizeToolMetadata（缺失/非法 = unclassified）→ mode × risk → allow / hitl / deny
```

- **Rule ≠ Model**：正则规则引擎负责确定性判定；未知命令/工具（unclassified）默认进入 HITL（Unknown ≠ Safe），不静默放行。
- **deny > hitl > allow**：strict/readonly 拒绝 medium-reserved；normal 的 medium-reserved 进入 HITL；legacy auto 固定只放行 benign/low，其他风险进入 HITL；accept_edits 普通有界操作按 reviewer_min_risk..reviewer_max_risk（闭区间）分流，低于下限放行；复杂 shell 风险不高于上限仍进入 reviewer（即使低于下限），高于上限或 unknown 进入 HITL；`critical` 本身不等于硬拒。
- **外部工具显式 opt-in**：`requires_permission=true` 才进入统一工具策略；未标记的内部工具保持直通。`allow_always_key` 是稳定身份，不保存调用参数。
- **HardDeny 独立于风险等级**：denylist 命中直接拒绝，即使分类为 critical 也不进入 HITL；bash 的 `allow_rules` 与外部工具 `tool_allow_rules` 分开。
- 注入向量检测（命令替换/子shell/解释器 `-c`/eval/heredoc）与换行拆分封堵绕过。
- 审计：`audit_log: true` 时每次决策（含用户最终选择）落 `audit/audit.jsonl`，是未来模型训练数据。

### Session 安全决策（独立于 sandbox.mode）

session 审批状态类型包含 `manual`、`accept_edits`、`auto`，新 session 默认 `manual`。它与旧全局 `sandbox.mode` 是两个独立维度：旧 `normal`/`auto`/`off` 不映射成 session 模式。当前 ACP 控制面只允许设置 `manual` 和 `auto`，会拒绝 `accept_edits`。Manual 仍走旧权限审批路径，其中 `sandbox.mode=off` 会绕过 legacy `Evaluate` 策略；因此不能把 Manual 描述成受新 session engine 的 hard deny/宿主边界保护。Auto 新路径独立执行 session engine，不继承 legacy `off` 绕过；`strict`/`readonly` 的适用拒绝限制仍优先于 Auto 的授权和 reviewer。

新 reviewer 流程当前仅接入 Auto 下的 host-bound bash：bash 身份未绑定到宿主执行器时拒绝；外部工具缺少可信能力时也拒绝，不送 reviewer。Auto 决策顺序是输入/能力校验、hard deny 与宿主执行边界、适用的 legacy strict/readonly 限制、风险/effects 下限、force-human、当前 session 授权与确定性策略，最后才是 reviewer。只有策略要求复核的 bash 命令文本会发给 reviewer；reviewer allow 仅许可当次调用，不建立授权或覆盖前置拒绝。reviewer 缺配置、错误、超时、取消或无效输出均 fail closed，不回退人工审批。

reviewer 用顶层 `reviewer` 独立配置，不会继承 agent 的 `llm` provider/model。Auto 触发审查时只将待审查的 bash 命令文本发送到 reviewer endpoint；远端 endpoint 可能处理或留存该内容，配置前应确认其数据政策。`max_input_bytes` 在 provider 调用前校验输入；`max_output_bytes` 仅在 provider 返回后检查响应大小，不是传输层硬上限。provider 调用还有 `timeout_seconds` 和 `max_concurrent` 限制。省略 reviewer 配置即禁用 review，Auto 中需要 reviewer 的 bash 命令会被拒绝。

旧 `sandbox.allow_rules` 与 `sandbox.tool_allow_rules` 不自动授予 session 权限。daemon 当前 capability-gated ACP 控制面支持查询安全状态、设置 `manual`/`auto`、查看/撤销 session 规则，以及只读预览旧规则；设置 `accept_edits` 会被拒绝，逐条导入功能尚未实现，预览项不表示已授权。完整 CLI 与 Android 模式/规则管理流程尚未得到支持验证。session 安全控制不是 OS 进程沙箱，也不提供容器/seccomp 隔离；文件、网络、设备的实际执行限制仍由宿主/工具落实。

---

## 配置级联

```
In-memory config (runtime override)
  ↓ (fallback)
LLM_* 环境变量
  ↓ (fallback)
~/.config/goworker/.env 文件
```

`/model set` 写入 `.env` 文件，覆盖优先级最高的 in-memory config。
