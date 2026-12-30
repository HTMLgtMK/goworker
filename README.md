# goworker

A modular REPL agent terminal in Go — plugin-based, middleware-driven, LLM-ready.

## Architecture

Six Go modules in one workspace (`go.work`), layered as an SDK. `ai-core` / `ai-sandbox` / `ai-memory` / `ai-dispatch` are standalone, independently-releasable; `ai-runtime` aggregates core+memory+sandbox into an out-of-the-box agent for external projects; `daemon/` is the agent backend consuming `ai-runtime` — one shared assembly (`internal/app`) behind per-frontend shells (CLI `cmd/goworker`, Android `mobile/` via gobind) and the Feature orchestration host (`internal/plugins/dispatcher`).

```
ai-memory/                     ← standalone: MTM task archive + LTM facts; service storage uses embedded SQLite
ai-sandbox/                    ← standalone: command safety layer (risk benign-reserved → policy → allow/hitl/deny), stdlib only
ai-core/                       ← pure engine kernel: spec protocol + ReAct engine + core types + engine middlewares
│  ├── spec/                   ← Hub, Command, Plugin, Context (pure protocol)
│  ├── core/                   ← Tool, Message(+Thinking/Custom), Usage, Compressor
│  ├── config/                 ← LLMConfig/MemoryConfig + validators (engine needs)
│  ├── agent/                  ← ReAct loop (zero sandbox/memory deps; emits thinking tokens)
│  └── middlewares/            ← usage/iteration/compression/memory (MemoryClient as local interface)
ai-dispatch/                   ← standalone internal worker execution substrate, stdlib only
│  ├── protocol/               ← JSON-RPC 2.0 conn + ACP REV_1 types/methods (initialize/session.*/permissions)
│  ├── task/                   ← Task state machine + JSONL child-task snapshots + event contract
│  └── dispatch                ← Client drives worker subprocesses; internal Server supports ACP control
ai-runtime/                    ← aggregation: out-of-the-box agent for external projects
│  ├── config/                 ← aggregated Config{LLM,Memory,Sandbox,Session,MCP,Orchestration} + Paths + event contract
│  ├── provider/               ← LLM protocol adapters: BaseProvider + openai/ + anthropic/
│  ├── agent/                  ← agent SDK: Session + SessionDeps + RunRequest/RunCallbacks + DefaultTools
│  ├── middlewares/            ← HITL middleware (sandbox decision gating)
│  ├── session/                ← conversation store (checkpoint/rewind)
│  ├── mcp/ skills/ logger/    ← moved from daemon, reusable
daemon/                        ← agent backend: engine + plugins + shell per frontend + orchestration host
│  ├── cmd/goworker/           ← CLI 壳：daemon/tui 运行模式 + acp/status/web/service 子命令 + 信号处理
│  ├── mobile/                 ← Android Agent-only 壳（gobind 入口，ACP Host）
│  ├── internal/app/           ← 装配层：Application（配置→日志→Engine→RegisterPlugins→StartAll）+ config/
│  ├── internal/core/          ← engine + model（通用 Plugin/Capability 协议）
│  ├── internal/plugins/agent/ ← Agent 内置插件（可由 Build Tag 裁剪）
│  ├── internal/plugins/dispatcher/ ← Feature orchestration plugin (internal package path; build-time optional)
│  └── internal/cli/           ← stdin REPL + statusbar (subscribes ai-runtime events); external editors connect via the app ACP service (frontend/acp.sock)
docs/architecture.md           ← detailed architecture doc
docs/main-flow-use-case.md    ← end-to-end user journey across Goworker capabilities
docs/dispatcher.md             ← Feature orchestration and internal worker ACP substrate
docs/vscode-acp-integration.md ← VS Code 扩展接入对接（frontend/acp.sock、能力协商）
daemon/mobile/PROTOCOL.md      ← ACP 客户端协议契约（能力协商、session 面、x-device 设备能力扩展）
```

```
daemon ──→ ai-runtime ──→ ai-core ──→ (zero goworker deps)
      │         ├──→ ai-memory
      │         └──→ ai-sandbox
      └──→ ai-dispatch ──→ (stdlib only)
```

### Core Concepts

- **Engine** — single center of the system. Handles plugin registration, command routing, middleware chain, event broadcasting.
- **Plugin** — self-contained module with `Init(hub)`, `Start()`, `Stop()`. Registers commands & tools through Hub.
- **Hub** — adapter that exposes a limited API from Engine to plugins (function-pointer struct pattern).
- **Middleware** — onion model middleware chain wrapping every command execution.
- **Command** — slash commands like `/help`, `/agent`, `/model`.
- **ReAct Agent** — Think→Act→Observe loop with multi-provider LLM (OpenAI-compatible / Anthropic Messages) + tool calling; thinking tokens stream end-to-end.
- **Worker substrate** — the internal `ai-dispatch` module provides ACP worker execution and task persistence for Feature orchestration. Public task submission and lifecycle management are Feature-scoped through `/orchestration`; generic task commands are not exposed.
- **ACP dual role** — goworker speaks the Agent Client Protocol on both sides: as Client it spawns worker agents; as Agent it serves the main conversation to external editors over `<config-dir>/frontend/acp.sock` and exposes itself as a worker via `goworker acp`. Feature orchestration's internal ACP endpoint remains `<config-dir>/dispatch/acp.sock`; it is not a public standalone task submission API. Client-facing protocol contract: [`daemon/mobile/PROTOCOL.md`](daemon/mobile/PROTOCOL.md).

### Feature orchestration

Feature orchestration is the public worker workflow. It groups dependent worker tasks into a reviewable Feature; there is no standalone task submission surface or enable gate. Configure workers under `orchestration`:

```yaml
orchestration:
  workers:
    - name: local
      command: claude-agent-acp
      on_permission: deny
  default_worker: local
  max_parallel: 2
```

Use `/orchestration import <manifest.json> --dry-run`, inspect the preview, then confirm with `--confirm`. The manifest has a `title`, an optional `cwd` array (the Feature's authorized working-directory scope; absolute existing directories; defaults to `/tmp`), and `tasks`. `cwd` is optional per task and must stay inside the Feature `cwd` scope after symlink resolution (first directory is the worker's primary cwd; code tasks use it as their Git repository). When `sandbox.allowed_work_dir` is configured, Feature `cwd` directories must also resolve inside it. Each task has a unique `key`, `title`, optional `worker`, `kind` (`code` or `general`), optional `depends_on` keys, and optional `review` (boolean, default `true`) declaring whether that task's orchestration flow includes a review node. Tasks without a review node are delivered automatically after execution succeeds; tasks with one suspend on a persisted REVIEW Interaction. `/orchestration list`, `/orchestration show <feature_id>`, `/orchestration cascade`, `/orchestration detach`, and `/orchestration finalize` manage Features; `/orchestration workers` lists workers. Code children use isolated Git worktrees; general children do not.

Tasks / Executions / Interactions follow the domain model in [docs/dispatcher-domain-model-refactor.md](docs/dispatcher-domain-model-refactor.md): Task states are `created`/`queued`/`running`/`completed`/`failed`/`cancelled`, executions can be paused and resumed by ID or retried as a new execution, and review/approval requests are persisted interactions rather than task statuses. Feature status is a read-time projection (`pending` / `running` / optional `review` / `awaiting_finalize` / `done` / `closed_partial`).

Actions are scoped by `feature_id` and `task_key` (`resolve` / `reject` / `cancel` / `cascade` / `detach` / `finalize`), and the daemon's `allowed_actions` is authoritative. The daemon also exposes REST + SSE on `<config-dir>/dispatch/api.sock` (target protocol shape) while the first-stage public interface remains ACP. The Web and VS Code Feature Review Console share the same Feature snapshot and consume domain events with disconnect/resync. See the [orchestration guide](docs/dispatcher.md#12-feature-编排与审查台) and [acceptance gates](specs/012-feature-orchestrator/quickstart.md).

### Agent Plugin

The `/agent` command runs a ReAct agent with built-in tools:

- `bash` — execute shell commands
- `read_file` — read files with offset/limit
- `write_file` — write files with auto-mkdir

Command safety (`sandbox`): legacy `bash` policy uses a structured decision
chain — `Assess` (risk level benign-reserved + side-effect dimensions) → `Policy`
matrix → `allow / hitl / deny`. Unknown commands default to HITL confirmation
(Unknown ≠ Safe); regex rules stay deterministic. Injection vectors (subshell,
interpreter `-c`, eval) and newline-joined commands are flagged. With
`sandbox.audit_log: true`, session-policy decisions append redacted records to
`audit/audit.jsonl`; see the security quickstart for coverage and limitations.

Session security stores an approval mode per session: `manual` (default),
`accept_edits`, or `auto`; the value is independent of `sandbox.mode`. The ACP
control plane supports setting all three modes. Manual bash calls use the
session policy engine; permission-gated external tools use their declared legacy
risk policy. Auto and Accept Edits can use the reviewer on policy-routed calls;
external tools need a valid risk declaration in Accept Edits. `sandbox.reviewer_min_risk`
and `sandbox.reviewer_max_risk` set its inclusive reviewer range (both default to
`medium`): ordinary bounded commands below the minimum are deterministically allowed;
commands in range go to the reviewer. Complex shell commands at or below the maximum
still go to the reviewer, even below the minimum. Higher-risk and missing or invalid
external declarations go to HITL. Legacy `sandbox.mode: auto` is separate and always
allows only benign/low; all higher risks go to HITL. Hard denies, host execution
boundaries, and applicable legacy `strict`/`readonly` restrictions take precedence.
In `accept_edits`, host-trusted structured file writes to sensitive paths require
human approval even when a session grant exists. In `auto`, they remain subject to
the Auto policy and may be approved by the reviewer. Unverified file operations are
unclassified. This does not infer capabilities from MCP or device declarations.
Reviewer denial, errors, or unavailable configuration fail closed without a human-
approval fallback.

When no reviewer provider or model is configured, review uses the current chat
provider and model in a separate request. A reviewer may instead use a registered
provider/model or an independent inline provider. Commands or external tool
arguments being reviewed are sent to that provider and may leave the machine.
Choose a provider whose data handling is acceptable. `max_input_bytes` checks the operation before the provider call.
`max_output_bytes` checks the response after the provider returns; it is not a
transport-level response size cap. Provider calls also have a configured timeout
and concurrency limit.

Legacy `sandbox.mode` values (`normal`, `auto`, `strict`, `readonly`, `off`) are
not session approval modes. `sandbox.mode: off` bypasses the legacy `Evaluate`
policy, but session-policy bash decisions in Manual and Auto do not inherit this
bypass: hard-deny and applicable host restrictions remain in force. Manual
permission-gated external tools with `off` require human approval. Old
`sandbox.allow_rules` and `sandbox.tool_allow_rules` are not
automatically applied to sessions. The daemon's capability-gated ACP control
currently accepts `manual`, `accept_edits`, and `auto` mode changes, exposes session state and rule
listing/revocation, plus legacy-rule preview and explicit selection for import into
the current session. CLI users can run `/security help` after creating a session;
control lease acquisition is explicit and changes require a current revision.
This policy layer is not an OS sandbox:
tools/hosts must enforce real filesystem, network, and device boundaries.

Multiple LLM providers are supported per config (`llm.providers.<name>.type`: `openai` or `anthropic`, with `auth_type`/`max_tokens`/thinking options for Anthropic); `/model` edits the default one.

Configure LLM endpoint via `/model`:

```
/model                            ← view config
/model list                       ← list providers
/model use <provider>             ← switch default provider
/model set endpoint=http://localhost:8000/v1
/model set model=gpt-4o
/model set api_key=sk-xxx
/model set context_window=32768   ← model context window (tokens), enables ctx % in status bar
/model set global.compress_at=0.8     ← auto-compact threshold (0-1), 0 disables
/model set global.compact_keep=10     ← keep last N messages verbatim when compacting
/model set global.max_iterations=20   ← ReAct loop iteration cap
/model set global.thinking_show=true  ← stream the model's thinking to the terminal
```

Provider fields: `endpoint`, `model`, `api_key`, `context_window`,
`thinking_request_mode`, `thinking_effort`, `auth_type`, `max_tokens`.
Global fields are prefixed with `global.` — see `/model help`.

History compaction:
- `/compact` — LLM-rolls up old messages into a summary, keeps the recent tail
- Auto — fires before a model call when estimated usage ≥ `compress_at` × window
- `/history` — inspect the current conversation contents
- `/rewind` — list checkpoints, or `/rewind <n>` to restore that conversation view
- `/usage` — token usage breakdown for the current session
- `/new` — end the session: consolidate memory → clear STM → inject reminders next run

Skills:
- Drop `SKILL.md` files in `~/.config/goworker/skills/<name>/` (user) or `.goworker/skills/<name>/` (project)
- Each skill registers as a `skill_<name>` tool; the agent loads the instructions on demand (not resident in the system prompt)
- `/skills` — list loaded skills

SKILL.md format (frontmatter `name` is required, `description` guides when the agent loads it):

```markdown
---
name: gofmt
description: 用 gofmt 格式化 Go 代码
---
1. Run `gofmt -w .` on the target package
2. ...
```

MCP servers:
- Add stdio servers under `mcp.servers` in `config.yaml`:
  ```yaml
  mcp:
    servers:
      - name: filesystem
        command: npx
        args: ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"]
  ```
- Server tools register as `mcp_<server>_<tool>` and are available to the agent
- MCP bridges attach `risk_level=unclassified`, `requires_permission=true`, and a stable `allow_always_key` by default when the server provides no trusted classification
- normal/auto/strict/readonly sandbox modes apply to MCP tools; legacy `auto` always allows only benign/low risk and requires HITL above low
- Bash command rules remain compatible with the `001-command-decision-engine`; external-tool approval uses independent `tool_allow_rules`
- Full policy contract: `specs/005-unified-tool-risk-policy/`
- `/mcp` — check server connection status


Memory (`ai-memory/`):
- Two-layer model: MTM (task archive, open/closed, cross-session summary) + LTM (distilled facts)
- Every query retrieves top-K relevant memory (open tasks + facts) and injects it into the prompt
- Standalone domain module; service storage uses an embedded pure-Go SQLite driver, while `Retriever` leaves room for RAG/embedding backends
- `/memory` manage facts, `/task` manage task archive, `/new` / `/compact` consolidate the session

### MemoryService rollout and restore

The shipped configuration defaults to `memory.backend: service` for owner-bound local SQLite storage. Manual memory operations are available; background extraction/consolidation and the local HTTP socket remain disabled by default. See the [MemoryService management API reference](docs/memory-service-api.md) for endpoints, parameters, and responses, and the [rollout quickstart](specs/010-memory-service/quickstart.md) for authorization and recovery safeguards.

A service database is bound to one local profile owner. Do not copy `service.sqlite` into another profile or delete/change its owner manifest to work around a mismatch. For restore, stop all Goworker processes first and restore the database together with that profile's matching manifest as one consistent backup; a missing or mismatched binding must fail closed. After service cutover, switching back to legacy is not a rollback path; use a verified whole-profile backup and the documented migration procedure instead.

## Configuration

Everything lives in a single `~/.config/goworker/config.yaml`, written atomically
(tmp + rename) by `/config` and `/model set`. Set `GOWORKER_CONFIG_DIR` to
relocate the whole directory — skills, logs and audit logs derive from it.

```yaml
llm:
  current: {provider: openai, model: gpt-4o}
  compress_at: 0.8
  providers:
    openai:
      type: openai
      endpoint: https://api.openai.com/v1
      api_key: sk-xxx
      models:
        gpt-4o:
          context_window: 128000
          thinking:
            request_mode: auto    # auto | enable_thinking | reasoning_effort
            effort: medium        # low | medium | high
```

When `providers` is present it replaces the built-in registry. OpenAI model
context window and thinking settings have defaults; Anthropic models require
`context_window` and `max_tokens`. Older single-model LLM formats are rejected;
use `current` and `models` as shown above. Existing installations must manually
rewrite legacy settings before upgrading; see the [LLM configuration migration
guide](daemon/docs/config-migration.md) for field mappings, credential handling,
verification, and rollback. No automatic migration or compatibility parsing is
provided.

(This sample is pinned by a test — `TestReadmeSampleConfigParses` — so it can't
drift away from what the loader actually accepts.)

Optional independent security reviewer configuration (example limits are explicit,
not defaults):

```yaml
reviewer:
  provider:
    type: openai
    endpoint: https://review.example/v1
    api_key: "<review-provider-key>"
    models:
      security-reviewer:
        context_window: 8192
        thinking:
          request_mode: auto
          effort: medium
  model: security-reviewer
  timeout_seconds: 15
  max_input_bytes: 4096
  max_output_bytes: 1024
  max_concurrent: 2
```

The selected `reviewer.model` must exist under `reviewer.provider.models` for this
inline form. A registered provider can instead be selected with `provider_name`
and `model`; omitting the reviewer selection uses the current chat provider/model.
Keep credentials out of checked-in files. Policy-routed bash and external tool
calls can be reviewed in Auto and Accept Edits. The selected provider receives the
command text or external tool arguments, so treat remote review as data outbound.
`max_output_bytes` is checked after the provider returns and does not cap response
transfer size.

Feature orchestration uses the internal `dispatch` storage directory, but public task creation and management are Feature-only. The internal endpoint at `<config-dir>/dispatch/acp.sock` remains part of the worker ACP substrate and does not accept standalone task submissions.

Config: YAML at `~/.config/goworker/config.yaml` (`GOWORKER_CONFIG_DIR` relocates the whole runtime dir — one dir per instance when running multiple goworkers).

## Getting Started

The default memory backend is the owner-bound local `service` store. In the TUI, `/memory` and `/task` provide manual memory management without extra provider configuration; background extraction/consolidation and the local HTTP listener stay disabled by default.

```bash
cmake -B build && cmake --build build   # -> build/bin/goworker（版本号经 git describe 注入）
./build/bin/goworker                    # daemon 模式（默认）：service 形态，banner 后安静运行
./build/bin/goworker --tui              # 交互式终端 REPL（原默认行为）
./build/bin/goworker status             # 查看运行中 daemon 的状态（--json 输出原始快照）
./build/bin/goworker web                # 托管启动 web 网关（Node，见下）
./build/bin/goworker service install    # 注册 macOS LaunchAgent 服务（见下）
./build/bin/goworker acp                # ACP worker 模式（被 dispatcher/编辑器驱动）
./build/bin/goworker -version           # 版本信息

cmake --build build --target test       # 全量测试
cmake --build build --target vet
cmake --build build --target instance   # 生成本地隔离子实例目录（多运行时）

# 交叉编译
cmake -B build -DGOOS=linux -DGOARCH=amd64 && cmake --build build

# 无 CMake 时：go run（workspace 内，开发用；临时二进制不能注册 service）
cd daemon && go run cmd/goworker/main.go
```

## Usage

| 命令 | 说明 |
|------|------|
| `goworker`（= `--daemon`） | daemon 模式（默认）：service 形态跑后台服务，banner 后安静运行 |
| `goworker --tui` | 交互式终端 REPL（原默认行为） |
| `goworker status [--json]` | 查看运行中 daemon 的状态 |
| `goworker web [flags]` | 托管启动 web 网关（Node） |
| `goworker service <action>` | 注册/管理 macOS LaunchAgent 常驻服务 |
| `goworker acp` | ACP worker 模式（被 dispatcher/编辑器经 stdio 驱动） |
| `goworker -version` | 版本信息 |

### 运行模式

daemon 模式只装配后台服务（frontend ACP、dispatcher ingress、status socket），启动时
stdout 打印一段 banner（版本 / 各 socket 端点 / config / 日志路径）后保持安静，等
SIGINT/SIGTERM 收尾；详细运行日志按配置走 stderr 与日志文件。`--tui` 额外起 stdin REPL；
`--daemon` 与 `--tui` 同时给出直接报错。

### status

`goworker status` 拨号 `<config-dir>/status.sock` 读取运行快照：版本、PID、uptime、模式
（daemon/tui）、config/日志路径，并对 frontend/dispatch socket 做 100ms 拨号探活；
`--json` 输出原始快照。daemon 未运行 / socket 残留时给出对应提示（残留文件下次启动自动清理）。

### service（macOS launchd 常驻）

```bash
goworker service install [--web]                       # 注册 daemon（--web 连网关）为 LaunchAgent
goworker service start|stop|restart [daemon|web|all]   # 生命周期（默认目标 daemon）
goworker service status                                # agent 状态 + daemon 运行快照
goworker service uninstall                             # 卸载全部
```

- plist：`~/Library/LaunchAgents/com.goworker.{daemon,web}.plist`；`RunAtLoad` 登录自启 +
  `KeepAlive` 崩溃自动拉起（ThrottleInterval 10s）；日志在 `~/Library/Logs/goworker/`
- launchd 不继承 shell env：install 时把当前 `PATH` 与 `GOWORKER_*`（如
  `GOWORKER_CONFIG_DIR`、`GOWORKER_WEB_PORT`）烘焙进 plist —— 先设好环境变量再 install
- web 服务的 ProgramArguments 是 `[goworker, web]`（入口解析逻辑单源），不是直接跑 node
- 已在跑但不受 launchd 托管的 daemon / 端口已被占用会拒绝 install（防 socket 冲突崩溃
  循环）；`go run` 的临时二进制拒装，先构建到固定路径

典型部署：

```bash
cmake -B build && cmake --build build
./build/bin/goworker service install --web    # daemon + 网关双双常驻
./build/bin/goworker service status           # 验证
```

### web（Node 网关托管）

```bash
goworker web [--entry <gateway.js>] [--port N] [--host H] [--workspace DIR]
```

入口解析优先级：flag > `GOWORKER_WEB_ENTRY` > config `frontend.web.entry` > 自动探测
`~/Work/*/apps/web-host/dist/gateway.js`（`src/gateway.ts` 兜底，npx tsx 运行）。workspace
未显式指定时从 `apps/web-host` 布局派生仓库根注入 `GOWORKER_WEB_WORKSPACE`（托管启动时
网关 cwd 不可信）；端口默认 5177、host 默认 127.0.0.1。子进程跑在独立进程组，轮询
`/api/health` 报就绪，随信号收停整组不留孤儿 node；daemon 未运行只提示不阻塞（网关自带
socket 重连），端口已被占用时拒绝启动。

config.yaml 对应段（均可省略走默认 / 自动探测）：

```yaml
frontend:
  web:
    entry: ""          # 网关入口路径；空 = 自动探测
    port: 5177
    host: 127.0.0.1
    workspace: ""      # 空 = 从 entry 派生（apps/web-host 布局命中时）
```

Multiple profiles keep their internal worker ACP state under each config directory's `dispatch/` path. The endpoint `<dir>/dispatch/acp.sock` is internal worker substrate only, not a general task-ingress API.

Build with the version stamped in:

```bash
cd daemon
go build -ldflags "-X github.com/tinguo/goworker/daemon/internal/version.version=v0.1.5" \
  -o goworker ./cmd/goworker
./goworker -version
```

`commit` / commit date / dirty-worktree flag come from Go's own build metadata
(`-buildvcs`, on by default) — no ldflags needed, and they work for local
`go run` builds too. Only the semver string has to be injected.

### CMake orchestration (optional)

CMake drives the same `go build` for local development — version stamping,
common targets, cross-compilation, multi-instance bootstrap:

```bash
cmake -B build && cmake --build build      # -> build/bin/goworker (version via git describe)
cmake --build build --target test          # go test across the workspace (module list read from go.work)
cmake --build build --target vet
cmake -B build -DGOOS=linux -DGOARCH=amd64 && cmake --build build   # cross-compile
cmake --build build --target instance      # bootstrap an isolated instance dir
```

**Plugin selection at build time**: plugins are compiled in by default — the
same as a bare `go build`, which is what CI and release use. `GOWORKER_NO_PLUGINS`
lists the plugins to leave out; each name becomes a `goworker_no_<name>` build
tag that removes it at compile time:

```bash
cmake -B build                                        # default: every plugin compiled in
cmake --build build --target goworker-full             # full explicit artifact
cmake --build build --target goworker-agent            # Agent-only artifact
cmake --build build --target goworker-dispatcher       # Dispatcher-only artifact
cmake --build build --target goworker-minimal          # no-plugin artifact
cmake -B build -DGOWORKER_NO_PLUGINS=agent            # legacy goworker target: no agent plugin
cmake -B build -DGOWORKER_NO_PLUGINS=dispatcher       # legacy goworker target: no dispatcher plugin
```

The wiring lives in `daemon/internal/builtin` and `daemon/internal/pluginregistry`: each
compiled-in plugin self-registers its descriptor, while the Application constructs
factories in deterministic dependency order. CMake's legacy `GOWORKER_NO_PLUGINS`
option remains supported. CMake's cache is sticky: after changing `GOWORKER_NO_PLUGINS`,
pass `-D` explicitly or delete `build/` when switching back to the default.

Android Agent-only AAR:

```bash
daemon/mobile/build-aar.sh                         # -> build/goworker-agent.aar
GOWORKER_AAR=/tmp/goworker-agent.aar daemon/mobile/build-aar.sh
```

The script passes `goworker_no_dispatcher`, verifies that the Agent implementation is
in the mobile dependency graph, and rejects Dispatcher-linked builds. Android-side
file, permission, MCP/Tool, and Activity lifecycle adapters use the ACP client-ward
contract described in [`daemon/mobile/PROTOCOL.md`](daemon/mobile/PROTOCOL.md).

## CI & Release

| Workflow | Trigger | Does |
|----------|---------|------|
| `ci.yml` | push / PR to `master` | gofmt, `go vet`, `go test -race`, build — module list read live from `go.work` |
| `release.yml` | push to `master` | auto-bump patch tag → **manual approval gate** → build linux/darwin × amd64/arm64 → publish release + checksums |
| `pr-review.yml` | PR opened / updated | fetch diff → LLM review → one review comment with a 修改点 / 是否准入 breakdown plus inline comments on the changed lines; findings that can't be anchored collapse at the bottom |

Release needs a `release` environment with required reviewers configured (the
approval gate), plus a `LLM_API_KEY` secret for PR review. `LLM_BASE_URL` and
`LLM_MODEL` are optional repo variables — without them the review falls back to
`https://api.openai.com/v1` and `gpt-4o-mini`.

Windows binaries are not published: the bash tool's process-group handling
(`Setpgid` / `kill(-pid)`) is Unix-only, so `GOOS=windows` doesn't compile yet.

## Why goworker?

Built from scratch to understand how REPL agents work under the hood — plugin systems, middleware chains, streaming LLM APIs, ReAct loops. Inspired by coworker (Kotlin), OpenCode, and Claude Code.
