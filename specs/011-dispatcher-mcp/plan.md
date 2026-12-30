# Implementation Plan: Dispatcher MCP & Frontend Workbench

> **Superseded**: Frozen, unimplemented plan. Feature orchestration in [spec 012](../012-feature-orchestrator/spec.md) replaces direct-task MCP and is the sole public worker model.

**Branch**: `feat/prepare-model-input`（仅规划） | **Date**: 2026-12-22 | **Spec**: [spec.md](spec.md)

## Summary

**一个 Dispatcher Service，两个 MCP caller scope，一条 ACP task timeline。** 主 Agent 和 frontend host 用 schema-first MCP 查/写同一份任务。Web/VS Code 经过各自的宿主连接 MCP，复用一份任务 UI 契约；完整 trace 与 worker 人审仍走可续接的 ACP。Worker 派发链路和任务存储不分叉。所有阶段都在关着的发布开关后推进。

```text
Main Agent → run-bound MCP client ──────┐
Web / VS Code → trusted host → MCP UDS ──┼─→ Dispatcher Service → task store + event log → ACP workers
Legacy CLI / authorized ACP ingress ─────┘           │
Web / VS Code host ← typed ACP observer / permission ┘
```

## Technical Context

| Area | Plan |
| --- | --- |
| Language / platform | 现有 Go workspace；`daemon`/`ai-runtime` 不抬 module floor。Darwin/Linux daemon，Node 22 Web gateway 和 VS Code extension，Android 可裁剪包回归。 |
| Dependencies | 对照 [research](research.md) 用官方 Go MCP SDK 做 adapter spike，验证本仓 build tags/依赖体积后锁版本；保留既有外部 stdio client。Node host 共用一份 MCP client；沿用项目依赖，transport 适配 Unix socket。 |
| Storage | 复用 JSONL 任务快照、事件与审计单 writer；新增元数据向后可读。入队 fsync、恢复、损坏检测和权限不能由 MCP adapter 自己另实现。 |
| Scope | 同 profile 本地宿主。Agent 授权按 canonical session + run + 操作；frontend viewer/operator 分开；默认无 dispatcher 新权限，无公网 MCP，无 worker 二次派发。 |
| Performance | 有界列表/历史页，后台任务独立于客户端。用 10k trace 夹具验证首屏与断线恢复；不为每行开观察会话，也不每轮注入整个 trace。 |
| Testing | Go TDD、fake ACP worker、真实临时 Git、JSONL 故障/重启与 race；Node 契约 fixtures、shared reducer、权限和 UI 回归，真实 daemon + Web 浏览器与 VS Code 宿主验收。受影响非展示逻辑覆盖率目标 ≥80%。 |

## Constitution Check

- **模块边界**：`ai-dispatch` 不 import daemon/runtime/MCP，编排保持协议适配器无关；daemon 拥有 MCP/ACP/CLI 与授权装配。`ai-runtime` 不理解 dispatcher 领域类型，必要改动限制为结构化工具结果、host attestation 和可见事件扩展点。前端不读 JSONL。
- **无重依赖**：优先复用工具接线、JSONL 与 UI 组件，不引入 SQLite、第二 writer 或前端 framework。SDK 增量在 T002 验证；不能通过 floor/裁剪再回到设计门审，不静默抬依赖。
- **安全默认**：只信宿主侧 caller scope。人工提交、worker 操作、合入三道独立门；Auto 不强塞人工弹窗或套 reviewer 绕开 `always_hitl`，strict/readonly 保留硬拒绝。无授权禁访问和写；旧入口纳入相同用例/授权规则。
- **测试优先**：每一阶段先加失败夹具；并发、权限、未启用 legacy 回归及跨 repo fixture 带版本验证。
- **可观测性**：复用 sandbox 与 audit；新增 dispatcher 稳定 reason codes、作业关联、用户决策与已确认执行结果。写效果成立前持久化相应决策，不把 tool args 中的凭证/worker 私有数据记入日志。

**Post-design gate**：设计满足边界，发布仍依赖权限凭证隔离/admission 故障夹具、SDK 构建探针和双端真机/浏览器验收结果。若部署无法隔离受管 worker 与宿主授权，保持新能力禁用而不是放宽规则。

## Project Structure

### Documentation

- [spec.md](spec.md) — 用户故事和完整发布范围
- [research.md](research.md) — 当前行为、选型与拒绝的方案
- [data-model.md](data-model.md) — 单写、事件、幂等、合入与收尾
- [contracts/mcp.md](contracts/mcp.md) — Agent 与 frontend tools、接入、权限
- [contracts/task-observer.md](contracts/task-observer.md) — ACP 回放/实时/权限
- [contracts/frontend.md](contracts/frontend.md) — 页面、宿主消息、交互与异常态
- [quickstart.md](quickstart.md) / [tasks.md](tasks.md) — 执行验收与工作拆分

### Source map

| Repository / area | Responsibilities |
| --- | --- |
| `goworker/ai-dispatch/{orchestrator,workspace}.go`, `ai-dispatch/task/` | task metadata、durable admission/record、Git/worker lifecycle、事件分页/seq；不依赖 MCP。 |
| `goworker/daemon/internal/plugins/dispatcher/` | 抽出 `service.go`、`mcp.go`、`observer.go`；保留 `plugin.go`, `review.go` 的生命周期/旧适配，统一 typed use case 和授权。 |
| `goworker/daemon/internal/{app,core/model}/`, `daemon/cmd/goworker/web.go`, `ai-runtime/config/` | plugin capability、配置/禁用、profile provisioning 与 Web launcher 信任接线。 |
| `goworker/daemon/internal/plugins/agent/`, `ai-runtime/{agent,mcp,middlewares}/` | MCP client、schema/结构化结果、运行级工具桥与 HITL（新 host 身份和最终入参校验，不改外部 MCP 信任默认）。task ref 进入 Agent 的可见事件流；在 daemon stream projection 按可信 `session_id/run_id/tool_call_id` 关联已接收回执，并走现有持久 journal；不能从任意模型文本构造。 |
| `goworker-vscode-extension/packages/core/src/{acp,contracts,views}/` | 共享 dispatcher SDK（MCP catalog/admin + ACP observe）、runtime schema validation、列表状态与 timeline 去重；从 daemon 同步协议 fixture。 |
| `goworker-vscode-extension/packages/acp-ui/webview/control-panel/`, `packages/acp-ui/src/protocol/` | 复用控制台、创建/审核面板、权限与 trace 显示；共享类型和事件映射。 |
| `goworker-vscode-extension/apps/{web,web-host}/`, `src/{extension.ts,views/taskPanel.ts}` | 宿主鉴权/配置、browser WS / VS Code IPC、深链接和跨端验收。不是另一个 `goworker-web` 仓库。 |

## Delivery and Cutover

| Package | Dependencies | Acceptance for merge behind disabled flag |
| --- | --- | --- |
| A. Protocol + service foundation | — | 两仓共用 fixtures；同一任务库；并发、幂等、版本、失败恢复、scope 覆盖。 |
| B. Agent MCP delegation | A | 真实 `tools/list/call` → human permit → durable task → scoped 查询/聊天跳转；自动模式、拒绝、无 plugin 都有负例。 |
| C. Frontend operator MCP + catalog/create | A | 同一 SDK 契约驱动两端列表/筛选、创建、worker/workspace、详情头；失败和只读可用。带 fixtures 在后端未合入前就可并行做 UI。 |
| D. Trace + worker permissions | A + C client 契约 | live/history/重连同序；observer 生命周期与 worker 独立；Web 和 VS Code 都可以处理受权 worker 请求。 |
| E. Review + task management | A + C，联测依赖 D | 从同一 trace 进入审核；完整完成/取消/拒绝/人工合并收尾，错误与竞态态都可见。 |
| F. Cross-repo validation + release | B–E | 新旧版本矩阵、双端真实验收、启动说明和回退演练通过才开功能。 |

- 配置默认保持旧行为。新模式须显式启用，两端按 capability 与认证配置配套切换。完整 API 发版满足 dispatcher-only 裁剪模式（不发布 Agent 工具，仅 frontend/CLI 管理）；agent-only 或 no dispatcher 时无 MCP UDS / task UI 能力，无聊天退化。
- 服务兼容迁移保留旧 task ID、目录、worker ACP。撤回先关闭 `agent_enabled` 停止新 Agent 派发，再禁 frontend 写，留受权只读/观察直到在途任务和审核有去处；必要时停服务保留原数据后使用同一新版本回退 flag，未处置 `merging` 等操作时不重启为旧的非授权入口。二进制降级只在停止写并备份后按兼容列表验证，旧二进制未验证可保留 additive fields 前不可接管写；不靠恢复旧快照抹掉升级后任务。
- 旧 ingress 迁移期保留，不在新 mode 降级成无授权读写。Web cutover 连真实 daemon 启动的网关验收，不拿纯 mock 渲染代替；双端未通过不宣称完成、不开新入口。
