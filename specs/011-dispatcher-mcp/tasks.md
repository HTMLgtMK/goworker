---
description: "Executable backlog for the full Dispatcher MCP + Web/VS Code release"
---

# Tasks: Dispatcher MCP & Frontend Workbench

> **Superseded; do not execute or mark complete.** These tasks describe the frozen direct-task MCP proposal, which is replaced by [Feature orchestration](../012-feature-orchestrator/tasks.md). Existing checkbox state is historical and is not implementation evidence.

**Input**: [spec.md](spec.md), [plan.md](plan.md), [data-model.md](data-model.md), [contracts/](contracts/), [quickstart.md](quickstart.md).  
**Path convention**: 路径以 `goworker` 为根；`../goworker-vscode-extension` 是真实 frontend 仓库。新文件名为预定落点。  
**Test rule**: 每组先跑新增失败夹具，再实现，复跑绿灯；纯视觉不硬凑覆盖率。`[P]` 表示前置就绪后可在不同文件独立推进，不代表此刻可跳过前置。

## Phase 1 — Setup

- [ ] T001 [P] 在 `specs/011-dispatcher-mcp/contracts/fixtures/` 固化 agent/viewer/operator MCP capability、正常/错误 payload、旧/新 trace epochs 与 frontend IPC 夹具；用同一发布产物同步到 `../goworker-vscode-extension/contracts/`，设漂移检查。
- [ ] T002 [P] 在 `daemon/internal/plugins/dispatcher/mcp_interop_test.go` 做官方 MCP SDK 的 in-memory 与 Unix Streamable HTTP spike，记录 Go floor、依赖增量、裁剪构建和独立标准 client 互操作到 `specs/011-dispatcher-mcp/research.md`，过门禁后再锁依赖。
- [ ] T003 [P] 在 `ai-dispatch/testdata/` 加可控 ACP worker 与临时 Git fixture：暂停、权限请求、退出故障、10k events、两条目标分支及冲突；Web/VS Code 真环境验收共用。

## Phase 2 — Foundation (A)

**Gate**: 同一 dispatcher service 完成持久受理、权限、结果和读边界，外部 frontend/Agent 未接线时可用 fixture 验证。

- [ ] T004 [P] 在 `ai-dispatch/task/store_test.go` 与 `daemon/internal/plugins/dispatcher/admission_test.go` 先测半写、同步失败、同键/异键并发、stop/cancel/launch 竞争、重启无重复。
- [ ] T005 [P] 在 `daemon/internal/plugins/dispatcher/authority_test.go` 先测来源/会话/工作区伪造、viewer 覆盖、过期/跨 profile grant、旧记录归属、配置禁用以及权限遗漏时的失败。
- [ ] T006 在 `ai-dispatch/task/{task,store}.go` 落 additive `revision/origin/session/scope/request_key`、受理 fsync、半写恢复和作用域索引；旧 ID 与快照可读，失败不更新内存快照。依赖 T004。
- [ ] T007 在 `daemon/internal/plugins/dispatcher/service.go` 和 `ai-dispatch/orchestrator.go` 实现统一 preview/admit/launch/recovery；worker 路由、受理容量与启动原子化，授信目录与工作树校验，general 任务隔离目录，再解决旧入口与同步 ACP 占槽一致性。依赖 T003–T006。
- [ ] T008 在 `daemon/internal/plugins/dispatcher/catalog.go`、`review.go` 落 typed worker/workspace/catalog/task/result DTO、角色投影、筛选/计数/游标、日志同源审核小结及有界返回；为前端 action projection 预留 revision 和 trace meta。依赖 T001、T006。
- [ ] T009 在 `ai-runtime/config/spec.go`、`daemon/internal/app/paths.go`、`daemon/internal/core/model/`、`daemon/internal/plugins/dispatcher/authority.go` 落 opt-in、profile scope、worker eligibility、workspace allowlist、grant 配对/撤销及接线；保障 worker 无宿主凭证，no-dispatcher 不装 endpoint。依赖 T005。
- [ ] T010 在 `daemon/internal/plugins/dispatcher/mcp.go`、`ai-runtime/mcp/{types,client}.go` 实现标准 MCP lifecycle、role-aware tool registry、输入输出校验、稳定业务错误、结构化返回与 text fallback；启动私有 UDS 和进程内 transport。工具只能打 service；覆盖 MCP methods、version、Origin/Host、尺寸、认证和直接调用未发现工具。依赖 T001/T002/T007–T009。

## Phase 3 — US1: Agent delegation (B)

**独立验收**：fake provider 发现 MCP 工具，批准有任务、拒绝无任务，另一个会话无法读取；回执能在聊天里变成可信 task ref。

- [ ] T011 [P] [US1] 在 `daemon/internal/plugins/agent/dispatcher_mcp_test.go`、`ai-runtime/middlewares/hitl_test.go` 先测请求清单、最终参数审批、Auto/Strict 效果、重复调用和跨会话查/发现 admin 工具负例。
- [ ] T012 [US1] 在 `daemon/internal/plugins/agent/{tools,dispatcher_mcp}.go`、`ai-runtime/agent/session.go` 接 main Agent 的 run-bound MCP client；按 `tools/list` 序列化 definitions，使用可信 run/session/cwd，预检准确投影，批准授权绑定到本次最终调用，MCP server 对相同绑定再验一次。依赖 T009–T011。
- [ ] T013 [US1] 在 `daemon/internal/agentcontrol/`、`ai-runtime/agent/supervisor.go` 与 daemon ACP event adapter 接已受理 `task_id` 的可见回执和重放投影，绑定 run 与真实 tool call，断线发生在受理后不丢已落盘任务。一般第三方 MCP 和 `goworker acp` worker 不获得任何新工具。依赖 T012。
- [ ] T014 [US1] 在 `../goworker-vscode-extension/packages/core/src/contracts/messages.ts`、`../goworker-vscode-extension/packages/acp-ui/src/protocol/extensionHostMessages.ts` 接受信 task ref 导航卡和反向回聊天的授权回归；Web 与 VS Code host 分流复用同一消息，不执行模型命令链接。可先用 T001 fixture 联测，双端真跳转依赖 T021/T022。

## Phase 4 — US2: Frontend catalog, detail header & create (C)

**独立验收**：不用 Agent，Web 和 VS Code 能打开同一任务目录、详情、挑 workspace/worker 并新建任务；带筛选断线、多页和只读覆盖。

- [ ] T015 [P] [US2] 在 `../goworker-vscode-extension/packages/core/test/unit/` 先测 MCP 生命周期、catalog 每页计数、stale cursor、异常响应和请求取消，复用 daemon fixture；host 遇权限失败不得切 legacy 写。
- [ ] T016 [P] [US2] 在 `../goworker-vscode-extension/packages/acp-ui/webview/control-panel/test/` 先测表单及错误状态，评估 `ControlPanel.test.ts` / `treeRows.test.ts` 现有规则；覆盖键盘、筛选、ID 复制、失败不丢输入和预览/提交幂等键。
- [ ] T017 [US2] 在 `../goworker-vscode-extension/packages/core/src/acp/{dispatcherClient,dispatcherMCP}.ts` 建共享 MCP typed client 连接 Unix socket，解析 role、workspace/workers、preview/submit/list/get；保留 ACP transport 仅用于观测或明确的旧兼容模式。依赖 T001/T015；T010 后联真。
- [ ] T018 [US2] 在 `../goworker-vscode-extension/packages/core/src/views/controlPanel/` 和 `packages/core/src/contracts/` 的共享逻辑中完成筛选、page cursor/全量 counts、缓存与 active poll、错态转换和 task header projection，不把 Web 和 extension 两份状态机分开。依赖 T015/T017。
- [ ] T019 [US2] 在 `../goworker-vscode-extension/packages/acp-ui/webview/control-panel/src/{ControlPanel.tsx,bindHost.ts,treeRows.ts}` 加列表/筛选/翻页/连接态；用同一 UI 加新建表单与预览确认，viewport/主题/键盘可用，不改聊天主面。依赖 T016/T018。
- [ ] T020 [P] [US2] 在 `daemon/cmd/goworker/web.go` 与 `../goworker-vscode-extension/apps/web-host/src/dispatcherConfig.ts`、`src/gateway.ts` 增加 host provisioning 与 browser viewer/operator 鉴权；拦不合法 Origin/跨站写；仅已认证的 viewer 可降只读，无授权不读不写，不给 generic MCP 代理。依赖 T009/T010。
- [ ] T021 [US2] 在 `../goworker-vscode-extension/apps/web-host/src/{hub,gateway,taskChannel}.ts` 与 `../goworker-vscode-extension/apps/web/src/` 接共享 client、控制台/详情 WS 消息、手动新建与 URL 导航。依赖 T017–T020。
- [ ] T022 [US2] 在 `../goworker-vscode-extension/src/{extension.ts,views/taskPanel.ts}` 接 profile 配对/SecretStorage、capability、消息和打开/聚焦真实 task panel。依赖 T017–T019，不等 Web UI 整体联调。
- [ ] T023 [US2] 在 `../goworker-vscode-extension/apps/web-host/src/hub.test.ts`、`../goworker-vscode-extension/test/unit/` 验收 web host、extension host 各自错误/mismatch/只读/新建结果和 profile 切换，不用 mock 结果替代最终真实验收。依赖 T021/T022。

## Phase 5 — US3: Full trace, paging & resume (D)

**独立验收**：现有 task 打开、插入 live、向前分页、两次断线 reconnect，能对拍 durable event 序号和终止语义。

- [ ] T024 [P] [US3] 在 `ai-dispatch/task/event_log_test.go` 先测 legacy/损坏日志、绝对序号、十万级边界快照 clone 不无界、snapshot→subscribe 窗口、页大小/分段、慢订阅、Close。
- [ ] T025 [P] [US3] 在 `../goworker-vscode-extension/packages/core/test/unit/`、`../goworker-vscode-extension/apps/web-host/src/taskChannel.test.ts` 先测历史/实时对拍、tool update 跨页、WS dispose race、建观察 handle 立即发完成的回归及重复重连。
- [ ] T026 [US3] 在 `ai-dispatch/task/event_log.go`、`daemon/internal/plugins/dispatcher/observer.go` 实现 seq/epoch、完整度、补页、受权 payload 分段、typed ACP attach/detach、status signal，兼容映射由同一 event read 用例生成。依赖 T010/T024。
- [ ] T027 [US3] 在 `../goworker-vscode-extension/packages/core/src/views/taskTrace.ts`、`../goworker-vscode-extension/packages/core/src/acp/dispatcherClient.ts` 共享 replay/live mapper、cursor/epoch、回退分页、去重和消费 checkpoint。依赖 T017/T025，先对 T001 fixture 开发，T026 后联真。
- [ ] T028 [US3] 在 `../goworker-vscode-extension/apps/web-host/src/taskChannel.ts`、`../goworker-vscode-extension/src/views/taskPanel.ts`、`../goworker-vscode-extension/packages/acp-ui/src/` 落完整 trace + load earlier/scroll anchor、断线恢复、未知类型和 integrity 提示；关闭只退订，执行结束信号不是审批结束。依赖 T021/T022/T026/T027。

## Phase 6 — US4: Worker permissions & artifact review (E)

**独立验收**：两个同任务观察者同时确认，只有一个决策；审核动作与真实 Git/任务状态一致，失败可恢复。

- [ ] T029 [P] [US4] 在 `daemon/internal/plugins/dispatcher/{permission,review_service,admission}_test.go` 先测 expiry、晚到/重连、并发相反答复、二次合入、工作树脏/清理报错、manual merge 验证、重启遇到未确认 Git 效果、P1 终态一致性。
- [ ] T030 [P] [US4] 在 `../goworker-vscode-extension/packages/core/test/unit/`、`../goworker-vscode-extension/packages/acp-ui/webview/control-panel/test/` 先测 actions visibility、permission 裁决、操作超时与陈旧 revision、只读、general/code 文案、终态但清理待处理。
- [ ] T031 [US4] 在 `daemon/internal/plugins/dispatcher/{permissions,observer}.go` 接 worker request broker 到 ACP 观察者，记录一次性决定、截止、脱敏事件；多视图仲裁及离开回收，MCP 来源不继承无人值守自动允许。依赖 T009/T026/T029。
- [ ] T032 [US4] 在 `daemon/internal/plugins/dispatcher/{service,review,mcp}.go`、`ai-dispatch/workspace.go` 完成 T029 状态守卫、revision、幂等 receipt、可验证 Git 结果、清理恢复和审计；同一 service 被 operator MCP、授权旧命令调用。依赖 T007/T010/T029。
- [ ] T033 [US4] 在 `../goworker-vscode-extension/packages/core/src/acp/{dispatcherClient,taskPermissionMessage}.ts` 和 `../goworker-vscode-extension/packages/acp-ui/src/` 加审批投影、产物栏、允许一次/拒绝、取消/批准/拒绝/人工合入后收尾确认、错误刷新和待清理重试。依赖 T027/T030/T032，IPC fixture 可提前做。
- [ ] T034 [US4] 在 `../goworker-vscode-extension/apps/web-host/src/{gateway,taskChannel}.ts` 和 `../goworker-vscode-extension/src/views/taskPanel.ts` 将 worker 权限回复及 operator actions 接通，核对 task/view、操作者与 scope，更新列表/详情。依赖 T028/T031–T033。不接受只接 VS Code 既有权限弹窗、Web 无应答的形态。

## Phase 7 — US5: Compatibility & rollout

**独立验收**：现有 tasks/trace 与无 dispatcher 形态保持，旧客户端写操作不会绕过新权限，回退不丢新数据。

- [ ] T035 [P] [US5] 在 `daemon/internal/plugins/dispatcher/ingress_test.go`、`../goworker-vscode-extension/packages/core/test/unit/` 先铺旧/新 client × 旧/新 mode × viewer/operator/无授权矩阵与 legacy 可见性 fixture。
- [ ] T036 [US5] 在 `daemon/internal/plugins/dispatcher/plugin.go`、`daemon/internal/builtin/`、`ai-runtime/config/spec.go` 接 legacy prompt/CLI 共用服务、mode 启停、缺授权升级信息和外部 ACP 对接说明；原 worker 链路测试必须通过。依赖 T007/T026/T031/T032/T035。
- [ ] T037 [US5] 在 `../goworker-vscode-extension/packages/core/src/acp/dispatcherClient.ts`、`../goworker-vscode-extension/apps/web-host/src/dispatcherConfig.ts`、`../goworker-vscode-extension/src/extension.ts` 执行兼容矩阵：能力关闭隐藏入口、旧模式保留旧行为、新模式授权失败不回退写、socket/profile 变更断开清理。依赖 T023/T034–T036。
- [ ] T038 [US5] 在 `docs/dispatcher.md`、`README.md`、`../goworker-vscode-extension/README.md` 更新配置、安全配对、启动、任务管理、失败、自助升级/回退；按 `specs/011-dispatcher-mcp/quickstart.md` 演练临时 profile 恢复，保存测试证据。依赖 T036/T037。

## Phase 8 — Release gates (F)

- [ ] T039 [P] 跑 `ai-dispatch/`、`ai-runtime/`、`daemon/` 受影响 tests、race、四种 build tags、Android 裁剪构建和 ≥80% 受影响非展示逻辑覆盖率，记录到 `specs/011-dispatcher-mcp/quickstart.md` 验收附录。依赖 T036。
- [ ] T040 [P] 跑 `../goworker-vscode-extension/` typecheck/test/build、Web smoke、协议 fixture 漂移检查，检验真实浏览器与 VS Code 的深浅色、窄宽和键盘操作，记录差异。依赖 T037。
- [ ] T041 按 `specs/011-dispatcher-mcp/quickstart.md` 做同一版真 daemon + 浏览器 + VS Code 宿主 E2E，核对 Agent→frontend、frontend 创建、10k 回放与重连、权限竞态、approve/reject/complete/cancel、升级和回退，记录双方构建版本与验证证据。依赖 T038–T040。
- [ ] T042 在 `docs/dispatcher.md` 和 `../goworker-vscode-extension/README.md` 标注支持矩阵、默认关闭与启用要求；只在 T041 通过后对用户开放完整功能。没有「先发 Agent 或只发空壳 UI」版本。

## Dependencies and parallel work

- `T001–T003 → Foundation → {US1, US2}`；UI/Node fixture（T014–T016、T025、T030）可在后端未完成时独立启动。最早的可联调切片是受控 Agent 提交 + 双端可见，但不是发布版。
- `US2 shared client → US3`；T024 与 T025 分两仓并行。T029、T030 可与 US3 夹具并行；US4 正式联调依赖 US3 observer。T035 能提前锁历史兼容输入；US5 完成后才进入最终发布门。
- 宿主适配可在 T017 的接口边界后分 Web 和 VS Code；共享组件/API 只做一次。跨 phase 同文件（特别是 `dispatcherClient.ts`、`gateway.ts`、`taskPanel.ts`）不并行改，等上一阶段的变更收口。

| Traceability | Implementation phases | Acceptance |
| --- | --- | --- |
| FR-001–004 | A/B/C, T004–T023 | SC-001/002, gates A/B/C |
| FR-005–006 | C/D/E, T015–T034 | SC-001/003, gates C/D |
| FR-007–009 | A/B/E/US5, T005/T009/T011/T029–T038 | SC-002/004, gates D/E/F |
| FR-010 | US5 + F, T035–T042 | SC-005, gate F |
