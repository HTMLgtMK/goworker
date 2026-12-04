# Tasks: 独立安全决策引擎与 Session 审批模式

**输入**：已批准方案 [`ai-sandbox-structured-finch.md`](/Users/tinguo/.claude/plans/ai-sandbox-structured-finch.md)；现有基线 `specs/001-command-decision-engine/plan.md`、`specs/005-unified-tool-risk-policy/plan.md`。

**状态**：此任务清单由已批准方案拆解；已完成的独立任务按已提交代码和测试核对勾选。实际测试文件可因实现拆分不同于最初规划路径。Session bash 和声明权限的外部工具已接入脱敏审计；legacy fallback 和未标记内部工具并非完整审计覆盖。仅部分完成的端到端能力保持未勾选。以下 US 编号是按交付切片整理，与规格的用户故事对应关系见下文。编号 009 仅为本清单目录名，不改变当前分支。

**范围**：Go 主仓库与独立 Android 仓库 `/Users/tinguo/AndroidStudioProjects/goworkerclient`；不包含 OS 级沙箱实现。任务默认在主仓库执行，Android 路径显式标识。`[P]` 仅表示前置条件完成后可与同一批不同文件的任务并行；涉及同一文件的任务须串行或先协调接口。所有有行为的任务先写测试并确认 RED，再实现 GREEN。

**核心语义**：审批模式为 session 级 `manual`、`accept_edits`、`auto`，与旧 `sandbox.mode` 独立。Manual 保守审批；Accept edits 依靠明确规则放行可信工作区编辑及低风险命令/网络，其余问人；Auto 对待审批操作调用独立 reviewer，deny、uncertain、错误及超时直接拒绝并返回 agent，绝不发人工审批。hard deny、严格/只读约束和强制人工优先；强制人工在 Auto 直接拒绝。新永久授权限于当前 session，旧全局授权只能由用户选择后导入当前 session。

**故事追踪**：本清单的 US 标签是按交付切片划分，与 `spec.md` 的用户故事编号不同。对应关系：任务 US1 → 规格 US2；任务 US2 → 规格 US3；任务 US3 → 规格 US1/US4；任务 US4 → 规格 US5/US6；任务 US5、US6 → 规格 US6 及相关验收场景。不要按相同编号误判为同一个故事。

## Phase 1 — 规格与治理门禁

- [x] T001 在 `specs/009-session-security-engine/spec.md` 将本清单 US1–US6 写成用户故事与可验证验收标准，明确不做 OS 隔离、Auto 永不问人和旧规则逐条导入当前 session。
- [x] T002 在 `specs/009-session-security-engine/research.md` 比较现有 `ai-sandbox` 风险评估、legacy sandbox mode、可信工具声明和独立 reviewer，记录无法由规则或模型保证进程隔离的限制。
- [x] T003 在 `specs/009-session-security-engine/contracts/decision.md` 和 `contracts/session-control.md` 固化决策优先级、模式矩阵、旧配置/工具兼容、session 状态/控制授权及 reviewer 失败契约。
- [x] T004 在 `specs/009-session-security-engine/data-model.md`、`plan.md` 和 `quickstart.md` 记录请求、决策、作用域、持久化格式、运行快照和端到端验收；将本任务清单与批准方案作为设计输入。
- [x] T005 在 `.specify/memory/constitution.md` 提出并取得修宪批准后，更新 Unknown/HITL 与模型授权条款，限定 Auto 只能由显式 Policy 接纳 reviewer verdict、硬拒绝不可覆盖、失败默认拒绝；记录版本、迁移与旧回归契约例外。**未经批准不得开始 T006 及之后的实现。**

## Phase 2 — 共享基础设施（所有故事的前置）

**验收**：独立 module 可表达统一请求与安全策略，不依赖 runtime/daemon；legacy API 行为和新硬拒绝优先级均可测试。

- [x] T006 [P] 在 `ai-sandbox/engine_contract_test.go` 先写统一请求校验、不可变策略快照、硬拒绝优先与无效审批模式失败的 RED 测试。
- [x] T007 [P] 在 `ai-sandbox/legacy_compat_test.go` 先写旧 `Evaluate`/`Check`、`normal/auto/strict/readonly/off` 与新审批模式交叉行为的 RED 契约测试，显式区分 legacy off bypass 与新路径安全边界。
- [x] T008 在 `ai-sandbox/engine_types.go` 定义强类型审批模式、工具请求、可信能力与作用域、快照、allow/deny/ask/review 决策和稳定 reason，不依赖 agent、ACP、provider 或宿主实现。
- [x] T009 在 `ai-sandbox/engine.go` 组装输入校验、`Assess`、effects floor、显式拒绝和 strict/readonly 约束，并保持 `ai-sandbox/policy.go` 的 legacy 入口有可验证兼容行为。
- [x] T010 在 `ai-sandbox/tool_policy.go` 和 `ai-sandbox/engine.go` 分离外部元数据解析与宿主可信授权，未知或伪造声明默认不直接放行；明确旧内部只读工具的显式能力适配方式。
- [x] T011 在 `ai-sandbox/audit.go`、`ai-sandbox/spec.go` 新增 session/run/tool ID、mode、来源、reason code、耗时和最终结果；保留旧审计可读性，限制文件权限、脱敏且显式报告写入失败。
- [x] T012 在 `ai-sandbox/audit_test.go` 验证旧记录兼容、新字段、权限、默认无原始参数与审计写入失败，运行 `ai-sandbox` 相关测试。

## Phase 3 — US1：Manual / Accept edits 规则决策（P1，决策核心 MVP）

**目标**：同一独立引擎以不同审批模式处理 shell、文件、网络和工具。**独立验收**：用构造的可信请求和策略快照，无 daemon/LLM 即可断言低风险允许、未知/复杂命令需审批、硬拒绝不可覆盖。

- [x] T013 [P] [US1] 在 `ai-sandbox/approval_modes_test.go` 先写 Manual/Accept edits × 文件创建修改删除、风险级别、effects、未知工具和 strict/readonly 的表格 RED 测试。
- [x] T014 [P] [US1] 在 `ai-sandbox/command_scope_test.go` 先写组合命令、重定向、命令替换、不同 effects 与前缀授权不可扩大范围的 RED 测试。
- [x] T015 [P] [US1] 在 `ai-sandbox/tool_capability_test.go` 先写工作区内外、敏感路径、不可信文件/网络能力声明、公开 GET/HEAD 与未知目标的 RED 测试。
- [x] T016 [US1] 在 `ai-sandbox/engine.go` 实现 Manual 与 Accept edits 决策矩阵，复用 `Assess`、`Policy.Decide` 风险和 effects；未知或不确定不得静默放行。
- [x] T017 [US1] 在 `ai-sandbox/normalize.go`、`ai-sandbox/policy.go` 加固命令授权匹配；只有可证明完整作用域的命令才允许生成或命中 Allow always，复杂 shell 保守回退 ask。
- [x] T018 [US1] 在 `ai-sandbox/tool_policy.go` 与 `ai-sandbox/engine.go` 接入宿主可信的文件/网络能力和作用域；不将客户端自报信息当作自动放行凭据。
- [x] T019 [US1] 在 `ai-sandbox/regression_test.go` 增加原重复审批场景及 hard deny、force-human、不提供永久授权的回归，运行 `go test -race ./...`（工作目录 `ai-sandbox`）。

## Phase 4 — US2：Auto 独立模型审查（P1）

**目标**：Auto 无人工中断，规则不确定时使用独立 reviewer。**独立验收**：fake reviewer 返回 allow/deny/uncertain、无效输出、超时和错误时，验证只有 allow 执行，其余变成 tool result 且人工审批次数为零。

- [x] T020 [P] [US2] 在 `ai-sandbox/review_decision_test.go` 先写 Auto review 路由、force-human 直接 deny、hard deny 不触发 reviewer 的 RED 测试。
- [x] T021 [P] [US2] 在 `ai-runtime/reviewer/reviewer_test.go` 先写严格 verdict 解析、输出长度、恶意内容、缺配置、超时、取消和并发限制的 RED 测试。
- [x] T022 [P] [US2] 在 `ai-runtime/middlewares/auto_approval_test.go` 先写 fake reviewer 审批矩阵、无 HITL、拒绝作为 tool result 和本轮策略快照的 RED 集成测试。
- [x] T023 [US2] 在 `ai-sandbox/engine.go` 和 `ai-sandbox/engine_types.go` 定义 Auto 复核决策与 reviewer 窄契约；确保允许由确定性 Policy 最终裁决而非覆写硬约束。
- [x] T024 [US2] 在 `ai-runtime/config/spec.go`、`ai-runtime/config/config.go` 和 `daemon/internal/app/config/config.go` 增加独立 reviewer provider/model、超时与长度/并发配置和验证；无凭证、无配置不回退主模型。
- [x] T025 [US2] 在 `ai-runtime/reviewer/` 使用现有 `core.Provider` 和 provider factory 实现无工具权限的独立模型调用、最小上下文封装、严格 `allow/deny/uncertain` 响应解析及 fail-closed。
- [x] T026 [US2] 在 `ai-runtime/middlewares/hitl.go` 将工具请求路由到统一引擎和 reviewer，Auto 拒绝作为 tool result 返回且不 emit HITL；Manual/Accept edits 保留原交互路径。
- [x] T027 [US2] 在 `ai-runtime/agent/session.go`、`ai-runtime/agent/spec.go` 注入 reviewer 并按 run 创建安全策略快照，明确人工授权仅更新本 session；测试模型不能修改规则或越过硬拒绝。
- [x] T028 [US2] 在 `ai-runtime/reviewer/testdata/` 与 `ai-runtime/reviewer/eval_test.go` 建立正常操作、破坏性命令、秘密外传、复杂 shell、提示注入的可版本化离线评测集；真实模型执行须显式 opt-in，报告漏放、误拒、延迟和费用。

## Phase 5 — US3：Session 模式和授权持久化（P1）

**目标**：每个 session 的模式及授权可独立设置、重启恢复，变更从下一轮生效。**独立验收**：创建 A/B，分别切模式并持久授权，重启加载后状态不串；只读归档、无持久化和写失败均不能假报成功。

- [x] T029 [P] [US3] 在 `ai-runtime/session/security_state_test.go` 先写 append-only 恢复、无效旧记录回退 Manual、归档只读、持久化失败、崩溃尾记录和 rewind/compact 不回退安全状态的 RED 测试。
- [x] T030 [P] [US3] 在 `ai-runtime/agent/security_session_test.go` 先写双 session 隔离、同时批准去重、本轮快照与下一轮模式切换、纯内存宿主不提供持久选项的 RED 测试。
- [x] T031 [US3] 在 `ai-runtime/session/record.go`、`ai-runtime/session/store.go` 增加版本化 append-only security state / scoped rule 记录，复用现有文件锁、同步与崩溃恢复，禁止修改不可变 metadata。
- [x] T032 [US3] 在 `ai-runtime/agent/session.go`、`ai-runtime/agent/spec.go` 装载和维护 session 模式/规则：默认 Manual；已有 session 恢复最新有效值；session store 缺失或写失败不得声称授权持久化成功。
- [x] T033 [US3] 在 `daemon/internal/plugins/agent/plugin.go`、`boundsession.go` 和 `ai-runtime/agent/session.go` 替换用户 Allow always 全局写入为当前 session 写入，成功后才执行当前工具；修正强制人工仍提供永久选项的问题。
- [x] T034 [US3] 在 `daemon/internal/core/acpworker/acp_worker.go` 注入 session 安全状态存储接口；没有持久存储的 worker 不提供永久授权，确保 dispatcher 路径不会把进程内配置误称为持久化。
- [x] T035 [US3] 在 `daemon/internal/core/model/permission.go` 与 `permission_test.go` 按实际规则生成能力和持久化可用性提供 Allow always，确保强制人工或无法表达作用域时仅允许 once/reject。

## Phase 6 — US4：会话控制与旧授权逐条导入（P1）

**目标**：控制者可查询/切换模式、列出/撤销 session 规则并手动导入旧规则。**独立验收**：只有 A 的持有者可导入选中规则到 A；B 无变化，原全局配置不变，重复请求去重，非法/过宽规则被拒绝。

- [x] T036 [P] [US4] 在 `daemon/internal/agentcontrol/security_test.go` 先写控制租约 fencing、并发接管、活跃 run 快照、归档只读、不同 session 隔离的 RED 测试。
- [x] T037 [P] [US4] 在 `daemon/internal/core/service/acp/security_integration_test.go` 先写旧规则只读预览、逐条导入、精确作用域展示、重复导入、撤销与非法/复杂规则拒绝的 RED 测试。
- [x] T038 [P] [US4] 在 `daemon/internal/core/service/acp/security_protocol_test.go` 先写 capability 协商、无权限拒绝、旧客户端兼容及多客户端状态通知的 RED 测试。
- [x] T039 [US4] 在 `daemon/internal/agentcontrol/` 添加 session security 控制接口，复用 `WithControl`、session 路由与运行准入机制，以持有者校验和提交为原子操作。
- [x] T040 [US4] 在 `daemon/internal/plugins/agent/` 添加 legacy `allow_rules` 和 `tool_allow_rules` 的只读预览、用户指定规则的 session 导入/去重/撤销；不删除或自动应用旧全局规则。
- [x] T041 [US4] 在 `daemon/xgoworker/protocol/` 定义版本化 session security 查询、模式设置、session 规则管理、旧规则选择导入及状态通知类型；不改变现有 provider 语义的 `x-goworker/session/modes`。
- [x] T042 [US4] 在 `daemon/internal/core/service/acp/` 注册 capability-gated security 扩展，将请求路由到共享 `agentcontrol`，确保校验 session 身份、租约、参数和归档状态。
- [x] T043 [US4] 在 `daemon/mobile/PROTOCOL.md` 与 `daemon/xgoworker/protocol/` 文档描述版本协商、示例、授权范围、旧客户端降级和切换下一轮生效。

## Phase 7 — US5：Mobile 可信能力与审批体验（P1）

**目标**：mobile 按当前 session 显示/切换模式，能手动导入旧规则。设备工具按用户确认直接声明并调用，不增加额外可信能力绑定，也不因此宣称已支持自动编辑。**独立验收**：fake ACP/Host 下切换 A 不改变 B，选中旧规则仅导入 A，旧后端不假报支持，强制人工不显示 Allow always。

- [ ] T044 [P] [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/client/src/test/java/com/gthncz/goworker/agent/acp/` 添加 capability、规则导入/撤销、不同 session 状态与旧后端降级的 RED 测试。
- [ ] T045 [P] [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/client/src/test/java/com/gthncz/goworker/` 添加工具能力版本兼容、路径/网络限制和 force-human 旧语义的 RED 测试。
- [X] T046 [P] [US5] 在 `daemon/internal/core/acpworker/sys_relay_test.go` 验证 Android legacy `never/mode/always` 映射、客户端自报策略不能提升权限以及 256 个工具的数量边界。
- [X] T047 [US5] 在 `daemon/internal/core/acpworker/sys_relay.go` 保持设备工具声明后注册并可调用，数量上限为 256；保留 session/run 身份校验和原有审批边界，旧 always 强制人工、Auto deny。按用户确认不增加额外的版本化可信能力绑定。
- [ ] T048 [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/client/src/main/java/com/gthncz/goworker/agent/GoworkerTools.kt` 与 `tools/WorkspaceNetworkTools.kt` 核对设备工具声明及现有 workspace、网络执行约束和旧后端兼容；按用户确认不增加额外可信能力绑定，不擅自改变旧工具审批语义。
- [ ] T049 [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/client/src/main/java/com/gthncz/goworker/agent/acp/` 添加 session security typed API、capability 探测、规则导入/撤销与状态订阅。
- [ ] T050 [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/app/src/main/java/com/gthncz/goworker/viewmodels/` 实现与当前 session 绑定的审批状态、模式切换和规则管理；拒绝时展示服务端错误。
- [ ] T051 [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/app/src/main/java/com/gthncz/goworker/ui/HomePage.kt`、`SessionDialogs.kt` 增加模式控件、Auto 风险/模型出站提示、旧规则逐条导入与作用域展示；纯展示变更按风险验证。
- [ ] T052 [US5] 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/app/src/test/` 和 `client/src/test/` 添加模式切换、旧规则导入及重复授权修复的 fake Host 交互回归。

## Phase 8 — US6：CLI 可操作性与全链路验证（P2）

**目标**：CLI 同样可查看和控制当前 session 的模式与授权。**独立验收**：CLI 能查询、切换模式、查看/撤销规则及选择导入旧规则，均通过共享控制面并受到 session 租约约束。

- [X] T053 [P] [US6] 在 `daemon/internal/cli/` 和 `daemon/internal/plugins/agent/` 的测试文件先写 CLI 模式查看/切换、规则查看/撤销、旧规则选择导入的 RED 测试。
- [X] T054 [US6] 在 `daemon/internal/plugins/agent/commands.go` 和相应 CLI 输出层实现 session security 命令，复用共享控制能力而不是另建全局状态。
- [ ] T055 [US6] 在 `daemon/internal/core/service/acp/` 端到端测试连接两 session：人工审批、Accept edits、Auto reviewer 拒绝直接反馈和断线恢复，不使用真实模型。
- [ ] T056 [US6] 在 `daemon/mobile/PROTOCOL.md` 与 `specs/009-session-security-engine/quickstart.md` 给出 CLI、ACP、mobile 的可复现手工验证步骤及不具备 OS 沙箱的警告。

## Phase 9 — 跨功能质量门禁

- [X] T057 [P] 在 `ai-sandbox/` 增加 shell 组合/规则范围和元数据的 fuzz 测试；在 `ai-runtime/reviewer/` 增加畸形输出/提示注入 fuzz 测试。
- [ ] T058 [P] 在 `daemon/config.yaml.example`、`README.md`、`docs/architecture.md` 写清 reviewer 配置、出站隐私、模式优先级、旧规则导入、legacy off 行为和实际安全边界。
- [ ] T059 在 `ai-sandbox/`、`ai-runtime/`、`ai-acp/`、`ai-session/`、`daemon/` 分别运行 `go test -race ./...`；在各受影响模块统计新增非 UI 逻辑覆盖率，目标 ≥80%，记录任何失败与例外。
- [ ] T060 在 `/Users/tinguo/AndroidStudioProjects/goworkerclient/` 运行相关 Gradle 单元测试与构建；未获授权不使用设备或模拟器，记录未运行的端到端检查。
- [ ] T061 在 `specs/009-session-security-engine/quickstart.md` 记录 fake reviewer 全链路验收、真实模型 opt-in 评测结果/未运行原因、旧规则迁移与跨客户端测试结果。

## 依赖与并行关系

```text
T001–T005（规格 + 修宪批准）
  └─ T006–T012（统一安全契约与基础设施）
       └─ US1 T013–T019（规则决策）
            ├─ US2 T020–T028（Auto reviewer）
            └─ US3 T029–T035（session 持久化）
                 └─ US4 T036–T043（控制协议与旧规则导入）
                      ├─ US5 T044–T052（mobile；设备工具使用现有声明机制）
                      └─ US6 T053–T056（CLI；全链路 T055 同时依赖 US2）
                           └─ T057–T061（跨功能验证）
```

- US2 与 US3 可在 US1 核心契约固定后分别实现；`session.go`、`hitl.go` 等共享文件的改动必须串行整合。
- US4 的协议测试（T038）可与存储端测试准备并行，但实现依赖 US3 的持久化接口。
- US5 的 Android 客户端测试（T044/T045）可与 Go relay 测试（T046）并行；协议实现依赖 US4。US6 的 CLI 测试可并行准备；涉及相同 daemon 控制文件时串行。
- T057/T058 可并行；T059–T061 必须基于已整合代码和测试结果执行。

## 交付切片

- **内核 MVP**：T001–T019。完成决策核心与 Manual/Accept edits 的独立测试；不宣称 mobile 端已接通，也不宣称 Auto 已完成。
- **自动审查可验收切片**：MVP + US2，fake reviewer 覆盖允许/拒绝/超时与零人工审批；真实模型评测另行 opt-in。
- **完整交付**：US1–US6 全部完成并通过 Phase 9；session 持久化、旧规则手动迁移、Android 与 CLI 同步可用，且限制与未运行项如实记录。
