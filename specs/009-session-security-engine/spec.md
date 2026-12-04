# Feature Specification: Session 安全决策引擎

**Feature Branch**: `009-session-security-engine`<br>
**Created**: 2026-11-30<br>
**Status**: Draft<br>
**Input**: 已批准方案 [`ai-sandbox-structured-finch.md`](/Users/tinguo/.claude/plans/ai-sandbox-structured-finch.md) 与 `specs/009-session-security-engine/tasks.md`。

## 概述

为每个 session 提供独立的审批偏好和授权状态，并让同一套安全决策适用于命令、文件、网络、设备转发及其他受控工具。审批模式只有 `manual`、`accept_edits`、`auto` 三种；它表达的是“遇到待审批操作时如何处理”，不是沙箱隔离级别。

现有 `sandbox.mode`（`normal`、`auto`、`strict`、`readonly`、`off`）是旧的全局命令策略入口，继续保留兼容行为。它不会替代 session 审批模式，也不会自动设置 session 的偏好。具体交叉优先级见 [决策契约](contracts/decision.md)。特别是，旧 API 中的 `off` 仅表示该旧入口绕过其旧策略检查；新引擎仍执行硬拒绝、宿主约束和审批决策，不能把 `off` 描述为隔离或安全保证。

本功能不实现 OS 级进程隔离。风险规则和自动审查都不能证明任意命令、工具、网络访问或模型判断绝对安全；实际文件路径、工作区和网络限制仍须由工具执行方落实。

## 用户故事与验收场景

### US1 — 选择当前 session 的审批模式（P1）

作为用户，我希望为当前 session 选择 Manual、Accept edits 或 Auto，而不改变其他 session 或旧的全局 sandbox 配置，这样控制范围清晰且可预测。

**独立验收**：建立两个 session，分别切换模式；查询后每个 session 只返回自己的状态，未配置的 session 默认为 Manual。

**验收场景**：

1. **Given** 新建 session 且无安全状态记录，**When** 查询审批模式，**Then** 返回 `manual`。
2. **Given** session A 为 `manual`、session B 为 `auto`，**When** 任一 session 更新模式，**Then** 另一 session 的模式与授权不变。
3. **Given** 当前 run 已获得策略快照，**When** 用户切换模式，**Then** 当前 run 继续使用旧快照，后续 run 使用新模式。
4. **Given** 输入未知或非法模式，**When** 更新状态，**Then** 请求失败且原模式不变。
5. **Given** session 已归档或调用方不持有该 session 的控制权，**When** 请求修改，**Then** 操作被拒绝且状态不变。

### US2 — 对命令、文件和网络操作作一致决策（P1）

作为用户，我希望常规低风险操作不被无谓打断、无法确定的操作仍受控，并能理解决策依据。

**独立验收**：不用启动 agent 或真实模型，针对可信/不可信能力、风险和副作用构造请求，验证模式矩阵和优先级。

**验收场景**：

1. **Given** Manual 且为已知低风险只读操作，**When** 评估，**Then** 可确定性放行。
2. **Given** Manual 且请求无法由规则安全判定，**When** 评估，**Then** 请求人工确认，不静默放行。
3. **Given** Accept edits 且请求是宿主可信声明的工作区内文件创建或修改，**When** 路径和副作用符合限制，**Then** 可自动放行。
4. **Given** Accept edits 且请求删除文件、越出工作区、访问敏感路径，或能力/目标不确定，**When** 评估，**Then** 按明确规则拒绝或要求人工确认；不得仅凭工具名称或客户端自报声明放行。
5. **Given** Accept edits 且 shell 是已知常规低风险操作或网络请求是已知公开目标的 GET/HEAD，**When** 参数、目标和副作用均在确定性规则范围内，**Then** 可自动放行；组合 shell、未知重定向、未知目标等不确定请求不得因此放行。
6. **Given** 任一模式且命中显式 hard deny 或宿主执行边界，**When** 决策，**Then** 直接拒绝，session 授权和 reviewer 均不能覆盖。

### US3 — Auto 无人值守且失败关闭（P1）

作为选择无人值守运行的用户，我希望 Auto 在确定性规则不足时使用独立审查，而不是弹出人工确认；任何审查失败都必须拒绝本次调用。

**独立验收**：使用 fake reviewer 验证 allow、deny、uncertain、非法响应、缺配置、错误、超时和取消；每种情况下都断言 Auto 不产生人工审批请求。

**验收场景**：

1. **Given** Auto 且确定性策略已允许请求，**When** 评估，**Then** 直接放行，不调用 reviewer。
2. **Given** Auto 且允许进入自动审查的请求没有确定性结论，**When** 独立 reviewer 返回严格有效的 `allow`，**Then** 请求可执行，前提是再次满足 hard deny、宿主约束及旧 strict/readonly 限制。
3. **Given** reviewer 返回 `deny`、`uncertain`、超出格式/长度限制的响应，或调用缺配置、失败、超时、取消，**When** Auto 完成决策，**Then** 拒绝本次工具调用并把有界理由作为工具结果返回 agent，不请求人工审批。
4. **Given** 请求声明必须人工确认，**When** 审批模式为 Auto，**Then** 直接拒绝；不调用 reviewer，也不发送 HITL。
5. **Given** hard deny 或宿主边界已拒绝请求，**When** 审批模式为 Auto，**Then** 直接拒绝且不调用 reviewer。
6. **Given** reviewer 对请求返回 allow，**When** 请求后续再次执行，**Then** reviewer 不创建或扩大持久授权；后续请求重新按当时策略评估。

### US4 — 管理当前 session 的授权（P1）

作为 session 控制者，我希望人工批准可以按清晰范围记在当前 session，并可查看、撤销，避免授权泄漏到其他 session 或全局配置。

**独立验收**：对 A、B 两个 session 创建、复用和撤销授权，重启后检查隔离；模拟存储失败，确认没有声称持久化或执行需持久授权的操作。

**验收场景**：

1. **Given** 支持持久化且 scope 可精确表达的请求，**When** 用户选择持久允许，**Then** 先将规则写入当前 session 并确认成功，再执行当前调用。
2. **Given** 持久化失败、宿主不提供持久化，或请求无法安全表达授权范围，**When** 用户选择持久允许，**Then** 不执行当前调用，且不得显示或接受“永久允许”选项。
3. **Given** session A 存在授权，**When** session B 发起相同工具调用，**Then** B 不继承 A 的授权。
4. **Given** 强制人工（force-human）工具，**When** 人工模式显示审批选项，**Then** 不提供 Allow always；在 Auto 中直接拒绝，不允许 reviewer 代替人工。
5. **Given** 授权规则的风险、副作用或范围超出已批准约束，**When** 再次匹配，**Then** 规则不命中并按当前模式重新决策。
6. **Given** 对授权执行撤销，**When** 请求成功，**Then** 当前 session 后续 run 不再使用该规则；其他 session 不变。

### US5 — 逐条导入旧全局授权（P1）

作为用户，我希望先查看旧全局 allow rules，再逐条选择需要迁移到指定 session 的规则，以便显式决定新 session 获得哪些历史授权。

**独立验收**：预览旧 `sandbox.allow_rules` 与 `sandbox.tool_allow_rules`，只导入选择项至 A，验证 B 和旧配置不变；对复杂、不安全或过宽规则验证拒绝并返回原因。

**验收场景**：

1. **Given** 存在旧全局 allow rule，**When** 查询可导入项，**Then** 以只读方式列出规则、来源、命令/工具、风险上限、副作用和可解释的有效范围。
2. **Given** 用户在有权控制的 session A 显式选择一条兼容规则，**When** 导入通过安全和范围校验，**Then** 仅将其写为 A 的 session-scoped 授权，且原始全局配置不变。
3. **Given** 用户未选择的规则，**When** 创建或使用 session，**Then** 该规则不会自动生效；其他 session 也不会继承已导入规则。
4. **Given** 规则重复导入，**When** 请求再次提交，**Then** 结果幂等，不产生重复授权。
5. **Given** 规则作用域过宽、包含不安全复杂命令、非法字段或不能忠实表达，**When** 请求导入，**Then** 拒绝导入并解释原因，不产生部分授权。
6. **Given** 规则成功导入后被撤销，**When** 后续评估，**Then** 导入的 session 规则不再生效，旧全局配置仍保留。

### US6 — 多客户端一致地控制 session（P2）

作为用户，我希望 CLI、ACP 和 mobile 都围绕同一 session 控制面查看和更新安全状态，不出现各客户端各存一份权限的情况。

**独立验收**：对不支持能力的旧客户端验证安全降级；在多客户端与控制权接管场景中验证状态一致和过期控制者写入失败。

**验收场景**：

1. **Given** 客户端声明支持 session security capability，**When** 请求状态或修改，**Then** 服务端按 session 身份、当前控制租约和请求能力执行授权校验。
2. **Given** 客户端不支持该 capability，**When** 连接旧后端，**Then** 保留旧协议行为且不假称模式切换、session 授权或规则导入已生效。
3. **Given** 控制权已接管，**When** 旧控制者提交修改，**Then** fencing 校验拒绝陈旧写入。
4. **Given** client 请求现有 `x-goworker/session/modes`，**When** 使用旧 provider/model 语义，**Then** 本功能不改变其含义，也不将其用作审批模式接口。

## 功能需求

- **FR-001**：系统 MUST 将审批模式建模为 session-scoped 的 `manual | accept_edits | auto`，与 `sandbox.mode` 独立；未设置、无效或缺失的历史状态必须安全回退到 Manual。
- **FR-002**：系统 MUST 在决策时验证请求、风险信息、工具身份及授权作用域；缺失或无效的外部工具声明、未知工具和无法判定的能力不得静默放行。
- **FR-003**：系统 MUST 按统一优先级决策：输入/可信能力校验 → 显式 hard deny 与宿主约束 → legacy strict/readonly 限制 → effects 风险下限 → force-human → 当前 session 的有效授权及模式基线 → Auto reviewer 分流。后置许可不得覆盖前置拒绝。
- **FR-004**：Manual MUST 只对确定性规则允许的请求直接放行；有效的当前 session scoped 授权可在其范围内放行；其余请求走人工审批。
- **FR-005**：Accept edits MUST 仅对宿主可信且范围明确的工作区文件创建/修改和确定性允许的低风险操作自动放行；删除、越界/敏感路径、不确定 shell、未知工具或未知网络目标按 policy 拒绝或要求人工审批。
- **FR-006**：Auto MUST 对确定性策略不能决定、且未被硬拒或 force-human 限制的请求调用独立 reviewer；只接受严格有效的 `allow` 作为本次调用许可。
- **FR-007**：Auto 的 `deny`、`uncertain`、无效输出、缺少 reviewer 配置、provider 错误、超时和取消 MUST fail closed：拒绝本次调用、返回有界工具结果，且不得发起人工审批或静默放行。
- **FR-008**：force-human MUST 在 Manual/Accept edits 中进入人工审批，在 Auto 中直接拒绝；force-human 请求不得由 reviewer 替代人工，且不得提供 Allow always。
- **FR-009**：reviewer MUST 独立于执行 agent 且无工具调用权限；其判断仅能影响本次请求，不能修改策略、创建授权或覆盖 hard deny、宿主约束、strict/readonly。
- **FR-010**：系统 MUST 将显式 hard deny、宿主执行边界和 `strict`/`readonly` 的既有限制置于审批模式、session allow rule 与 reviewer 之上。hard deny 不能由风险等级、批准规则或模型 verdict 降级。
- **FR-011**：旧 `sandbox.mode` 必须保持独立语义与兼容入口。旧 `normal`/`auto` 不选择 session 审批模式；旧 `off` 在 legacy `Check`/`Evaluate` 入口保持原绕过兼容，但不得令新引擎绕过自己的 hard deny、可信宿主边界或 session 决策。`strict` 与 `readonly` 继续执行各自现有约束，详细判定见契约。
- **FR-012**：session 安全状态 MUST 与 session metadata、对话 rewind/compact 分离，使用版本化、可恢复的持久化状态；加载失败时安全回退，不得伪报成功。
- **FR-013**：每轮 run MUST 固定一个审批模式和策略状态快照；模式变更从下一轮生效；本轮人工决策只影响后续本 session 调用。
- **FR-014**：只有当前 session 的有效控制者可查询/更改安全状态、导入或撤销规则；归档 session 只读，接管后旧控制者写入必须被 fencing 拒绝。
- **FR-015**：新 Allow always MUST 限定在当前 session，且只对可准确表达并可持久化的授权范围显示。持久化失败时当前调用不得执行；无法持久化的宿主不能提供误导性的永久选项。
- **FR-016**：旧 `sandbox.allow_rules` 与 `sandbox.tool_allow_rules` MUST 保持只读兼容并且不得自动应用于新 session。用户必须逐条选择导入到指定 session；导入不得删除/修改旧配置，必须验证范围、风险和副作用，并支持幂等去重与撤销。
- **FR-017**：旧全局显式管理员级 deny 不是可导入的用户 allow；任何迁移操作都不得降低其拒绝强度。
- **FR-018**：Android legacy `never/mode/always` 必须经显式兼容适配；旧 `always` 按强制人工处理，不得悄悄变成自动编辑权限。无效/未知值 fail closed。新版可信文件能力必须由宿主绑定和验证，不能依赖客户端自报。
- **FR-019**：客户端只能通过独立、版本化且 capability-gated 的 session security 扩展查询/变更审批状态；不得复用或改变现有 provider/model 语义的 `x-goworker/session/modes`。
- **FR-020**：审计（若宿主已启用）必须区分 session/run/tool、审批模式、风险及副作用、策略来源、reason code、reviewer 结果和最终结果；默认不得记录原始敏感参数或 reviewer 上下文。审计失败不得伪报成功。
- **FR-021**：系统文案和协议 MUST 明确这是策略层而非 OS 隔离；工具执行方继续负责实际工作区、设备路径和网络约束。

## 边界情况

- 空请求、参数格式错误、未知风险级别、未知审批模式或无效授权范围：拒绝或进入安全审批路径，不得 panic 或按 benign 处理。
- 命令组合、命令替换、重定向或副作用无法完整证明时，不得仅凭首个 shell token 创建/命中持久授权。
- 宿主声明的能力与实际执行目标不一致时，以宿主约束拒绝；客户端元数据不能扩权。
- reviewer 输出缺字段、多字段、未知 verdict、超长理由、包含伪造控制字段或夹带不可信内容时，拒绝 Auto 调用。
- session 状态尾部记录损坏、并发更新、存储只读/失败、重启恢复和归档竞争都必须保持隔离；写入未确认不得执行需持久授权的调用。
- 用户在 run 中切换模式或控制权被接管，已开始的 run 仍绑定原策略快照，但陈旧控制者不能继续提交控制变更。
- 旧规则存在重复、非法、过宽或已不兼容的项时，只显示适当的只读诊断，不自动导入。

## 非目标与安全边界

- 不实现容器、gVisor、seccomp、OS 级进程隔离，也不声称规则或模型能替代操作系统权限边界。
- 不允许 reviewer 调用工具、修改 session 状态、写入用户授权或自行重新解释策略。
- 不把旧全局用户 allow 自动迁移到任何 session，也不删除旧配置。
- 不改变旧 `sandbox.mode` 和旧 `Check`/`Evaluate` API 的既有兼容含义；只为新 session engine 定义显式的安全边界。
- 不把 Android legacy `always` 重解释为自动放行；新文件自动编辑依赖显式版本化、宿主可信的能力声明。
- 不保证 reviewer 对危险操作的检出率；真实模型能力、误拒/漏放、延迟和成本需单独评测，不以 fake reviewer 测试代替。

## 成功标准

- **SC-001**：Manual、Accept edits、Auto 对 shell、工作区编辑/删除、网络、外部工具、未知能力、hard deny、force-human 的决策矩阵均有可自动验证的结果；没有未知项静默放行。
- **SC-002**：fake reviewer 的 allow/deny/uncertain/畸形响应/缺配置/错误/超时/取消用例中，只有有效 allow 可执行；Auto 的人工审批请求数为零。
- **SC-003**：任一 hard deny、宿主约束或既有 strict/readonly 拒绝，在所有审批模式、有无 Allow always、reviewer verdict allow 时均保持拒绝。
- **SC-004**：创建两个 session 后，模式和授权变更、重启恢复、导入及撤销均不跨 session；未配置与无效旧状态为 Manual。
- **SC-005**：持久化失败或不支持持久化时，需持久化授权的当前调用执行次数为零，且 UI/API 不宣称成功。
- **SC-006**：旧全局规则只有逐条显式导入后才在目标 session 生效；未选规则、其他 session 和原始全局配置的变更数为零。
- **SC-007**：旧 `sandbox.mode` 及 `Check`/`Evaluate` 兼容回归不因新 session 审批模式发生无意变化，legacy `off` 绕过仅作用于 legacy 入口。
- **SC-008**：新审批协议仅在协商到 capability 后可用；旧客户端连接时不假报支持，现有 provider/model modes 语义零变更。
- **SC-009**：审计开启时所有决策均有可关联的稳定 reason code；默认审计不含原始敏感参数或 reviewer 上下文。
- **SC-010**：所有产品文档、协议和用户提示均不将此策略引擎描述为 OS 沙箱或绝对安全保证。
