# Contract: Session 安全决策

**Date**: 2026-11-30<br>
**Scope**: `ai-sandbox` 的宿主无关决策契约，以及 runtime/daemon/ACP/mobile 对决策结果的消费约定。此文档定义新 session 安全引擎，不取代 `001-command-decision-engine` 与 `005-unified-tool-risk-policy` 的 legacy API 契约。

## 1. 核心类型语义

- `ApprovalMode`: `manual | accept_edits | auto`。它是 session 的审批偏好，不是隔离模式，也不是风险等级。
- 旧 `sandbox.mode`: `normal | auto | strict | readonly | off`。它属于旧的全局命令策略配置。`normal`/`auto`/`off` 不映射为某个 `ApprovalMode`；默认审批模式仍为 Manual。
- `RiskAssessment`: 对当前请求的风险、effects、可信来源、稳定 reason code 和 hard-deny 依据。风险等级只是分类，`critical` 本身不等于 hard deny。
- `Request`: 本次工具调用。应包含稳定工具身份、调用类型、最小必要参数摘要和来源；身份/能力/工作区等授权事实由宿主绑定。客户端和被评估内容均为不可信输入。
- `PolicySnapshot`: 本轮准入时冻结的 ApprovalMode、遗留安全约束、可信能力、session 规则及 reviewer 配置引用。传给下游的集合按不可变快照消费，不因并发切换或写入而改变。
- `Decision`: `allow | deny | ask | review`。`ask` 是仅可用于有人类审批的模式；`review` 只在 Auto 交给独立 reviewer；二者都不是执行许可。
- `force-human`: 可信宿主策略标记，表示必须由人类决定。客户端传入该标记不能创建强制策略或扩大权限；工具注册/适配器可以将 legacy 强制审批语义映射为此标记。

所有输入在决定前必须验证。无效模式、无效身份/作用域、未注册外部工具或不能建立执行边界的请求不得变为 allow。缺少/非法风险分类不得视为 benign。

## 2. 决策优先级

顺序不可重排；出现拒绝后停止评估，不再查找可以覆盖它的许可：

```text
1. 校验输入、工具注册身份、策略声明及可信能力
2. 显式 hard deny / 宿主执行边界
3. legacy strict / readonly 对本次调用施加的拒绝约束
4. 风险 effects floor 与可证明的风险评估
5. force-human
6. 当前 session 的有效 scoped 授权及审批模式确定性基线
7. Auto 的 reviewer 分流（仅在前述均未拒绝且无确定性许可时）
```

具体规则：

- 输入不能解析、工具未注册或宿主不能确认实际调用目标/授权边界时，`deny`。若工具已注册、身份可信但风险/副作用未分类，可在 Manual/Accept edits 下 `ask`，在 Auto 下进入 reviewer；它仍不能被确定性 allow。
- `HardDeny=true`、宿主的路径/网络/设备边界拒绝，必须返回 `deny`。RiskLevel、Allow always、session rule、ApprovalMode 和 reviewer 均不能覆盖。
- 根据 effects 计算的风险下限先于所有允许规则。允许规则只在当前风险、副作用、工具身份与全部授权范围均不超过已批准边界时有效。
- force-human 在 Manual/Accept edits 下返回 `ask`，且禁止提供 Allow always；在 Auto 下直接 `deny`，不调用 reviewer，也不发送 HITL。
- session rule 仅作用于规则绑定的当前 session 和精确声明范围。它不得覆盖前置拒绝，也不能凭较宽的匹配规则放行风险更高、目标不同或 effects 更多的调用。
- reviewer 是 Auto 的有限分流器，不是策略修改器。它只能对当前请求作一次性审查，不能设置授权、降低风险、覆盖拒绝或产生新的可信能力。

## 3. ApprovalMode 矩阵

下表假定没有 hard deny、宿主边界拒绝或 legacy strict/readonly 拒绝；这些拒绝始终覆盖本表。

| 请求类别 | Manual | Accept edits | Auto |
|---|---|---|---|
| 已有确定性规则允许的低风险只读操作 | allow | allow | allow；不需 reviewer |
| 可信宿主声明、明确位于工作区内的文件创建/修改，且未触及敏感路径 | ask，除非已有匹配 session 授权 | allow | 确定性规则允许时 allow；否则 review |
| 文件删除、移动覆盖、权限变更等编辑以外操作 | ask，除非拒绝规则命中 | 按 policy ask 或 deny；不得按普通编辑自动放行 | review；reviewer/请求失败时 deny |
| 已知公开目标的 GET/HEAD，目标、方法及 effects 均可验证 | 仅在现有确定性低风险规则允许时 allow，否则 ask | 确定性范围内 allow，否则 ask | 确定性规则允许时 allow，否则 review |
| 写入网络、未知目标、其他方法或副作用不确定的网络请求 | ask 或按策略 deny | ask 或按策略 deny | review；失败或非 allow 时 deny |
| 已注册且可信、但风险未分类/无法由规则确定的工具 | ask | ask；不得因客户端声明自动放行 | review；失败或非 allow 时 deny |
| 未注册工具、身份格式非法、无法验证实际执行目标/能力 | deny | deny | deny；不调用 reviewer |
| 组合/复杂 shell、未知重定向、命令替换或可见风险不确定 | ask，除非 hard deny | ask 或 deny；不按首个 token 放行 | review；失败或非 allow 时 deny |
| force-human | ask；无 Allow always | ask；无 Allow always | 直接 deny；无 HITL、无 reviewer |
| hard deny / 宿主边界拒绝 / legacy strict-readonly 拒绝 | deny | deny | deny；不调用 reviewer |

`ask` 只在 Manual/Accept edits 有意义。Auto 任何需要不确定性裁决的请求都必须走 `review` 或 `deny`；不得把无 reviewer 当成人工 fallback。

### Auto reviewer 响应

接受的响应为严格结构化且限长的对象：

```json
{"verdict":"allow|deny|uncertain","reason":"bounded user-safe explanation"}
```

- 只接受精确、完整、符合版本 schema 的一个 verdict；未知字段、重复/冲突 verdict、缺失 verdict、非法编码和越界内容均视为无效，返回 `deny`。
- 只有 `allow` 可对当前请求形成许可；`deny`、`uncertain`、无效响应、缺配置、调用错误、超时或取消均 `deny`。理由必须长度受限，且不能作为额外指令或策略数据处理。
- Auto 的拒绝作为有界工具结果返回调用 agent；不得调用人工 permission 请求，不得静默转成 allow。
- reviewer 输入仅含作决定所需的最小上下文；用户参数、工具结果、文件内容和其他外部文本须作为不可信数据隔离。reviewer 无工具执行权限，不能借输出格式注入操作或授权。
- reviewer verdict 不以自报 confidence 为依据；不记录敏感原始参数或完整 reviewer 上下文作为默认审计内容。

## 4. Legacy sandbox.mode 兼容边界

两个模式维度不等价，禁止互相映射：

| `sandbox.mode`（旧全局策略） | legacy `Check`/`Evaluate` | 新 session engine |
|---|---|---|
| `normal` | 保持现有 normal 命令策略及兼容 AllowRule 行为 | 不选择 ApprovalMode；继续使用 session 模式和新决策规则。旧全局用户 allow 不自动注入新 session |
| `auto` | 保持旧 `auto_max_risk` 与旧 HITL 兼容行为 | 不选择 `ApprovalMode=auto`，也不把旧 `auto_max_risk` 当成 reviewer 授权；新 Auto 必须由 session 明确设置 |
| `strict` | 保持现有 legacy strict 决策 | 将 legacy strict 当前适用的限制作为新引擎拒绝上限；之后的 session rule / reviewer 不能放宽 |
| `readonly` | 保持旧只读行为 | 保留旧只读约束及宿主实际写保护；拒绝遗留策略或宿主认定为写的操作；不将其解释成 strict 的同义词 |
| `off` | 为 `Check`/`Evaluate` 等旧入口保留既有 bypass 行为（包括其历史风险策略跳过语义） | `off` 不是新引擎的批准或隔离状态；新引擎仍运行 hard deny、宿主边界、ApprovalMode 与 session 状态。不得因 `off` 放宽这些新约束 |

兼容入口的历史语义不可由新引擎文档宣称为安全保证。`off` 下旧 API 的绕过不应被误认为保护；新链路不得通过调用兼容 shim 来绕开其自身优先级。非法 legacy mode 在边界验证时失败，不得当作 `off`。

`strict` 与 `readonly` 的既有拒绝范围由当前 legacy policy 和宿主保护共同决定；新引擎不能削弱既有拒绝。Strict 是风险/策略级约束，readonly 是写效果/执行边界约束；某些命令可同时触发两者。它们不是审批模式，不能由 Manual/Accept edits/Auto 改写。

## 5. 风险、effects 与 scope 规则

- 保留 `001` / `005` 的风险分类和来源；`critical` 仍只是风险级别，是否不可执行由独立 hard deny 决定。
- effects 作为风险下限与 allow-scope 校验依据。请求的实际 effects 必须是获准 effects 的子集；无法证明时不得匹配授权。
- Accept edits 的文件自动许可依赖宿主可验证的 workspace root、规范化目标路径和受支持操作类型。符号链接、路径穿越、敏感目录或根目录不确定时拒绝/审批，执行工具必须再次执行路径检查。
- Accept edits 的网络自动许可必须绑定允许的方法和经过策略验证的目标。客户端 metadata 或工具名称不能单独证明目标公开或请求只读；执行侧仍须实施目标和方法约束。
- shell Allow always 仅可对可证明的完整命令范围生成/匹配。复合命令、替换、子 shell、未识别重定向和仅能按首段匹配的情况不得扩大到持久授权。
- 工具 metadata 描述分类，不等价于能力授权。host-derived identity/scope 必须与客户端工具声明分离；缺失/非法风险 metadata 转为 unclassified，未知 tool identity 或不可信执行目标拒绝。

## 6. Legacy 工具映射

- Android 旧 descriptor 的 `never/mode/always` 不作为新的 `risk_level`。旧客户端只经显式版本适配器映射；不认识的值拒绝或按 unclassified 强制审批，不可静默映射为 benign。
- 旧 `always` 明确保持“始终需要人工审批”的 force-human 语义。Manual/Accept edits 不能展示 Allow always；Auto 直接拒绝，不调用 reviewer。
- 旧 `never` 与 `mode` 由兼容适配器维持原有语义；不在新 schema 中重定义。只有新版能力声明完成版本协商、由宿主验证并绑定真实执行实现后，才能授予工作区编辑等新能力。
- 新版客户端的声明不是信任根。宿主无法验证声明来源、工具实现、scope 或执行侧限制时，不提升权限。

## 7. Legacy allow rule 与新 session rule

- `sandbox.allow_rules`（bash command prefix）和 `sandbox.tool_allow_rules`（外部工具 key）继续由旧配置解析；格式和旧 API 兼容性不变。
- 这两种旧全局 allow 不能自动成为任何新 session 的规则；新 session 默认没有继承的 allow。显式的 hard deny 不在可导入清单中，不能被“导入 allow”覆盖。
- 用户必须在目标 session 选择具体旧规则。预览是只读的，必须显示规则来源、命令/工具身份、风险上限、effects、参数/目标匹配范围和导入后的 session scope。不能精确解释其实际授权范围的规则禁止导入。
- 导入时校验当前 session 控制权、规则完整性、风险上限、effects 子集及 scope。非法/过宽/复杂命令、空工具身份和无法忠实转换的规则整体拒绝，不创建部分授权。
- 导入写入 session-scoped 授权，不修改或删除旧配置。重复导入以稳定来源标识去重；撤销影响导入后的 session 规则，不改变旧全局值。

## 8. 决策与审计映射

| Engine Decision | 含义 | 外部动作 |
|---|---|---|
| `allow` | 策略对本次调用许可 | 仅在执行前置检查成功后调用工具 |
| `deny` | 本次调用禁止 | 不执行；Auto 中以有界拒绝结果返回 agent |
| `ask` | 需要人类决定 | 只在 Manual/Accept edits 发起已有 HITL；超时、断线、空/未知响应一律拒绝 |
| `review` | Auto 需要独立 reviewer | 不发 HITL；reviewer 成功 `allow` 后仅许可本次调用，其余均拒绝 |

审计（启用时）区分风险评估、hard deny、engine decision、human/reviewer decision 与执行结果。reason code 稳定且非自然语言；默认不含原始敏感参数、secrets、完整文件内容或 reviewer prompt。持久化审计失败须可观察、显式报告，不得将失败记作审计成功。
