# Contract: Session 安全状态与控制

**Date**: 2026-11-30<br>
**Scope**: session 审批模式、scoped 授权的持久化、控制权校验、旧授权逐条导入及 ACP/CLI/mobile 对外控制语义。具体传输对象可以按宿主协议版本化，但必须满足以下行为契约。

## 1. 状态边界

审批模式和授权属于 session 安全状态，不能写入或修改 session 首次创建后不可变的普通 metadata，也不能随对话 rewind、compact、fork 或消息删除回退。

```text
SessionSecurityState
  session_id       opaque session identity
  approval_mode    manual | accept_edits | auto
  rules[]          session-scoped authorization records
  state_version    persisted schema version
  revision         monotonically increasing state revision
```

每条授权规则至少表达稳定规则 ID、来源（人工创建或旧规则导入）、目标工具/命令身份、风险上限、effects 上限、可验证 scope、创建时间和撤销状态。不得保存工具调用的原始敏感参数、secret、完整文件内容或 reviewer 上下文来“记住”一次调用。

- 状态只属于一个明确 session ID；session A 的 mode、rule、导入记录和撤销都不影响 session B。
- 新 session 和没有有效安全状态的旧 session 默认 `manual` 且没有新 session allow rule。
- 状态格式必须版本化并支持 append-only 恢复；写入使用 session store 的权限、锁和持久化保证。若宿主已有原子追加/同步惯例，必须遵循其等价保证。
- 每次成功变更产生新的 revision/记录，不覆盖或回写不可变 session metadata。只读归档状态不能变更。
- 最新有效记录决定当前状态；截断或无效的尾部记录不能作为成功状态应用。恢复过程中不得从损坏记录中部分恢复授权字段。无法安全恢复的 mode 回退 Manual；无法验证的授权不生效。合法的较早完整记录是否可恢复，遵循 store 对完整记录的崩溃恢复规则。
- 进程内临时 session 或无安全状态持久化能力的宿主可以提供 Manual/Accept edits/Auto 的本次运行策略（如其运行入口支持），但不得声称模式变更已持久化；不得提供持久 Allow always/导入选项或声称跨重启有效。

## 2. 查询与变更操作

下列为逻辑能力。实际协议名称和序列化格式必须带版本且 capability-gated；同一状态源同时服务 CLI、ACP 和 mobile。

| 操作 | 输入 | 成功结果 | 拒绝/失败语义 |
|---|---|---|---|
| `get_security_state` | session ID | mode、revision、持久化可用性、可见规则及精确 scope | 无权访问或未知 session 返回明确错误；不得泄露其他 session 状态 |
| `set_approval_mode` | session ID、允许的三种 mode、预期 revision（若支持 CAS） | 追加状态记录并返回新的 mode/revision | 非法 mode、归档、权限/租约失效、revision 冲突或存储失败时不改变内存/持久状态，不报告成功 |
| `list_session_rules` | session ID | 当前有效 session-scoped 规则，包含来源、scope、风险/effects 上限 | 不返回其他 session 或已经撤销规则为有效规则；无权时拒绝 |
| `revoke_session_rule` | session ID、rule ID | 追加撤销记录，返回新的 revision | 未知规则、归档、权限/租约失效、冲突、存储失败时不产生部分变更 |
| `preview_legacy_rules` | session ID（仅用于校验访问/目标，不写入） | 只读旧 allow 规则列表及导入可行性/拒绝原因 | 不修改配置或 session；拒绝访问时不泄露全局配置 |
| `import_legacy_rules` | session ID、用户选择的旧 rule ID 集合、当前 revision | 原子校验并将选中规则写为 session-scoped 规则，返回导入结果与新 revision | 不允许空范围/未选择项被隐式导入；校验或持久化失败不产生部分导入 |

变更成功响应只在状态已持久化之后返回。需要持久授权的当前工具调用必须遵循：

```text
验证调用者控制权、session 状态、rule scope 与决策快照
  → 持久化并完成去重
  → 确认写入成功
  → 更新该 session 后续决策快照
  → 执行当前调用
```

任何持久化失败、超时或取消都不得执行依赖该持久授权的调用。并发重复写入必须去重；并发不相关规则不能互相覆盖或丢失。一次性 `allow_once` 只对其原始 request/run 有效，不写入 session rule。

## 3. Run admission 与快照

1. 新 run 准入时，宿主解析并验证 session security state 与 legacy guard，形成该 run 唯一的 `PolicySnapshot`。
2. snapshot 至少冻结审批模式、当前有效 scoped rules、strict/readonly 约束视图、可信工具能力版本及 reviewer 配置版本。不得将可变的规则 slice 或宿主 map 引用传入运行中决策。
3. run 内所有工具调用都使用同一快照。并发模式切换、rule 导入/撤销或配置变更不修改已准入 run 的策略；变更从下一 run 生效。
4. 用户在本轮对某请求作出的人工决定，可在当前 run 按原始请求继续执行；若同时产生一个合法的持久规则，它只影响该 session 后续调用/后续 run，仍须经过硬边界检查。
5. run 拒绝或因错误中止不能默默回滚或扩展已持久化的 session 状态。对同一 rule 的并发批准以持久化的唯一规则身份去重。
6. reviewer 不得改变快照、session mode、rules、审计策略或工具能力；reviewer allow 只是一项当前请求决策。

## 4. 控制权、fencing 与归档

所有写操作须由当前 session 控制者执行，并在校验控制权与提交安全状态时使用同一控制租约/fencing 机制。不能先通过一次旧控制者校验、待接管后再写入。

- 请求必须绑定 session identity、调用者 identity 和当前控制租约/代数；只知道 session ID 不等于有权变更。
- 接管控制权后，旧控制者的所有变更因 fencing token 过期而失败，即使旧连接仍存活。
- session routing、授权校验、归档检查、revision 检查和状态提交必须保持原子控制语义；若无法原子确认，失败且不提交。
- 已归档 session 可按现有读权限只读查询状态；不能切模式、添加/撤销规则或导入旧规则。加载、恢复、归档与接管竞态不能造成对已归档 session 的晚到写入。
- capability 请求缺少/不匹配 session identity、租约或版本时拒绝变更，并返回不泄露其他 session 数据的错误。
- 权限/租约错误不能由客户端重试绕过；合法的新控制者必须以新的 fencing 状态重新请求。

## 5. 旧全局规则预览与逐条导入

预览来源仅包括用户 allow：旧 `sandbox.allow_rules` 命令规则与 `sandbox.tool_allow_rules` 外部工具规则。显式管理员 deny、hard deny、宿主边界和非 allow 策略绝不可作为可导入许可。

每个预览项必须展示：

- 稳定的 preview/rule identity 和来源配置类型；
- 命令 token 前缀或工具身份，以及规则的真实匹配方式；
- `max_risk`、effects 上限、参数/目标 scope（若存在）；
- 迁入 session 后的精确权限范围；
- 是否可导入及对不可导入项的可读原因。

导入的强制行为：

- preview 为只读操作。不得在读取规则时自动迁移、修改配置或给 session 增加权限。
- 用户必须在指定 session 中逐条选择规则；只提交选择集，不将未选择项、整份文件或相似规则隐式导入。
- 每项独立验证其身份、risk/effects、scope 与当前目标 session。无法将旧规则忠实映射为安全、有限的 session rule 时拒绝该项。复合 shell、模糊 token 前缀、参数/目标未约束且可能扩大授权的规则默认不可导入。
- 导入在当前控制权下提交；规则产生新的 session rule identity，记录来源 preview identity 以便幂等去重。重复请求返回既有结果，不复制规则。
- 若用户选定的集合中有不可导入项，接口必须显式返回失败项；若 API 承诺原子批量操作，则整个批次失败且无规则被添加。任何部分成功必须在响应中明确标注并有独立 revision，不能伪称全批成功。
- 导入不删除、改写、压缩或重排旧配置；撤销新规则只作用于目标 session，旧规则仍留在配置供用户再次预览。
- 导入完成后照常应用 hard deny、strict/readonly、可信宿主边界和当前 ApprovalMode；导入不构成越权凭证。

## 6. ACP / CLI / mobile 协议兼容

- session security 作为独立、版本化 capability 协商；未协商到兼容版本时客户端不得调用或显示已生效的 session 审批控制能力。
- 此 capability 不修改既有 `x-goworker/session/modes`：该接口继续表示 provider/model 模式，其 payload、既有客户端语义与旧后端兼容性保持不变。
- 新 capability 的最小操作集合为：状态查询、审批模式查询/设置、规则列表/撤销、旧规则只读预览及用户选择导入。服务端必须逐个校验 session access、控制租约、revision、归档状态和输入范围。
- 新模式或规则变更通过统一状态源被其他已连接客户端查询/观察；通知只是状态更新提示，不能作为绕过服务端授权的写入凭证。
- 旧客户端仅可使用其已经支持的旧协议能力。后端不支持新 capability 时，UI 显示不支持/未生效，不提供假成功；不能把客户端本地选项当作服务端安全策略。
- CLI 与 mobile 操作同一 session 控制面；不能各自维护另一个权限真相源或对旧全局配置做隐式写入。

## 7. 持久化与错误响应

持久化错误、权限失败、冲突和输入错误均须明确区分，且不泄露 secrets。建议错误类别至少涵盖：`invalid_mode`、`invalid_scope`、`session_not_found`、`session_archived`、`not_controller`、`stale_fence`、`revision_conflict`、`persistence_unavailable`、`persistence_failed`、`legacy_rule_not_importable`、`unsupported_capability`。reason code 稳定，面向用户的 detail 可本地化。

- 缺状态记录或无效审批 mode：Manual、无新 allow rules。
- session state store 不可用：查询可如实报告不可持久化；需要更改持久状态的请求失败。不能把仅内存更新说成已保存。
- append/sync 失败：不更新已确认 runtime 状态，不执行依赖该新授权的当前调用，并返回失败。
- 崩溃恢复按完整、版本有效的记录边界进行；不应用残缺的规则内容。旧 schema 只有经过显式、无损且 fail-closed 的版本适配才可读取；未知未来 schema 不可静默按空 rules 但保留 permissive mode，应安全回退为 Manual 且不加载无法验证的授权。
- 状态与授权文件权限至少沿用 session store 当前安全权限，避免其他用户读取或修改；审计记录按决策契约脱敏。

## 8. 兼容性保证

- 旧 `sandbox.allow_rules` / `tool_allow_rules` 继续可解析且保持其 legacy 调用行为；新 session engine 只消费 session-scoped rules，除非用户针对某 session 显式导入。
- 旧 session 没有安全状态时默认 Manual；不推断旧全局 `sandbox.mode=auto` 或 Android `always` 为新的 Auto/自动编辑偏好。
- Android legacy `always` 仍是 force-human：Manual/Accept edits 可以请求一次性人工决定但不提供 Allow always；Auto 直接拒绝，不请求人工或 reviewer。其他 legacy descriptor 值只由版本化兼容适配器按既有语义解释。
- `sandbox.mode=off` 的旧 bypass 只留在旧 API；session security 新入口不能借 legacy bypass 跳过自己的校验、硬拒绝或 session mode。
- 无新 capability 的旧 ACP/mobile 客户端继续用旧协议；其缺少能力不能被当成用户同意、授权或自动放行。
