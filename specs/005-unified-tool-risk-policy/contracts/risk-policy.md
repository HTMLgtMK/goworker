# Contract: Unified Risk Policy

**Date**: 2026-09-27

## Tool Metadata Contract

`core.Tool.Metadata` 是 runtime 内部策略声明，不进入 LLM provider 的工具 schema。

```text
risk_level: benign | low | medium | elevated | high | critical | unclassified | reserved
requires_permission: "true" | "false"
allow_always_key: stable non-sensitive string
permission_policy: "always_hitl"  # optional
```

规则：

- 缺失/非法 `risk_level` → unclassified。
- `requires_permission=true` 的工具进入统一策略；MCP/sys 桥接自动设置。
- `allow_always_key` 为空时不展示 allow_always。
- key 禁止包含调用参数、secret 或用户输入；注册方负责稳定性。
- `permission_policy=always_hitl` 只能加强策略，不能绕过 strict/readonly/hard deny。

## Risk Assessment Contract

```text
Assess(tool/command) -> RiskAssessment
RiskAssessment.Level    = benign..reserved
RiskAssessment.HardDeny = independent bool
```

- `HardDeny=true` 必须返回 deny。
- critical 但 `HardDeny=false` 在 normal 模式必须进入 HITL。
- denylist 命中必须产生 `HardDeny=true` 和稳定 reason code `deny_pattern`。
- risky pattern 命中只提供风险等级，不自动产生 hard deny。

## Policy Contract

```text
Decide(assessment, policyConfig, toolAllowRules) -> allow | hitl | deny
```

- legacy `sandbox.mode: auto`：benign/low allow；medium-reserved HITL；不配置阈值。
- session `accept_edits`：普通有界操作按 `reviewer_min_risk..reviewer_max_risk` 闭区间路由 reviewer，低于下限 allow，高于上限 HITL；缺省 medium..medium。复杂 shell 命令在风险不高于上限时仍进入 reviewer（包括低于下限），高于上限及 unclassified/reserved 进入 HITL。宿主可信的结构化文件请求中，敏感路径写操作始终 HITL，session grant 不能覆盖；未验证的文件操作为 unclassified。MCP/设备工具仍使用其声明的风险，不由此规则推断路径能力。
- session `auto`：待处理操作进入 reviewer；拒绝、uncertain、错误及超时均拒绝，不转人工。
- strict/readonly：保留既有拒绝边界；hard deny 优先。没有宿主可信能力和副作用证明的外部工具无论自报风险等级为何均拒绝。
- tool allow rule 仅在匹配 session grant 且身份、scope、risk、effects 均验证通过时放行。

`reviewer_min_risk` 与 `reviewer_max_risk` 只接受 benign..critical，按闭区间比较且 `min <= max`；字段省略时默认为 medium，显式空值、null 和非法类型必须报错。旧 `sandbox.auto_max_risk` 已移除，配置出现该字段必须报错。

## Configuration Contract

```yaml
sandbox:
  mode: auto # legacy auto 固定 benign/low 自动放行
  reviewer_min_risk: medium
  reviewer_max_risk: medium
  allow_rules:
    - match: "git push"
      max_risk: high
      effects: [network, file_write]
  tool_allow_rules:
    - key: "mcp_filesystem_write"
      max_risk: medium
      desc: "trusted filesystem writer"
```

`reviewer_min_risk` / `reviewer_max_risk` 控制 session `accept_edits` 的 reviewer 区间；旧 `auto_max_risk` 不再接受。`allow_rules` 继续只表示 bash 命令规则；`tool_allow_rules` 是旧工具授权配置。

Go SDK 调用 `NewPolicySnapshot` 时，`sandbox.Config.ReviewerRisk` 为 `nil` 使用默认区间；显式区间使用 `&sandbox.ReviewerRiskRange{Min: sandbox.RiskLow, Max: sandbox.RiskLow}`。快照独立复制并校验区间；原 `ReviewerMinRisk`、`ReviewerMaxRisk` 和 `ReviewerRiskConfigured` 字段已移除，直接构造 `Config` 的调用方需要迁移。

旧 command-only `allow_rules` 必须原样解析。旧 sys `risk_level` 值 `never/mode/always` 只能由兼容 adapter 处理，不得进入新的 canonical metadata。

## HITL/ACP Contract

`InterruptRequest` 增加 additive 字段：

```json
{
  "risk_level": "critical",
  "effects": ["network"],
  "allow_always": false,
  "allow_always_key": "mcp_filesystem_write"
}
```

- `allow_always_key` 非空 → `PermissionFromInterrupt` 添加 `allow_always`。
- 空值 → 只返回 `allow_once` / `reject_once`。
- `DecisionFromOption` 对 allow_always 返回 `DecisionApproveAlways`。
- 未知 option id、过期、连接断开、无 responder → reject。
- ACP 不检查 `ToolName == "bash"`。

## Persistence Contract

allow_always 的顺序必须是：

```text
derive key + max risk
  → persist and dedupe
  → update current runtime snapshot
  → execute current call
```

任一步持久化失败都不得执行当前工具调用。持久化 callback 必须保证并发审批不会丢更新；daemon plugin 还要写回 config 文件，ACP worker 至少更新进程内 runtime config。
