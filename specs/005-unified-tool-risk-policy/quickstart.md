# Quickstart: Unified Tool Risk Policy

**Date**: 2026-09-27

## Configuration

```yaml
sandbox:
  mode: auto # legacy auto 固定 benign/low
  reviewer_min_risk: medium
  reviewer_max_risk: medium
  tool_allow_rules: []
```

Legacy `sandbox.mode: auto` 固定只自动放行 benign/low；medium-reserved 及以上进入 HITL。Session `accept_edits` 使用 reviewer min/max 闭区间（默认 medium..medium）；普通有界命令低于下限确定性放行，区间内进入 reviewer，高于上限进入 HITL。复杂 shell 命令在风险不高于上限时仍进入 reviewer（包括低于下限），高于上限或 unknown/reserved 进入 HITL。`auto_max_risk` 已移除，旧配置会被拒绝。critical 不会仅因等级本身被硬拒。

## Tool Metadata

MCP/sys bridge 自动设置策略 metadata。显式注册工具需要声明：

```text
risk_level=medium
requires_permission=true
allow_always_key=my-stable-operation
```

缺失或非法 risk_level 按 unclassified 处理。

## Local Verification

```bash
go test ./ai-sandbox/... ./ai-runtime/middlewares/... ./ai-runtime/hitl/...

go test ./daemon/internal/core/model/... ./daemon/internal/core/service/... ./daemon/internal/app/config/...

go test -race ./ai-core/... ./ai-dispatch/... ./ai-memory/... ./ai-runtime/... ./ai-sandbox/... ./daemon/...

go vet ./ai-core/... ./ai-dispatch/... ./ai-memory/... ./ai-runtime/... ./ai-sandbox/... ./daemon/...
```

## Acceptance Checks

- normal + low → no interrupt
- normal + critical without hard deny → interrupt
- deny pattern + critical + HardDeny → deny without interrupt
- legacy auto + benign/low → allow; medium-reserved and above → HITL
- accept_edits + ordinary bounded request below reviewer minimum → deterministic allow
- accept_edits + complex shell command at or below reviewer maximum (even below minimum) → reviewer
- accept_edits + inclusive reviewer range → reviewer; denial/error → deny
- accept_edits + above reviewer maximum, unclassified, reserved (including complex shell) → HITL
- old `sandbox.auto_max_risk` config → load error
- strict/readonly + persisted tool rule + medium → reject
- custom tool without `requires_permission` → existing pass-through
- custom tool with `allow_always_key` → ACP includes allow_always
- persistence failure → current tool call does not execute
- old bash `allow_rules` and `Check` tests remain green
