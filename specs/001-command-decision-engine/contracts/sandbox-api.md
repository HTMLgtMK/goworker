# Contract: sandbox 包公开 API

**Date**: 2026-08-17
**Scope**: `daemon/internal/sandbox` 对外的稳定接口。包注释契约：不依赖 agent 或 engine，可被任何插件复用。

## 函数契约

### `Check(cmd string, cfg *Config) error`（兼容 shim）

- **返回**（三态契约，保持不变）：
  - `nil` → 放行
  - `*NeedsConfirmationError` → 需用户确认（HITL）
  - 其他 `error` → 拒绝
- **语义**: `cfg == nil` 或 `cfg.Mode == ModeOff` 恒放行。
- **兼容性**: 现有调用点（`mw_hitl.go` 的 `errors.As`）与全部回归测试零改动通过。

### `Evaluate(req CommandRequest, cfg *Config) Outcome`

- **入口**: 分类 + 决策的组合（内部 `Assess` → `Policy.Decide`）。
- **返回**: `Outcome{Decision, Level, Effects, Reasons, Override}`。
- **约定**: `Evaluate(...).Error()` 与 `Check(...)` 完全等价。

### `Assess(cmd string, cfg *Config) RiskAssessment`

- **纯函数**: 无 I/O，输入命令 → 输出风险评估。
- **返回**: `{Level, Effects, Reasons, Source, Confidence}`。
- **约定**: 只升不降的检测规则在此累积（denylist/risky/classifier/normalize 检测）。

### `NewFromConfig(cfg *config.SandboxConfig) *Config`

- **编译**: 正则、AllowRules（token 前缀编译）、默认等级映射。
- **约定**: 空字段回退到内置默认（denied/risky patterns、工作目录 = 当前目录）。

## 类型不变量

| 类型 | 不变量 |
|---|---|
| `RiskLevel` | `String()` 输出 "benign".."reserved"；`ParseRiskLevel` 可逆 |
| `Effects` | `Names()` 顺序稳定（审计/HITL 展示一致） |
| `Outcome.Error()` | nil ↔ allow/sandbox；`NeedsConfirmationError` ↔ hitl；其他 ↔ deny |
| `AllowRule` | `MatchTokens` 非空；`Effects` 子集校验在 Decide 内强校验 |
| `RiskAssessment.Confidence` | 规则命中恒 1.0、unclassified 恒 0.0；**消费方禁止据此裁决** |

## 配置契约

```yaml
sandbox:
  mode: normal            # normal | strict | readonly | off
  allowed_work_dir: ""    # 空 = 当前目录
  denied_patterns: []
  risky_patterns: []      # 支持 string 或 {pattern, desc}
  safe_commands: []
  allow_rules:            # 新增
    - match: "git push"
      max_risk: "high"
      effects: ["network", "file_write", "destructive"]
      desc: "..."
  audit_log: false        # 新增，默认关闭
```

**语义**:
- `allow_rules` 只覆盖 normal 模式的 hitl→allow；strict/readonly 硬拒优先。
- `audit_log: true` 时写入 `config.DefaultDir()/audit/audit.jsonl`。
- `denied_patterns` 对整条输入、每个 Bash 简单语句原文，以及去掉重定向的调用词项分别匹配；有赋值前缀时还匹配不含赋值的调用词项。词项保留原始引号与转义，词项之间以单个空格连接；匹配并不对参数去引号。默认硬拒规则仍是文本正则，不保证按 argv 语义匹配。
- 默认不使用文本 risky 正则推断 Bash 结构；用户显式配置的 `risky_patterns` 仍按简单语句原文匹配。管道、重定向及动态展开由 AST 识别。
- 已定义的命令及子命令使用保守的风险和 effects 规则，不逐项枚举危险参数：例如 `git push`、`fetch`、`pull` 均为 `elevated`，含 `network`、`file_write` 和 `destructive`；`curl`、`wget` 均为 `medium`，含 `network` 和 `file_write`。因此普通 push、fetch 和只读取响应的 curl 也可能需要审批。
- 未命中规则的命令或子命令归为 `unclassified`。仅无参数的已知只读 Git 子命令可直接判为 low；有参数时保守标为 `unclassified`。`printf`、`sort`、`uniq`、`file`、`date` 不再无条件判为 low。Go、Git、curl、wget、sed、awk 和 find 的内置规则优先于 `safe_commands`；其他 `safe_commands` 是用户显式信任的命令规则。
- 动态参数不清除已命中的命令规则及 effects；无法证明安全的 shell 行为保守归为 `unclassified`，并合并命令替换和重定向产生的风险。命令或子命令自身无法静态确定时，不猜测其规则。
- Bash AST 与静态风险分类不是操作系统沙箱：PATH、环境变量、外部程序配置和运行时行为仍可能改变实际效果。
