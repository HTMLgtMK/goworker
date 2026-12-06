package sandbox

import "path/filepath"

// writeCommandLevels 结构化写命令表：命令 → 风险等级 + 副作用。
// 这是"规则 ≠ 模型"方向：结构化命令知识替代纯字符串正则，同时喂给 Effects。
// 分级依据：写工作区=medium、破坏/移动/权限变更=elevated、提权/进程控制=high、denylist 级=critical。
var writeCommandLevels = map[string]struct {
	level   RiskLevel
	effects Effects
}{
	"rm":       {RiskElevated, Effects(EffectDestructive)},
	"mv":       {RiskElevated, Effects(EffectFileWrite)},
	"dd":       {RiskElevated, Effects(EffectDestructive)},
	"cp":       {RiskMedium, Effects(EffectFileWrite)},
	"touch":    {RiskMedium, Effects(EffectFileWrite)},
	"mkdir":    {RiskMedium, Effects(EffectFileWrite)},
	"rmdir":    {RiskMedium, Effects(EffectFileWrite)},
	"ln":       {RiskMedium, Effects(EffectFileWrite)},
	"tee":      {RiskMedium, Effects(EffectFileWrite)},
	"truncate": {RiskMedium, Effects(EffectFileWrite)},
	"sudo":     {RiskHigh, Effects(EffectPrivileged)},
	"chmod":    {RiskHigh, Effects(EffectPrivileged)},
	"chown":    {RiskHigh, Effects(EffectPrivileged)},
	"kill":     {RiskHigh, Effects(EffectProcessSpawn)},
	"pkill":    {RiskHigh, Effects(EffectProcessSpawn)},
	"killall":  {RiskHigh, Effects(EffectProcessSpawn)},
	"mkfs":     {RiskCritical, Effects(EffectDestructive)},
	"init":     {RiskHigh, Effects(EffectProcessSpawn)},
	"shutdown": {RiskHigh, Effects(EffectProcessSpawn)},
	"reboot":   {RiskHigh, Effects(EffectProcessSpawn)},
}

// Assess applies the same risk assessment to every command in a Bash AST.
func Assess(cmd string, cfg *Config) RiskAssessment {
	if cfg == nil || cfg.Mode == ModeOff {
		return RiskAssessment{Level: RiskBenign, Source: SourceBypass, Confidence: 1}
	}
	program, err := parseShell(cmd)
	if denied, ok := assessDenyPatterns(cmd, cfg); ok {
		return denied
	}
	if err != nil {
		return markAssessmentUnclassified(RiskAssessment{}, "shell_parse_error", "shell command cannot be parsed")
	}
	if cfg.builtinDenies {
		if pattern := builtinShellDeny(cmd, program); pattern != "" {
			return hardDeny(pattern)
		}
	}
	combined := RiskAssessment{Level: RiskBenign, Source: SourceClassifier, Confidence: 1}
	for _, command := range program.commands {
		if denied, ok := assessDenyPatterns(command.raw, cfg); ok {
			return denied
		}
		if command.invocation != command.raw {
			if denied, ok := assessDenyPatterns(command.invocation, cfg); ok {
				return denied
			}
		}
		if command.assignments && command.commandWords != "" {
			if denied, ok := assessDenyPatterns(command.commandWords, cfg); ok {
				return denied
			}
		}
		part := assessShellCommand(cmd, command, cfg)
		if cfg.builtinDenies && builtinDenyUncertain(command) {
			part = markAssessmentUnclassified(part, "deny_rule_unverified", "hard-deny rule cannot be resolved statically")
		}
		if part.Level > combined.Level {
			combined.Level, combined.Source, combined.Confidence = part.Level, part.Source, part.Confidence
		}
		combined.Effects |= part.Effects
		combined.Reasons = append(combined.Reasons, part.Reasons...)
	}
	if writes, _ := shellRedirectWrites(cmd, program.redirs); writes {
		combined.Effects = combined.Effects.Add(EffectFileWrite)
	}
	if program.unsupported {
		combined.Effects = combined.Effects.Add(EffectCodeExecution)
		combined = markAssessmentUnclassified(combined, "shell_construct_unverified", "shell construct cannot be safely classified")
	}
	return combined
}

func assessDenyPatterns(cmd string, cfg *Config) (RiskAssessment, bool) {
	for _, p := range cfg.DeniedPatterns {
		if !p.MatchString(cmd) {
			continue
		}
		return hardDeny(p.String()), true
	}
	return RiskAssessment{}, false
}

func assessShellCommand(source string, command shellCommand, cfg *Config) RiskAssessment {
	assessment := assessShellInvocation(command, cfg)
	if command.assignments {
		assessment = markAssessmentUnclassified(assessment, "shell_assignment_unverified", "shell assignment cannot be safely classified")
	}
	writes, verified := shellRedirectWrites(source, command.redirs)
	if writes {
		assessment.Level = maxLevel(assessment.Level, RiskMedium)
		assessment.Effects = assessment.Effects.Add(EffectFileWrite)
		assessment.Reasons = append(assessment.Reasons, Reason{Code: "file_redirect", Detail: "输出重定向到文件"})
	}
	if !verified {
		assessment = markAssessmentUnclassified(assessment, "shell_redirect_unverified", "shell redirection cannot be safely classified")
	}
	return assessment
}

func assessShellInvocation(command shellCommand, cfg *Config) RiskAssessment {
	if len(command.args) == 0 || command.args[0] == "" {
		return markAssessmentUnclassified(RiskAssessment{}, "shell_command_unverified", "shell command cannot be safely classified")
	}
	name, args := filepath.Base(command.args[0]), command.args[1:]
	bounded := command.argBounded[1:]
	wrapped := name == "env"
	if wrapped {
		resolved, rest, ok := envResolve(args)
		if !ok || resolved == "" {
			return markAssessmentUnclassified(RiskAssessment{}, "shell_wrapper_unverified", "shell wrapper cannot be safely classified")
		}
		bounded = bounded[len(args)-len(rest):]
		name, args = filepath.Base(resolved), rest
	}
	assessment := assessInvocationRule(name, args, bounded, command.dynamic, command.raw, cfg)
	if wrapped && command.dynamic {
		assessment = markAssessmentUnclassified(assessment, "shell_wrapper_unverified", "shell wrapper cannot be safely classified")
	}
	return assessment
}

func assessInvocationRule(name string, args []string, bounded []bool, dynamic bool, raw string, cfg *Config) RiskAssessment {
	if name == "eval" || name == "source" || name == "." || interpreterCmds[name] {
		return markAssessmentUnclassified(RiskAssessment{Effects: Effects(EffectCodeExecution)}, "code_execution_unverified", "interpreted code cannot be safely classified")
	}
	if w, ok := writeCommandLevels[name]; ok {
		return knownRisk(w.level, w.effects)
	}
	if assessment, ok := knownCommandAssessment(name, args, bounded, dynamic); ok {
		return assessment
	}
	if !dynamic {
		if isSafeCommand(name, args, cfg.SafeCommands) {
			return RiskAssessment{Level: RiskLow, Effects: Effects(EffectFileRead), Reasons: []Reason{{Code: "safe_readonly", Detail: "explicit read-only command rule"}}, Source: SourceClassifier, Confidence: 1}
		}
	}
	if level, effects, pattern, ok := assessRiskyPattern(raw, cfg); ok {
		assessment := RiskAssessment{Level: level, Effects: effects, Reasons: []Reason{{Code: "risky_pattern", Pattern: pattern, Detail: PatternDesc(pattern)}}, Source: SourceRule, Confidence: 1}
		if dynamic {
			return markAssessmentUnclassified(assessment, "shell_arguments_unverified", "shell arguments cannot be safely classified")
		}
		return assessment
	}
	return markAssessmentUnclassified(RiskAssessment{}, "unclassified", "无法分类的命令，默认不信任")
}

// assessRiskyPattern 命中 risky 模式时返回等级 + 副作用 + 模式原文。
// 未映射的模式保守默认 medium。
func assessRiskyPattern(cmd string, cfg *Config) (RiskLevel, Effects, string, bool) {
	for _, p := range cfg.RiskyPatterns {
		if !p.MatchString(cmd) {
			continue
		}
		patStr := p.String()
		lv := riskPatternLevel[patStr]
		if lv == 0 {
			lv = RiskMedium
		}
		return lv, riskPatternEffects[patStr], patStr, true
	}
	return 0, 0, "", false
}
