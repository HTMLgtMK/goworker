package sandbox

// Command families with both read and write operations are handled before
// user-declared safe commands. Unknown subcommands are never assumed safe.
func knownCommandAssessment(name string, args []string, bounded []bool, dynamic bool) (RiskAssessment, bool) {
	switch name {
	case "git":
		return assessGit(args, bounded, dynamic), true
	case "go":
		return assessGo(args, dynamic), true
	case "curl", "wget":
		// Both tools can write files and send data; don't try to enumerate flags.
		return knownRisk(RiskMedium, Effects(EffectNetwork|EffectFileWrite)), true
	case "sed", "awk":
		// Scripts and expressions may write files or execute other programs.
		return markAssessmentUnclassified(RiskAssessment{Effects: Effects(EffectFileWrite | EffectCodeExecution)}, "command_semantics_unverified", "script or expression cannot be verified"), true
	case "find":
		return markAssessmentUnclassified(RiskAssessment{Effects: Effects(EffectFileWrite | EffectDestructive | EffectCodeExecution)}, "command_semantics_unverified", "find expression cannot be verified"), true
	default:
		return RiskAssessment{}, false
	}
}

func knownRisk(level RiskLevel, effects Effects) RiskAssessment {
	return RiskAssessment{Level: level, Effects: effects, Source: SourceClassifier, Confidence: 1, Reasons: []Reason{{Code: "command_rule", Detail: "conservative command risk rule"}}}
}

func unknownCommand(detail string, effects Effects) RiskAssessment {
	return markAssessmentUnclassified(RiskAssessment{Effects: effects}, "command_semantics_unverified", detail)
}

func assessGo(args []string, dynamic bool) RiskAssessment {
	if len(args) == 0 {
		return unknownCommand("missing go subcommand", 0)
	}
	switch args[0] {
	case "version":
		if len(args) == 1 && !dynamic {
			return knownRisk(RiskLow, Effects(EffectFileRead))
		}
	case "build", "test":
		return knownRisk(RiskMedium, Effects(EffectFileWrite))
	case "env":
		return unknownCommand("go env may change configuration", Effects(EffectFileWrite))
	}
	return unknownCommand("go subcommand cannot be verified", 0)
}

func assessGit(args []string, bounded []bool, dynamic bool) RiskAssessment {
	// These global options each consume exactly one argument before the subcommand.
	for len(args) > 0 && (args[0] == "-C" || args[0] == "--git-dir" || args[0] == "--work-tree") {
		if len(args) < 3 || len(bounded) < 2 || !bounded[1] {
			return unknownCommand("git global option cannot be verified", 0)
		}
		args, bounded = args[2:], bounded[2:]
	}
	if len(args) == 0 {
		return unknownCommand("missing git subcommand", 0)
	}
	switch args[0] {
	case "push", "fetch", "pull":
		return knownRisk(RiskElevated, Effects(EffectNetwork|EffectFileWrite|EffectDestructive))
	case "branch", "tag", "remote":
		if len(args) == 1 && !dynamic {
			return knownRisk(RiskLow, Effects(EffectFileRead))
		}
		return knownRisk(RiskElevated, Effects(EffectFileWrite|EffectDestructive))
	case "commit", "add":
		return knownRisk(RiskMedium, Effects(EffectFileWrite))
	case "status", "log", "diff", "show", "ls-files", "rev-parse", "describe", "version":
		if len(args) == 1 && !dynamic {
			return knownRisk(RiskLow, Effects(EffectFileRead))
		}
		return unknownCommand("git read options cannot be verified", Effects(EffectFileRead|EffectFileWrite))
	default:
		return unknownCommand("git subcommand cannot be verified", 0)
	}
}
