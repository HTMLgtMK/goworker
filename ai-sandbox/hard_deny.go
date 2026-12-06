package sandbox

import (
	"path/filepath"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

func hardDeny(rule string) RiskAssessment {
	return RiskAssessment{Level: RiskCritical, Effects: Effects(EffectDestructive | EffectCodeExecution),
		Reasons: []Reason{{Code: "deny_pattern", Pattern: rule, Detail: "拒绝执行的危险命令"}},
		Source:  SourceRule, Confidence: 1, HardDeny: true}
}

// resolvedDenyCommand only unwraps env when every word preceding the command
// is static; an expansion could otherwise change where the command starts.
func resolvedDenyCommand(command shellCommand) (string, []string) {
	if len(command.args) == 0 || command.args[0] == "" {
		return "", nil
	}
	name, args := filepath.Base(command.args[0]), command.args[1:]
	if name != "env" {
		return name, args
	}
	resolved, rest, ok := envResolve(args)
	if !ok || resolved == "" {
		return "", nil
	}
	index := len(args) - len(rest)
	for _, arg := range args[:index] {
		if arg == "" {
			return "", nil
		}
	}
	return filepath.Base(resolved), rest
}

func builtinShellDeny(source string, program shellProgram) string {
	commands := make(map[*syntax.Stmt]shellCommand, len(program.commands))
	for _, command := range program.commands {
		commands[command.stmt] = command
		if rule := builtinInvocationDeny(command); rule != "" {
			return rule
		}
	}
	var rule string
	syntax.Walk(program.file, func(node syntax.Node) bool {
		if rule != "" {
			return false
		}
		switch n := node.(type) {
		case *syntax.Redirect:
			switch n.Op.String() {
			case ">", ">>", ">|", "&>", "&>>", "<>", ">&":
				value, ok := staticShellWord(source, n.Word)
				if ok && strings.HasPrefix(filepath.Clean(value), "/dev/") && !pseudoDevNames[strings.TrimPrefix(filepath.Clean(value), "/dev/")] {
					rule = "device_redirect"
				}
			}
		case *syntax.FuncDecl:
			if isForkBomb(n, commands) {
				rule = "fork_bomb_function"
			}
		}
		return true
	})
	return rule
}

func isForkBomb(fn *syntax.FuncDecl, commands map[*syntax.Stmt]shellCommand) bool {
	if fn.Name == nil || fn.Name.Value != ":" || !fn.Parens || fn.Body == nil {
		return false
	}
	found := false
	syntax.Walk(fn.Body, func(node syntax.Node) bool {
		binary, ok := node.(*syntax.BinaryCmd)
		if !ok || (binary.Op.String() != "|" && binary.Op.String() != "|&") {
			return true
		}
		left, _ := resolvedDenyCommand(commands[binary.X])
		right, _ := resolvedDenyCommand(commands[binary.Y])
		if left == ":" && right == ":" {
			found = true
		}
		return !found
	})
	return found
}

func builtinInvocationDeny(command shellCommand) string {
	name, args := resolvedDenyCommand(command)
	switch name {
	case "rm":
		for _, arg := range args {
			if arg == "/" {
				return "rm_root"
			}
		}
	case "dd":
		for _, arg := range args {
			if strings.HasPrefix(arg, "if=") {
				return "dd_input"
			}
		}
	case "chmod":
		for i, arg := range args {
			if arg == "777" && i+1 < len(args) && strings.HasPrefix(args[i+1], "/") {
				return "chmod_777_absolute"
			}
		}
	default:
		if strings.HasPrefix(name, "mkfs.") {
			return "mkfs"
		}
	}
	return ""
}

func builtinDenyUncertain(command shellCommand) bool {
	name, _ := resolvedDenyCommand(command)
	if name != "rm" && name != "dd" && name != "chmod" {
		return false
	}
	for i, arg := range command.args {
		if i > 0 && arg == "" {
			return true
		}
	}
	return false
}
