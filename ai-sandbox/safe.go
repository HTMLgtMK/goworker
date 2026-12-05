package sandbox

import (
	"regexp"
	"strings"
	"unicode"
)

// Read-only commands are listed only when their arguments cannot enable writes.
// env is a wrapper and must be resolved separately.
var safeReadonlyCmds = map[string]bool{
	"cat": true, "head": true, "tail": true, "ls": true, "grep": true,
	"egrep": true, "fgrep": true, "wc": true,
	"cut": true, "diff": true, "stat": true, "du": true,
	"df": true, "whoami": true, "pwd": true, "echo": true,
	"which": true, "true": true, "false": true,
}

// isCommandGrantBounded limits persistent grants to tokens that strings.Fields
// represents without losing shell argument boundaries or literal whitespace.
func isCommandGrantBounded(cmd string) bool {
	if !isCommandScopeBounded(cmd) {
		return false
	}
	for _, c := range cmd {
		if c == '\'' || c == '"' || c == '\\' || (unicode.IsSpace(c) && c != ' ' && c != '\t') || unicode.IsControl(c) && c != '\t' {
			return false
		}
	}
	return true
}

func isSafeCommand(base string, args []string, extra map[string]bool) bool {
	return safeReadonlyCmds[base] || extra[base] || (len(args) > 0 && extra[base+" "+args[0]])
}

// envResolve 从 env 的参数中解析出真实执行的命令及其参数。
// env [OPTION]... [VAR=VALUE]... COMMAND [ARG]...
// 返回 ok=false 表示解析不出命令（可能只剩 flag/赋值），交给上层兜底。
func envResolve(args []string) (name string, rest []string, ok bool) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "-S" || a == "--split-string" || strings.HasPrefix(a, "--split-string=") || strings.HasPrefix(a, "-S"):
			return "", nil, false // env reparses this argument as shell-like words
		case strings.Contains(a, "="):
			continue // VAR=VALUE 赋值
		case a == "-i" || a == "--ignore-environment":
			continue // 无值 flag
		case a == "-u" || a == "--unset" || a == "-C" || a == "--chdir":
			i++ // 带值 flag：跳过它的值（如 -u HOME）
		case a == "--":
			if i+1 < len(args) {
				return args[i+1], args[i+2:], true
			}
		default:
			return a, args[i+1:], true // 第一个非 flag 非赋值 token 即命令
		}
	}
	return "", nil, false
}

// pseudoDevNames 无害伪设备：写它们不产生真实磁盘副作用。
var pseudoDevNames = map[string]bool{
	"null": true, "stdout": true, "stderr": true, "zero": true,
	"full": true, "random": true, "urandom": true, "tty": true, "tty0": true,
}

var builtinDevWriteRegexp = regexp.MustCompile(builtinDevWritePattern)

// pseudoDevRedirectOnly exempts only verified redirects to pseudo devices.
func pseudoDevRedirectOnly(cmd string) bool {
	program, err := parseShell(cmd)
	if err != nil || program.unsupported {
		return false
	}
	masked := []byte(cmd)
	found := false
	for _, command := range program.commands {
		if command.dynamic {
			return false
		}
		for _, redirect := range command.redirs {
			switch redirect.Op.String() {
			case ">", ">>", ">|", "&>", "&>>":
				value, ok := staticShellWord(cmd, redirect.Word)
				if !ok {
					return false
				}
				if !strings.HasPrefix(value, "/dev/") {
					continue
				}
				if !pseudoDevNames[strings.TrimPrefix(value, "/dev/")] {
					return false
				}
				found = true
				for i := int(redirect.Pos().Offset()); i < int(redirect.End().Offset()); i++ {
					masked[i] = ' '
				}
			}
		}
	}
	return found && !builtinDevWriteRegexp.Match(masked)
}
