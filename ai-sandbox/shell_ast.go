package sandbox

import (
	"fmt"
	"path/filepath"
	"strings"

	"mvdan.cc/sh/v3/shell"
	"mvdan.cc/sh/v3/syntax"
)

type shellCommand struct {
	stmt         *syntax.Stmt
	raw          string
	invocation   string
	commandWords string
	args         []string
	argBounded   []bool
	redirs       []*syntax.Redirect
	dynamic      bool
	assignments  bool
}

type shellProgram struct {
	file        *syntax.File
	commands    []shellCommand
	redirs      []*syntax.Redirect
	complex     bool
	unsupported bool
}

func shellSource(source string, node syntax.Node) string {
	start, end := int(node.Pos().Offset()), int(node.End().Offset())
	if start < 0 || end < start || end > len(source) {
		return ""
	}
	return source[start:end]
}

// staticShellWord rejects expansions rather than attempting to evaluate them.
func staticShellWord(source string, word *syntax.Word) (string, bool) {
	var checkParts func([]syntax.WordPart, bool) bool
	checkParts = func(parts []syntax.WordPart, quoted bool) bool {
		for _, part := range parts {
			switch p := part.(type) {
			case *syntax.Lit:
				if !quoted {
					for i := 0; i < len(p.Value); i++ {
						if p.Value[i] == '\\' {
							i++
							continue
						}
						if strings.ContainsRune("*?[]{}~", rune(p.Value[i])) {
							return false
						}
					}
				}
			case *syntax.SglQuoted:
				if p.Dollar {
					return false
				}
			case *syntax.DblQuoted:
				if p.Dollar || !checkParts(p.Parts, true) {
					return false
				}
			default:
				return false
			}
		}
		return true
	}
	if word == nil || !checkParts(word.Parts, false) {
		return "", false
	}
	words, err := shell.Split(shellSource(source, word))
	if err != nil || len(words) != 1 {
		return "", false
	}
	return words[0], true
}

// singleDynamicShellWord recognizes quoted scalar expansions that cannot split
// into multiple arguments. Array and positional-list expansions remain unknown.
func singleDynamicShellWord(source string, word *syntax.Word) bool {
	if word == nil || len(word.Parts) != 1 {
		return false
	}
	quoted, ok := word.Parts[0].(*syntax.DblQuoted)
	if !ok || quoted.Dollar {
		return false
	}
	for _, part := range quoted.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
		case *syntax.ParamExp:
			if p.Param == nil || p.Param.Value == "" || strings.Trim(p.Param.Value, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != "" {
				return false
			}
			raw := shellSource(source, p)
			if raw != "$"+p.Param.Value && raw != "${"+p.Param.Value+"}" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func parseShell(source string) (shellProgram, error) {
	file, err := syntax.NewParser(syntax.Variant(syntax.LangBash)).Parse(strings.NewReader(source), "")
	if err != nil {
		return shellProgram{}, err
	}
	program := shellProgram{file: file, complex: len(file.Stmts) != 1}
	syntax.Walk(file, func(node syntax.Node) bool {
		switch n := node.(type) {
		case *syntax.Stmt:
			if n.Background || n.Coprocess || n.Negated || n.Semicolon.IsValid() || len(n.Redirs) != 0 {
				program.complex = true
			}
			if len(n.Redirs) != 0 {
				if _, ok := n.Cmd.(*syntax.CallExpr); !ok {
					program.unsupported = true
					program.redirs = append(program.redirs, n.Redirs...)
				}
			}
			if n.Cmd == nil {
				program.unsupported = true
				return true
			}
			switch call := n.Cmd.(type) {
			case *syntax.BinaryCmd:
				program.complex = true
			case *syntax.CallExpr:
				raw := shellSource(source, n)
				if n.Semicolon.IsValid() {
					end := int(n.Semicolon.Offset()) - int(n.Pos().Offset())
					if end >= 0 && end <= len(raw) {
						raw = raw[:end]
					}
				}
				var invocation, words []string
				for _, assignment := range call.Assigns {
					invocation = append(invocation, shellSource(source, assignment))
				}
				for _, word := range call.Args {
					words = append(words, shellSource(source, word))
				}
				invocation = append(invocation, words...)
				command := shellCommand{stmt: n, raw: strings.TrimSpace(raw), invocation: strings.Join(invocation, " "), commandWords: strings.Join(words, " "), redirs: n.Redirs, assignments: len(call.Assigns) > 0}
				if command.assignments {
					program.complex = true
					command.dynamic = true
				}
				for _, word := range call.Args {
					value, ok := staticShellWord(source, word)
					if !ok {
						command.dynamic = true
					}
					command.args = append(command.args, value)
					command.argBounded = append(command.argBounded, ok || singleDynamicShellWord(source, word))
				}
				if len(command.args) == 0 {
					command.dynamic = true
				}
				program.commands = append(program.commands, command)
			default:
				program.complex = true
				program.unsupported = true
			}
		case *syntax.CmdSubst, *syntax.ProcSubst:
			program.complex = true
			program.unsupported = true
		}
		return true
	})
	if len(program.commands) == 0 {
		return program, fmt.Errorf("no simple command")
	}
	return program, nil
}

func isCommandScopeBounded(cmd string) bool {
	program, err := parseShell(cmd)
	if err != nil || program.complex || program.unsupported || len(program.commands) != 1 {
		return false
	}
	command := program.commands[0]
	if command.dynamic || len(command.args) == 0 || command.args[0] == "env" {
		return false
	}
	return filepath.Base(command.args[0]) == command.args[0]
}

func shellRedirectWrites(source string, redirects []*syntax.Redirect) (bool, bool) {
	writes, verified := false, true
	for _, redirect := range redirects {
		switch redirect.Op.String() {
		case ">", ">>", ">|", "&>", "&>>", "<>":
			value, ok := staticShellWord(source, redirect.Word)
			if !ok {
				writes, verified = true, false
				continue
			}
			if !strings.HasPrefix(value, "/dev/") || !pseudoDevNames[strings.TrimPrefix(value, "/dev/")] {
				writes = true
			}
		case ">&":
			value, ok := staticShellWord(source, redirect.Word)
			if !ok {
				writes, verified = true, false
				continue
			}
			if value != "-" && (value == "" || strings.Trim(value, "0123456789") != "") {
				writes = true
			}
		case "<<", "<<-", "<<<":
			verified = false
		}
	}
	return writes, verified
}
