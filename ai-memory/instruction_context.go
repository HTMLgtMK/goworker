package memory

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// InstructionContext contains fresh, read-only user and agent material. It
// cannot mutate an existing Session's frozen InstructionSet.
type InstructionContext struct {
	UserProfile       string
	AgentInstructions string
}

// A separate I/O bound applies before the rune caps. Reading a whole file and
// truncating its string afterwards would not bound allocations on draft opens.
const instructionContextReadLimit = 64 * 1024

// ReadInstructionContext reads the explicitly configured global files and the
// nearest project AGENTS.md within workspaceRoot. Empty cwd is global-only.
// Empty workspaceRoot retains the host's unrestricted workspace policy.
// The normal Session snapshot loader keeps its existing contract.
func ReadInstructionContext(dir, cwd, workspaceRoot string, caps Cap) InstructionContext {
	user := strings.TrimSpace(globalContextFile(dir, "USER.md", false))
	userCap := defaultInt(caps.UserMaxChars, defaultUserMaxChars)
	if runeLen(user) > userCap {
		user = TruncateRunes(user, userCap)
	}
	global := globalContextFile(dir, "AGENTS.md", true)
	project := projectContextFile(dir, cwd, workspaceRoot)
	return InstructionContext{
		UserProfile:       user,
		AgentInstructions: mergeAgents(global, project, defaultInt(caps.AgentsMaxChars, 4096)),
	}
}

// The global paths are host configuration, not derived from a client cwd.
// Preserve intentionally configured global file links, but bound those reads
// and reject special files just as for the project layer.
func globalContextFile(dir, name string, tail bool) string {
	if dir == "" {
		return ""
	}
	value, err := readContextFile(nil, filepath.Join(dir, name), tail)
	if err != nil && !os.IsNotExist(err) {
		slog.Debug("instructions: global context read failed", "file", name)
	}
	return value
}

func projectContextFile(configDir, cwd, workspaceRoot string) string {
	if cwd == "" {
		return ""
	}
	// Resolve the declared directory and configured root for a relative path.
	// os.Root then independently constrains each actual open, including links
	// that change after this check. Never open a client-derived absolute path.
	resolvedCWD, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		return ""
	}
	resolvedCWD, err = filepath.Abs(resolvedCWD)
	if err != nil {
		return ""
	}
	if workspaceRoot == "" {
		workspaceRoot = filepath.VolumeName(resolvedCWD) + string(os.PathSeparator)
	}
	resolvedRoot, err := filepath.EvalSymlinks(workspaceRoot)
	if err != nil {
		return ""
	}
	resolvedRoot, err = filepath.Abs(resolvedRoot)
	if err != nil {
		return ""
	}
	relative, err := filepath.Rel(resolvedRoot, resolvedCWD)
	if err != nil || !filepath.IsLocal(relative) {
		return ""
	}
	root, err := os.OpenRoot(resolvedRoot)
	if err != nil {
		return ""
	}
	defer root.Close()
	globalDir, _ := filepath.EvalSymlinks(configDir)
	if globalDir != "" {
		globalDir, _ = filepath.Abs(globalDir)
	}
	for current := relative; ; current = filepath.Dir(current) {
		candidate := filepath.Join(current, "AGENTS.md")
		if globalDir != "" && filepath.Join(resolvedRoot, current) == globalDir {
			// Global instructions are already read through the explicit path.
			return ""
		}
		value, err := readContextFile(root, candidate, true)
		if err == nil {
			return value
		}
		if !os.IsNotExist(err) {
			// A denied link or non-regular file is not a usable layer.
			slog.Debug("instructions: project context read failed")
			return ""
		}
		if current == "." {
			return ""
		}
	}
}

// Check before open to avoid special-file access. Recheck the opened descriptor
// to handle a replacement race; on Unix the open is also nonblocking so a FIFO
// inserted between the checks cannot strand a generation slot.
func readContextFile(root *os.Root, name string, tail bool) (string, error) {
	stat, open := os.Stat, os.OpenFile
	if root != nil {
		stat, open = root.Stat, root.OpenFile
	}
	info, err := stat(name)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("instructions: not a regular file")
	}
	f, err := open(name, os.O_RDONLY|instructionContextNonblock, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("instructions: not a regular file")
	}
	// AGENTS.md preserves the higher-priority tail; USER.md preserves the head.
	if tail && info.Size() > instructionContextReadLimit {
		if _, err := f.Seek(info.Size()-instructionContextReadLimit, io.SeekStart); err != nil {
			return "", err
		}
	}
	data, err := io.ReadAll(io.LimitReader(f, instructionContextReadLimit))
	if err != nil {
		return "", err
	}
	return strings.ToValidUTF8(string(data), "\uFFFD"), nil
}
