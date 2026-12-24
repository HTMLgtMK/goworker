package memory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadInstructionContextFreshAndGlobalScope(t *testing.T) {
	config := t.TempDir()
	project := t.TempDir()
	user := filepath.Join(config, "USER.md")
	writeFile(t, user, "old-user")
	writeFile(t, filepath.Join(config, "AGENTS.md"), "global-agent")
	writeFile(t, filepath.Join(project, "AGENTS.md"), "project-agent")
	caps := Cap{UserMaxChars: 100, AgentsMaxChars: 100}
	frozen, err := LoadInstructions(config, project, caps)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, user, "fresh-user")
	writeFile(t, filepath.Join(config, "AGENTS.md"), "fresh-global-agent")
	writeFile(t, filepath.Join(project, "AGENTS.md"), "fresh-project-agent")
	global := ReadInstructionContext(config, "", project, caps)
	if global.UserProfile != "fresh-user" || global.AgentInstructions != "fresh-global-agent" {
		t.Fatalf("unexpected unscoped material: %+v", global)
	}
	projectContext := ReadInstructionContext(config, project, project, caps)
	if projectContext.UserProfile != "fresh-user" || projectContext.AgentInstructions != "fresh-global-agent\n\nfresh-project-agent" {
		t.Fatalf("unexpected project material: %+v", projectContext)
	}
	if !strings.Contains(frozen.Snapshot(), "old-user") || strings.Contains(frozen.Snapshot(), "fresh-user") {
		t.Fatal("read-only material altered existing conversation's frozen instructions")
	}
}

func TestReadInstructionContextStopsAtWorkspaceBoundary(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "allowed")
	child := filepath.Join(root, "child")
	if err := os.MkdirAll(child, 0700); err != nil {
		t.Fatal(err)
	}
	config := t.TempDir()
	writeFile(t, filepath.Join(config, "AGENTS.md"), "global")
	outside := filepath.Join(parent, "AGENTS.md")
	writeFile(t, outside, "outside")
	read := func(cwd string) string {
		return ReadInstructionContext(config, cwd, root, Cap{}).AgentInstructions
	}
	if got := read(child); got != "global" {
		t.Fatalf("parent outside workspace was read: %q", got)
	}
	if got := read(parent); got != "global" {
		t.Fatalf("outside cwd was read: %q", got)
	}
	writeFile(t, filepath.Join(root, "AGENTS.md"), "root instructions")
	if got := read(child); got != "global\n\nroot instructions" {
		t.Fatalf("allowed ancestor was lost: %q", got)
	}
	link := filepath.Join(child, "AGENTS.md")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if got := read(child); got != "global" {
		t.Fatalf("outside symbolic link was read: %q", got)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "..", "AGENTS.md"), link); err != nil {
		t.Fatal(err)
	}
	if got := read(child); got != "global" {
		t.Fatalf("relative symbolic link escaped the root: %q", got)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	// Relative links within the allowed directory remain usable.
	if err := os.Symlink(filepath.Join("..", "AGENTS.md"), link); err != nil {
		t.Fatal(err)
	}
	if got := read(child); got != "global\n\nroot instructions" {
		t.Fatalf("in-root symbolic link was lost: %q", got)
	}
	// Resolve a host-configured root alias before comparing cwd.
	rootAlias := filepath.Join(parent, "alias")
	if err := os.Symlink(root, rootAlias); err != nil {
		t.Fatal(err)
	}
	if got := ReadInstructionContext(config, child, rootAlias, Cap{}).AgentInstructions; got != "global\n\nroot instructions" {
		t.Fatalf("configured root alias did not work: %q", got)
	}
}

func TestInstructionContextReadBounds(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "AGENTS.md")
	content := "head" + strings.Repeat("a", instructionContextReadLimit*3) + "tail"
	writeFile(t, path, content)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	first, err := readContextFile(root, "AGENTS.md", false)
	if err != nil || len(first) != instructionContextReadLimit || !strings.HasPrefix(first, "head") {
		t.Fatalf("bounded head len=%d err=%v", len(first), err)
	}
	last, err := readContextFile(root, "AGENTS.md", true)
	if err != nil || len(last) != instructionContextReadLimit || !strings.HasSuffix(last, "tail") {
		t.Fatalf("bounded tail len=%d err=%v", len(last), err)
	}
	got := ReadInstructionContext(dir, "", "", Cap{AgentsMaxChars: 10})
	if !strings.HasSuffix(got.AgentInstructions, "tail") {
		t.Fatalf("agent tail priority was lost: %q", got.AgentInstructions)
	}
}
