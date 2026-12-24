package memory

import (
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
	global := ReadInstructionContext(config, "", caps)
	if global.UserProfile != "fresh-user" || global.AgentInstructions != "fresh-global-agent" {
		t.Fatalf("unexpected unscoped material: %+v", global)
	}
	projectContext := ReadInstructionContext(config, project, caps)
	if projectContext.UserProfile != "fresh-user" || projectContext.AgentInstructions != "fresh-global-agent\n\nfresh-project-agent" {
		t.Fatalf("unexpected project material: %+v", projectContext)
	}
	if !strings.Contains(frozen.Snapshot(), "old-user") || strings.Contains(frozen.Snapshot(), "fresh-user") {
		t.Fatal("read-only material altered existing conversation's frozen instructions")
	}
}
