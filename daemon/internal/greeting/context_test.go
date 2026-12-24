package greeting

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

type testContextMemory struct {
	facts     []memory.Fact
	tasks     []memory.Task
	failFacts bool
	failTasks bool
	calls     int
}

func (m *testContextMemory) ListFacts(limit int) ([]memory.Fact, error) {
	m.calls++
	if m.failFacts {
		return nil, errors.New("sensitive store error")
	}
	return m.facts, nil
}
func (m *testContextMemory) OpenTasks(limit int) ([]memory.Task, error) {
	m.calls++
	if m.failTasks {
		return nil, errors.New("sensitive store error")
	}
	return m.tasks, nil
}

func TestContextBuilderReadsFreshMaterialAndScopesTasks(t *testing.T) {
	config, project, other, tmp := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	user := filepath.Join(config, "USER.md")
	write(user, "first-profile")
	write(filepath.Join(config, "AGENTS.md"), "global-agent")
	write(filepath.Join(project, "AGENTS.md"), "project-agent")
	write(filepath.Join(other, "AGENTS.md"), "unrelated-agent")
	mem := &testContextMemory{
		facts: []memory.Fact{{Topic: "preference", Content: "likes Android"}},
		tasks: []memory.Task{
			{Title: "other-project", Cwd: other, Status: "open"},
			{Title: "global-task", Status: "open"},
			{Title: "scratch-task", Cwd: tmp, Status: "open"},
			{Title: "closed-task", Cwd: project, Status: "closed"},
			{Title: "project-task", Cwd: project, Summary: "continue review", Status: "open"},
		},
	}
	builder := ContextBuilder{ConfigDir: config, Enabled: true, Memory: mem, IsDefaultWorkspace: func(cwd string) bool { return cwd == tmp }}
	now := time.Date(2026, time.December, 24, 23, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	first := builder.Build("", "zh-CN", now)
	if first.Profile != "first-profile" || first.AgentInstructions != "global-agent" ||
		strings.Join(first.Facts, "|") != "preference: likes Android" ||
		strings.Join(first.OpenTasks, "|") != "global-task|scratch-task" {
		t.Fatalf("unscoped material=%+v", first)
	}
	write(user, "updated-profile")
	write(filepath.Join(project, "AGENTS.md"), "updated-project-agent")
	second := builder.Build(project, "zh-CN", now)
	if second.Profile != "updated-profile" || second.AgentInstructions != "global-agent\n\nupdated-project-agent" ||
		strings.Join(second.OpenTasks, "|") != "project-task continue review|global-task|scratch-task" {
		t.Fatalf("project material=%+v", second)
	}
	if second.Locale != "zh-CN" || second.LocalTime != "2026-12-24T23:00:00+08:00" {
		t.Fatal(second)
	}
	if first.Profile != "first-profile" {
		t.Fatal("earlier snapshot changed")
	}
}

func TestContextBuilderBoundsAndIndependentDegradation(t *testing.T) {
	config := t.TempDir()
	if err := os.WriteFile(filepath.Join(config, "USER.md"), []byte(strings.Repeat("甲", 5000)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config, "AGENTS.md"), []byte(strings.Repeat("乙", 5000)), 0600); err != nil {
		t.Fatal(err)
	}
	mem := &testContextMemory{failFacts: true, tasks: []memory.Task{{Title: strings.Repeat("丙", 500), Status: "open"}}}
	builder := ContextBuilder{Enabled: true, ConfigDir: config, Memory: mem}
	got := builder.Build("", "", time.Now())
	if len([]rune(got.Profile)) > profileLimit || len([]rune(got.AgentInstructions)) > agentLimit || len(got.Facts) != 0 ||
		len(got.OpenTasks) != 1 || len([]rune(got.OpenTasks[0])) != memoryItemLimit {
		t.Fatalf("bounds/degradation lengths: %d/%d/%d/%d", len([]rune(got.Profile)), len([]rune(got.AgentInstructions)), len(got.Facts), len(got.OpenTasks))
	}
	mem.failFacts = false
	mem.failTasks = true
	mem.facts = []memory.Fact{{Content: "retained fact"}}
	if got := builder.Build("", "", time.Now()); len(got.Facts) != 1 || len(got.OpenTasks) != 0 {
		t.Fatal("task error should not hide facts")
	}
	calls := mem.calls
	builder.Enabled = false
	if got := builder.Build("", "en", time.Now()); got.Profile != "" || got.AgentInstructions != "" || len(got.Facts) != 0 || len(got.OpenTasks) != 0 || mem.calls != calls {
		t.Fatal("memory disabled should not read any material")
	}
}
