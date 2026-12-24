package greeting

import (
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	profileLimit     = 1200
	agentLimit       = 2000
	memoryItemsLimit = 5
	memoryItemLimit  = 240
)

// MemoryReader is intentionally read-only. Welcome generation must not extract,
// consolidate or mutate memory, nor invoke the Agent to retrieve it.
type MemoryReader interface {
	ListFacts(limit int) ([]memory.Fact, error)
	OpenTasks(limit int) ([]memory.Task, error)
}

// ContextBuilder prepares bounded material for a new draft. It reads fresh
// instruction files without changing a Session's frozen resource snapshot.
type ContextBuilder struct {
	ConfigDir string
	// WorkspaceRoot is the Host's configured sandbox boundary for project instructions.
	WorkspaceRoot string
	Enabled       bool
	Caps          memory.Cap
	Memory        MemoryReader
	// IsDefaultWorkspace identifies host-created session scratch workspaces,
	// which have no user-declared project and are treated as global task scope.
	IsDefaultWorkspace func(string) bool
}

func (b ContextBuilder) Build(cwd, locale string, now time.Time) Context {
	material := Context{Locale: locale, LocalTime: now.Format(time.RFC3339)}
	if !b.Enabled {
		return material
	}
	workspace := b.workspace(cwd)
	if b.ConfigDir != "" {
		instructions := memory.ReadInstructionContext(b.ConfigDir, workspace, b.WorkspaceRoot, memory.Cap{
			UserMaxChars:   capForGreeting(b.Caps.UserMaxChars, profileLimit),
			AgentsMaxChars: capForGreeting(b.Caps.AgentsMaxChars, agentLimit-1),
		})
		material.Profile = limitText(instructions.UserProfile, profileLimit)
		material.AgentInstructions = limitText(instructions.AgentInstructions, agentLimit)
	}
	if b.Memory == nil {
		return material
	}
	// LTM facts are global in the current memory schema. A draft has no user
	// query yet, so the most recently updated facts are the useful bounded
	// context. Do not use a broad keyword search with a fabricated prompt.
	facts, err := b.Memory.ListFacts(memoryItemsLimit)
	if err != nil {
		slog.Debug("greeting context read failed", "source", "facts")
	} else {
		for _, f := range facts {
			text := strings.TrimSpace(f.Content)
			if text == "" {
				continue
			}
			if topic := strings.TrimSpace(f.Topic); topic != "" {
				text = limitText(topic, 64) + ": " + text
			}
			material.Facts = append(material.Facts, limitText(text, memoryItemLimit))
			if len(material.Facts) == memoryItemsLimit {
				break
			}
		}
	}
	// OpenTasks is globally ordered (recent first); filter before limiting.
	// A project may see its own tasks and unscoped tasks as a fallback. A draft
	// without a project must not expose tasks from unrelated declared projects.
	tasks, err := b.Memory.OpenTasks(0)
	if err != nil {
		slog.Debug("greeting context read failed", "source", "tasks")
		return material
	}
	var scoped, global []string
	for _, t := range tasks {
		if t.Status != "open" {
			continue
		}
		taskWorkspace := b.workspace(t.Cwd)
		text := limitText(strings.TrimSpace(t.Title+" "+t.Summary), memoryItemLimit)
		if text == "" {
			continue
		}
		switch {
		case workspace != "" && taskWorkspace == workspace && len(scoped) < memoryItemsLimit:
			scoped = append(scoped, text)
		case taskWorkspace == "" && len(global) < memoryItemsLimit:
			global = append(global, text)
		}
	}
	material.OpenTasks = scoped
	if len(material.OpenTasks) < memoryItemsLimit {
		remaining := min(memoryItemsLimit-len(material.OpenTasks), len(global))
		material.OpenTasks = append(material.OpenTasks, global[:remaining]...)
	}
	return material
}

func (b ContextBuilder) workspace(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	normalized, err := filepath.Abs(value)
	if err != nil {
		// Invalid paths must not be treated as an unscoped task.
		return value
	}
	if b.IsDefaultWorkspace != nil && b.IsDefaultWorkspace(normalized) {
		return ""
	}
	return normalized
}

func capForGreeting(configured, limit int) int {
	if configured <= 0 || configured > limit {
		return limit
	}
	return configured
}

func limitText(value string, limit int) string {
	runes := []rune(strings.TrimSpace(value))
	if len(runes) > limit {
		return string(runes[:limit])
	}
	return string(runes)
}
