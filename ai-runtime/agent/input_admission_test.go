package agent

import (
	"encoding/json"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestStartRunSnapshotsInputBeforeQueuedExecution(t *testing.T) {
	m := NewSessionManager(WithRunLimits(1, 2))
	defer m.Close()
	_, started, release := newSupRuntime(t, m, "blocker", "reply", true)
	st, _, _ := newSupRuntime(t, m, "queued", "done", false)
	h, err := m.StartRun("blocker", RunRequest{Input: core.TextInput("block")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, started)
	input := core.TextInput("original")
	input.Content = append(input.Content, core.TextBlock("second"))
	queued, err := m.StartRun("queued", RunRequest{Input: input}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if queued.State() != RunQueued {
		t.Fatal(queued.State())
	}
	input.Content[0].Text = "changed"
	input.Metadata.Source = "other"
	close(release)
	waitHandle(t, h)
	waitHandle(t, queued)
	view := st.ActiveView()
	for _, msg := range view {
		if msg.Role != "user" {
			continue
		}
		var meta core.InputMetadata
		if err := json.Unmarshal(msg.Custom[core.InputMetadataKey], &meta); err != nil || msg.Content != "original\nsecond" || meta.Source != core.InputSourceUser {
			t.Fatalf("mutated input: %+v, metadata %+v, err %v", msg, meta, err)
		}
		return
	}
	t.Fatal("no user message")
}

func TestStartRunRejectsInvalidInputBeforeAdmission(t *testing.T) {
	m := NewSessionManager()
	defer m.Close()
	_, _, _ = newSupRuntime(t, m, "session", "reply", false)
	unsupported := core.TextInput("partial")
	unsupported.Content = append(unsupported.Content, core.ContentBlock{Type: "image"})
	incomplete := core.TextInput("scheduled")
	incomplete.Metadata.Source = session.InputSourceScheduled
	for _, input := range []core.AgentInput{unsupported, incomplete} {
		if _, err := m.StartRun("session", RunRequest{Input: input}, RunCallbacks{}); err == nil {
			t.Fatal("invalid input accepted")
		}
		if m.Get("session").Active() != nil {
			t.Fatal("invalid input reserved session")
		}
	}
}
