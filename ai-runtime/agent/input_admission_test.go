package agent

import (
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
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
		if msg.InputMetadata == nil || msg.Content != "original\nsecond" || msg.InputMetadata.Source != core.InputSourceUser || msg.Custom != nil {
			t.Fatalf("mutated input: %+v, metadata %+v", msg, msg.InputMetadata)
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
	for _, req := range []RunRequest{
		{Input: unsupported},
		{Input: core.TextInput("durable"), RequirePersistentJournal: true},
	} {
		if _, err := m.StartRun("session", req, RunCallbacks{}); err == nil {
			t.Fatal("invalid submission accepted")
		}
		if m.Get("session").Active() != nil {
			t.Fatal("invalid submission reserved session")
		}
	}
	h, err := m.StartRun("session", RunRequest{Input: core.TextInput("valid")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	waitHandle(t, h)
}
