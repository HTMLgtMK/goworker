package agent

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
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
		handle, err := m.StartRun("session", req, RunCallbacks{})
		if err == nil || handle.RunID != "" {
			t.Fatalf("invalid submission accepted: %+v %v", handle, err)
		}
		if req.RequirePersistentJournal && !errors.Is(err, ErrRunJournalRequired) {
			t.Fatalf("unavailable journal: %v", err)
		}
		if len(m.pending) != 0 {
			t.Fatal("invalid submission leaked admission capacity")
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

// The externally initiated prompt must be the full validated projection, even
// after queueing and mutation of the original caller-owned content slice.
func TestStartRunPublishesFullValidatedInputAfterQueue(t *testing.T) {
	m := NewSessionManager(WithRunLimits(1, 2))
	defer m.Close()
	_, started, release := newSupRuntime(t, m, "blocker", "reply", true)
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	fx := newEventRunRuntime(t, m, &gatedProvider{replies: []string{"done"}})
	blocker, err := m.StartRun("blocker", RunRequest{Input: core.TextInput("block")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, started)
	// Use a prompt close to the Scheduler's maximum size.
	want := strings.Repeat("a", 32760) + "\nsecond"
	input := core.AgentInput{
		Metadata: core.InputMetadata{Source: "scheduled", SourceID: "schedule", RequestID: "occurrence"},
		Content:  []core.ContentBlock{core.TextBlock(strings.Repeat("a", 32760)), core.TextBlock("second")},
	}
	handle, err := m.StartRun(fx.sessionID, RunRequest{Input: input, PublishInputOnStart: true, RequirePersistentJournal: true}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	input.Content[0].Text = "mutated by caller"
	unblock.Do(func() { close(release) })
	waitHandle(t, blocker)
	waitHandle(t, handle)
	events, err := fx.journal.ReadEvents(0)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.RunID != handle.RunID || event.Type != session.EventRunStarted {
			continue
		}
		var payload struct {
			Input    string             `json:"input"`
			Metadata core.InputMetadata `json:"input_metadata"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.Input != want || payload.Metadata != input.Metadata {
			t.Fatalf("invalid validated input: length=%d metadata=%+v", len(payload.Input), payload.Metadata)
		}
		return
	}
	t.Fatal("missing run.started")
}
