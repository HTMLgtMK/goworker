package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

// A missing persistence prerequisite is not a busy Run: even if the gate
// never becomes available, no reader should wait for a nonexistent snapshot.
func TestAcquireHistoryBoundaryUnavailableDoesNotWaitForGate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		session *Session
	}{
		{"unbound", nil},
		{"memory-only", NewSession(SessionDeps{})},
		{"no-journal", NewSession(SessionDeps{Store: &fakeConversationStore{}})},
		{"no-store", NewSession(SessionDeps{RunEvents: &stubEventJournal{}})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := NewSessionRuntime("s", tc.session)
			release, err := rt.AcquireRun(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			boundary, end, err := rt.AcquireHistoryBoundary(ctx)
			if !errors.Is(err, ErrHistoryBoundaryUnavailable) || end != nil || boundary.View != nil {
				t.Fatalf("missing boundary: %+v, release=%v, err=%v", boundary, end != nil, err)
			}
		})
	}
}

func TestAcquireHistoryBoundarySuccessAlwaysReturnsRelease(t *testing.T) {
	store := &fakeConversationStore{view: []core.Message{{Role: "user", Content: "prior"}}}
	rt := NewSessionRuntime("s", NewSession(SessionDeps{Store: store, RunEvents: &stubEventJournal{}}))
	// A not-yet-created hub is not a missing capability. Idle reads retain gate.
	idle, release, err := rt.AcquireHistoryBoundary(t.Context())
	if err != nil || release == nil || idle.View != nil {
		t.Fatalf("idle boundary=%+v, release=%v, err=%v", idle, release != nil, err)
	}
	release()
	hub, err := rt.EnsureHub()
	if err != nil || hub == nil {
		t.Fatalf("hub: %v %v", hub, err)
	}
	defer rt.CloseEvents()
	runRelease, err := rt.AcquireRun(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	endHistory := rt.beginHistoryBoundary(hub)
	active, release, err := rt.AcquireHistoryBoundary(t.Context())
	if err != nil || release == nil || active.View == nil {
		endHistory()
		runRelease()
		t.Fatalf("active boundary=%+v, release=%v, err=%v", active, release != nil, err)
	}
	if got := active.View(); len(got) != 1 || got[0].Content != "prior" {
		t.Errorf("active history: %+v", got)
	}
	release()
	// The reader's no-op release must not give up the Run's ownership.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	unexpected, err := rt.AcquireRun(ctx)
	cancel()
	if unexpected != nil {
		unexpected()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Run gate unexpectedly released: %v", err)
	}
	endHistory()
	runRelease()
	_, release, err = rt.AcquireHistoryBoundary(t.Context())
	if err != nil || release == nil {
		t.Fatalf("reacquire: %v", err)
	}
	release()
}
