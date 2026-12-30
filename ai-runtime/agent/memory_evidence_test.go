package agent

import (
	"context"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

type evidenceCommitSpy struct {
	calls     int
	inputID   string
	grant     memory.RunGrant
	inputRole string
}

func (s *evidenceCommitSpy) CommitAdmittedInput(msgs []core.Message, inputID string, grant memory.RunGrant) ([]core.Message, bool, error) {
	s.calls++
	s.inputID = inputID
	s.grant = grant
	for _, msg := range msgs {
		if msg.MsgID == inputID {
			s.inputRole = msg.Role
		}
	}
	return msgs, true, nil
}

func TestSessionRunPassesExactInputAndGrantWithoutBlockingOnDroppedHint(t *testing.T) {
	authority, err := memory.NewAuthority("owner-run-test")
	if err != nil {
		t.Fatal(err)
	}
	grant := authority.IssueRunGrant("session-run-test", "incarnation-run-test", memory.EvidenceSourceACP, true)
	spy := &evidenceCommitSpy{}
	signals := make(chan memory.EvidenceSignal, 1)
	signals <- memory.EvidenceSignal{SessionID: "already-pending"}
	sessionStore := &fakeConversationStore{}
	s := newFakeStoreSession(sessionStore, nil, &captureProvider{})
	s.deps.EvidenceCommitter = spy
	s.deps.EvidenceSignals = signals

	done := make(chan error, 1)
	go func() {
		_, runErr := s.Run(withRunIdentity(context.Background(), "session-run-test", "run-1"), RunRequest{
			Input: core.TextInput("remember this statement"), MemoryGrant: grant,
		}, RunCallbacks{})
		done <- runErr
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Session.Run(): %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("evidence hint backpressure blocked the foreground run")
	}
	if spy.calls != 1 || spy.inputID == "" || spy.inputRole != "user" {
		t.Fatalf("evidence commit calls=%d inputID=%q role=%q, want one exact user input", spy.calls, spy.inputID, spy.inputRole)
	}
	if !authority.AllowsEvidence(spy.grant, "session-run-test") {
		t.Fatal("runtime changed or dropped the admitted run grant")
	}
	if got := <-signals; got.SessionID != "already-pending" {
		t.Fatalf("full notifier channel changed its queued hint: %+v", got)
	}
}
