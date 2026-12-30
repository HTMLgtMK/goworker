package session

import (
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

func TestAdmissionModePauseDoesNotRevokeQueuedGrantOrBackfillPausedRun(t *testing.T) {
	store, err := Open(t.TempDir() + "/session_admissionmode")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	authority, err := memory.NewAuthority("owner-admission-test")
	if err != nil {
		t.Fatal(err)
	}
	incarnation, err := store.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	enabled := true
	queuedGrant := authority.IssueRunGrant(store.SessionID(), incarnation, memory.EvidenceSourceACP, enabled)
	enabled = false
	if _, eligible, err := store.CommitAdmittedInput([]core.Message{{Role: "user", Content: "queued while enabled", MsgID: "eligible-before-pause"}}, "eligible-before-pause", authority, queuedGrant); err != nil || !eligible {
		t.Fatalf("eligible queued run commit = eligible %t, err %v", eligible, err)
	}
	pausedGrant := authority.IssueRunGrant(store.SessionID(), incarnation, memory.EvidenceSourceACP, enabled)
	if _, eligible, err := store.CommitAdmittedInput([]core.Message{{Role: "user", Content: "admitted while paused", MsgID: "ineligible-during-pause"}}, "ineligible-during-pause", authority, pausedGrant); err != nil || eligible {
		t.Fatalf("paused run commit = eligible %t, err %v", eligible, err)
	}
	enabled = true
	reenabledGrant := authority.IssueRunGrant(store.SessionID(), incarnation, memory.EvidenceSourceACP, enabled)
	if _, eligible, err := store.CommitAdmittedInput([]core.Message{{Role: "user", Content: "admitted after re-enable", MsgID: "eligible-after-enable"}}, "eligible-after-enable", authority, reenabledGrant); err != nil || !eligible {
		t.Fatalf("re-enabled run commit = eligible %t, err %v", eligible, err)
	}
	for _, rec := range store.recs {
		if rec.Kind != kindMsg || rec.Msg == nil || rec.Msg.CloneOf != "" {
			continue
		}
		expected := rec.Msg.ID != "ineligible-during-pause"
		if got := rec.Evidence != nil && rec.Evidence.Eligible; got != expected {
			t.Fatalf("original %q eligible=%t, want %t", rec.Msg.ID, got, expected)
		}
	}
}
