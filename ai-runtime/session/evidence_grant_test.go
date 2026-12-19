package session

import (
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
)

func TestCommitAdmittedInputMarksOnlyExactNewUserOriginal(t *testing.T) {
	store, err := Open(t.TempDir() + "/session_evidencegrant")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	incarnation, err := store.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	authority, err := memory.NewAuthority("owner-evidence-test")
	if err != nil {
		t.Fatal(err)
	}
	grant := authority.IssueRunGrant(store.SessionID(), incarnation, memory.EvidenceSourceACP, true)
	msgs := []core.Message{
		{Role: "user", Content: "input", MsgID: "input-original"},
		{Role: "assistant", Content: "answer", MsgID: "answer-original"},
		{Role: "user", Content: "later input", MsgID: "later-original"},
	}
	committed, eligible, err := store.CommitAdmittedInput(msgs, "input-original", authority, grant)
	if err != nil {
		t.Fatal(err)
	}
	if !eligible || len(committed) != len(msgs) {
		t.Fatalf("CommitAdmittedInput() = (%d messages, eligible=%t), want all committed and eligible", len(committed), eligible)
	}
	for _, rec := range store.recs {
		if rec.Kind != kindMsg || rec.Msg == nil || rec.Msg.CloneOf != "" {
			continue
		}
		wantEvidence := rec.Msg.ID == "input-original"
		if got := rec.Evidence != nil && rec.Evidence.Eligible; got != wantEvidence {
			t.Fatalf("original %q eligible=%t, want %t", rec.Msg.ID, got, wantEvidence)
		}
	}
}

func TestEvidenceIncarnationPersistsAcrossStoreReopen(t *testing.T) {
	dir := t.TempDir() + "/session_evidenceincarnation"
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	second, err := reopened.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if first == "" || second != first {
		t.Fatalf("incarnation after reopen = %q, want %q", second, first)
	}
}
