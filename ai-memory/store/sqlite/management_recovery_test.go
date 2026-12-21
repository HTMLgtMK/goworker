package sqlite

import (
	"context"
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestCompleteExtractionCancelsRevokedEvidenceAndReleasesReservation(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	job := seedQueuedExtraction(t, store, "revoked-job", "revoked-session")
	if _, err := store.db.ExecContext(ctx, `INSERT INTO memory_revoked_evidence (owner_id, session_id, incarnation, message_id, head_offset, generation) VALUES (?, ?, ?, ?, ?, 1)`,
		string(store.ownerID), "revoked-session", "inc-revoked-session", "message-revoked-session", 10); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: job.ID, BatchID: "unused-batch", ResultValid: true,
	}); err != nil {
		t.Fatal(err)
	}
	cancelled, err := store.GetJob(ctx, job.ID)
	if err != nil || cancelled.Status != memory.JobCancelled || cancelled.ReasonCode != "evidence_revoked" || cancelled.UsageTokens != 10 {
		t.Fatalf("revoked extraction job = %+v, err=%v", cancelled, err)
	}
	progress, err := store.ExtractionProgress(ctx, "revoked-session", "inc-revoked-session")
	if err != nil || progress.ReservedBatchID != "" || progress.Generation != 2 {
		t.Fatalf("revoked extraction progress = %+v, err=%v", progress, err)
	}
}

func TestStatsWithoutBacklogHasNilOldestTime(t *testing.T) {
	store := newTransactionTestStore(t)
	stats, err := store.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.CategoryCounts == nil || stats.Backlog != 0 || stats.OpenConflicts != 0 || stats.FailedJobs != 0 || stats.UsageTokens != 0 || stats.OldestBacklog != nil {
		t.Fatalf("empty Stats() = %+v", stats)
	}
}

func TestScanConflictSupportsLegacyDecisionAndRejectsCorruptRefs(t *testing.T) {
	store := newTransactionTestStore(t)
	batch := seedT1CandidateBatch(t, store, 1)
	insertTestConflict(t, store, batch.candidateIDs[0], "legacy-resolution", "", 0, nil, "ambiguous")
	if _, err := store.db.Exec(`UPDATE memory_conflicts SET decision='apply', resolution='' WHERE owner_id=? AND conflict_id=?`, string(store.ownerID), "legacy-resolution"); err != nil {
		t.Fatal(err)
	}
	resolved, err := store.GetConflict(context.Background(), "legacy-resolution")
	if err != nil || resolved.Resolution != memory.ConflictAcceptCandidate {
		t.Fatalf("legacy decision mapping = %+v, err=%v", resolved, err)
	}
	if _, err := store.db.Exec(`UPDATE memory_conflicts SET source_refs_json='not-json' WHERE owner_id=? AND conflict_id=?`, string(store.ownerID), "legacy-resolution"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetConflict(context.Background(), "legacy-resolution"); err == nil {
		t.Fatal("corrupt source references were accepted")
	}
}

func TestResolveConflictRejectsMalformedInputs(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	batch := seedT1CandidateBatch(t, store, 1)
	insertTestConflict(t, store, batch.candidateIDs[0], "targetless", "", 0, nil, "ambiguous")
	for _, input := range []memory.ResolveConflictInput{
		{},
		{ConflictID: "targetless", ExpectedConflictRevision: 1, ExpectedTargetRevision: 1, Resolution: memory.ConflictDismiss},
		{ConflictID: "targetless", ExpectedConflictRevision: 1, Resolution: memory.ConflictAcceptCandidate},
		{ConflictID: "targetless", ExpectedConflictRevision: 1, Resolution: memory.ConflictResolution("unsupported")},
	} {
		if _, err := store.ResolveConflict(ctx, input); !errors.Is(err, memory.ErrInvalid) {
			t.Errorf("ResolveConflict(%+v) error = %v, want invalid", input, err)
		}
	}
	if _, err := store.ResolveConflict(ctx, memory.ResolveConflictInput{
		ConflictID: "targetless", ExpectedConflictRevision: 1, Resolution: memory.ConflictAcceptCandidate,
		Input: &memory.ManualInput{Key: "k", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: []byte(`"v"`)},
	}); err != nil {
		t.Fatalf("valid create resolution: %v", err)
	}
	if _, err := store.ListRevisions(ctx, "missing", 0, 10); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("missing revision item error = %v", err)
	}
}
