package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"
)

func TestCompleteExtractionAcknowledgesSuccessfulEmptyResult(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	generation, err := store.MarkDirty(ctx, "session-a", "incarnation-a", "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	reservation := ExtractionReservation{
		JobID: "job-empty", SessionID: "session-a", Incarnation: "incarnation-a",
		Generation: generation,
		Evidence:   []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}
	if err := store.ReserveExtraction(ctx, reservation); err != nil {
		t.Fatalf("reserve empty extraction: %v", err)
	}
	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: "job-empty", BatchID: "batch-empty", ResultValid: true,
	}); err != nil {
		t.Fatalf("complete valid empty extraction: %v", err)
	}

	progress, err := store.ExtractionProgress(ctx, "session-a", "incarnation-a")
	if err != nil {
		t.Fatalf("read extraction progress: %v", err)
	}
	if len(progress.Acknowledged) != 1 || progress.Acknowledged[0] != reservation.Evidence[0] {
		t.Fatalf("acknowledged refs = %+v, want successful empty result's evidence", progress.Acknowledged)
	}
	assertJobStatus(t, store.db, "job-empty", "succeeded")
}

func TestCompleteExtractionRollsBackAfterPartialDatabaseCompletion(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	generation, err := store.MarkDirty(ctx, "session-a", "incarnation-a", "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	reservation := ExtractionReservation{
		JobID: "job-atomic", SessionID: "session-a", Incarnation: "incarnation-a",
		Generation: generation,
		Evidence:   []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}
	if err := store.ReserveExtraction(ctx, reservation); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	before := readProgressRow(t, store.db, "session-a", "incarnation-a")
	if _, err := store.db.Exec(`CREATE TRIGGER fail_extract_success BEFORE UPDATE OF status ON memory_jobs
		WHEN NEW.status = 'succeeded' BEGIN SELECT RAISE(ABORT, 'injected completion failure'); END`); err != nil {
		t.Fatalf("install completion failure trigger: %v", err)
	}

	err = store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: "job-atomic", BatchID: "batch-atomic", ResultValid: true,
		Candidates: []Candidate{{ID: "candidate-atomic"}},
	})
	if err == nil {
		t.Fatal("completion succeeded despite injected failure after partial writes")
	}
	after := readProgressRow(t, store.db, "session-a", "incarnation-a")
	if !bytes.Equal(before.acknowledged, after.acknowledged) || before.reservedBatchID != after.reservedBatchID || before.generation != after.generation {
		t.Fatalf("progress partially committed: before=%+v after=%+v", before, after)
	}
	var batches int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(store.ownerID), "batch-atomic").Scan(&batches); err != nil {
		t.Fatalf("count candidate batches: %v", err)
	}
	if batches != 0 {
		t.Fatalf("candidate batches after rollback = %d, want 0", batches)
	}
	assertJobStatus(t, store.db, "job-atomic", "running")
}

func TestCompleteExtractionRejectsChangedDirtyGeneration(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	reservedGeneration, err := store.MarkDirty(ctx, "session-a", "incarnation-a", "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark initial generation dirty: %v", err)
	}
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: "job-stale", SessionID: "session-a", Incarnation: "incarnation-a",
		Generation: reservedGeneration,
		Evidence:   []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	if _, err := store.MarkDirty(ctx, "session-a", "incarnation-a", "branch-a", 24, "committed"); err != nil {
		t.Fatalf("advance dirty generation: %v", err)
	}

	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: "job-stale", BatchID: "batch-stale", ResultValid: true,
		Candidates: []Candidate{{ID: "candidate-stale"}},
	}); err == nil {
		t.Fatal("stale extraction completion was accepted after dirty generation changed")
	}
	progress, err := store.ExtractionProgress(ctx, "session-a", "incarnation-a")
	if err != nil {
		t.Fatalf("read extraction progress: %v", err)
	}
	if len(progress.Acknowledged) != 0 {
		t.Fatalf("stale completion acknowledged evidence: %+v", progress.Acknowledged)
	}
	assertJobStatus(t, store.db, "job-stale", "running")
}

func TestReserveExtractionRejectsCancelledContext(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: "job-cancelled", SessionID: "session-a", Incarnation: "incarnation-a",
		Evidence: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("reserve with cancelled context error = %v, want context.Canceled", err)
	}
	var jobs int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND job_id = ?`, string(store.ownerID), "job-cancelled").Scan(&jobs); err != nil {
		t.Fatalf("count cancelled reservation jobs: %v", err)
	}
	if jobs != 0 {
		t.Fatalf("jobs after cancelled reservation = %d, want 0", jobs)
	}
}

type extractionProgressRow struct {
	acknowledged    []byte
	reservedBatchID string
	generation      int64
}

func readProgressRow(t *testing.T, db *sql.DB, sessionID, incarnation string) extractionProgressRow {
	t.Helper()
	var row extractionProgressRow
	if err := db.QueryRow(`SELECT acknowledged_refs_json, reserved_batch_id, generation
		FROM memory_extraction_progress WHERE owner_id = 'owner-a' AND session_id = ? AND incarnation = ?`,
		sessionID, incarnation).Scan(&row.acknowledged, &row.reservedBatchID, &row.generation); err != nil {
		t.Fatalf("read raw extraction progress row: %v", err)
	}
	return row
}

func assertJobStatus(t *testing.T, db *sql.DB, jobID, want string) {
	t.Helper()
	var got string
	if err := db.QueryRow(`SELECT status FROM memory_jobs WHERE owner_id = 'owner-a' AND job_id = ?`, jobID).Scan(&got); err != nil {
		t.Fatalf("read job status: %v", err)
	}
	if got != want {
		t.Fatalf("job status = %q, want %q", got, want)
	}
}
