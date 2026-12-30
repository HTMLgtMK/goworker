package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestCompleteExtractionRejectsInvalidRequest(t *testing.T) {
	store := newTransactionTestStore(t)
	for _, tc := range []struct {
		name       string
		completion ExtractionCompletion
	}{
		{name: "invalid result", completion: ExtractionCompletion{JobID: "job", BatchID: "batch"}},
		{name: "missing job", completion: ExtractionCompletion{BatchID: "batch", ResultValid: true}},
		{name: "missing batch", completion: ExtractionCompletion{JobID: "job", ResultValid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := store.CompleteExtraction(context.Background(), tc.completion); err == nil {
				t.Fatal("CompleteExtraction() accepted an invalid request")
			}
		})
	}
}

func TestQueueExtractionPersistsSnapshotAndDeduplicates(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	generation, err := store.MarkDirty(ctx, "session-queued", "incarnation-queued", "branch-queued", 24, "explicit")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	queue := ExtractionQueue{
		JobID: "extract-queued", SessionID: "session-queued", Incarnation: "incarnation-queued",
		Generation: generation, Evidence: []EvidenceRef{{MessageID: "message-queued", HeadOffset: 24}},
		MaxAttempts: 2, MaxQueued: 1,
	}
	if err := store.QueueExtraction(ctx, queue); err != nil {
		t.Fatalf("queue extraction: %v", err)
	}
	if err := store.QueueExtraction(ctx, queue); err != nil {
		t.Fatalf("deduplicate queued extraction: %v", err)
	}
	secondGeneration, err := store.MarkDirty(ctx, "session-queued-2", "incarnation-queued-2", "branch-queued-2", 30, "explicit")
	if err != nil {
		t.Fatalf("mark second session dirty: %v", err)
	}
	if err := store.QueueExtraction(ctx, ExtractionQueue{
		JobID: "extract-queued-2", SessionID: "session-queued-2", Incarnation: "incarnation-queued-2",
		Generation: secondGeneration, Evidence: []EvidenceRef{{MessageID: "message-queued-2", HeadOffset: 30}},
		MaxAttempts: 2, MaxQueued: 1,
	}); !errors.Is(err, ErrExtractionQueueFull) {
		t.Fatalf("queue over capacity error = %v; want ErrExtractionQueueFull", err)
	}
	job, err := store.GetJob(ctx, queue.JobID)
	if err != nil {
		t.Fatalf("read queued job: %v", err)
	}
	if job.Kind != memory.JobExtract || job.Status != memory.JobQueued || job.Attempts != 0 {
		t.Fatalf("queued job = %+v; want extract/queued/0", job)
	}
	progress, err := store.ExtractionProgress(ctx, queue.SessionID, queue.Incarnation)
	if err != nil || progress.ReservedBatchID != queue.JobID {
		t.Fatalf("queued extraction reservation = %+v, %v; want %q", progress, err, queue.JobID)
	}
	jobs, err := store.RecoverableExtractions(ctx, time.Now())
	if err != nil || len(jobs) != 1 || jobs[0].JobID != queue.JobID || jobs[0].Evidence[0].MessageID != "message-queued" {
		t.Fatalf("recoverable queued jobs = %+v, %v", jobs, err)
	}
}

func TestCompleteExtractionAcknowledgesSuccessfulEmptyResult(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	generation, err := store.MarkDirty(ctx, "session-a", "incarnation-a", "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	reservation := ExtractionReservation{
		JobID: "job-empty", SessionID: "session-a", Incarnation: "incarnation-a",
		Generation: generation, MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
		Evidence: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}
	if err := store.ReserveExtraction(ctx, reservation, time.Now()); err != nil {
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

func TestCompleteExtractionHandsReservationToRecoverableConsolidation(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	generation, err := store.MarkDirty(ctx, "session-handoff", "incarnation-handoff", "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark dirty: %v", err)
	}
	reservation := ExtractionReservation{
		JobID: "extract-handoff", SessionID: "session-handoff", Incarnation: "incarnation-handoff",
		Generation: generation, Evidence: []EvidenceRef{{MessageID: "original-1", HeadOffset: 12}},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}
	if err := store.ReserveExtraction(ctx, reservation, time.Now()); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: reservation.JobID, BatchID: "candidate-handoff", ResultValid: true,
		Candidates: []Candidate{{ID: "candidate-handoff-1", Payload: []byte(`{"field":"response_language"}`)}},
	}); err != nil {
		t.Fatalf("complete extraction: %v", err)
	}

	progress, err := store.ExtractionProgress(ctx, reservation.SessionID, reservation.Incarnation)
	if err != nil {
		t.Fatalf("read progress: %v", err)
	}
	if len(progress.Acknowledged) != 0 || progress.ReservedBatchID != "candidate-handoff" {
		t.Fatalf("progress = %+v, want unacknowledged evidence reserved by candidate batch", progress)
	}
	assertJobStatus(t, store.db, reservation.JobID, "succeeded")
	var jobID, kind, status, snapshot string
	if err := store.db.QueryRow(`SELECT job_id, kind, status, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND kind = 'consolidate'`, string(store.ownerID)).Scan(&jobID, &kind, &status, &snapshot); err != nil {
		t.Fatalf("read consolidation job: %v", err)
	}
	var jobCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND kind = 'consolidate' AND json_extract(evidence_snapshot_json, '$.batch_id') = ?`, string(store.ownerID), "candidate-handoff").Scan(&jobCount); err != nil {
		t.Fatalf("count consolidation jobs for batch: %v", err)
	}
	if jobCount != 1 {
		t.Fatalf("consolidation jobs for candidate batch = %d, want exactly 1", jobCount)
	}
	if jobID == reservation.JobID || jobID == "candidate-handoff" || kind != "consolidate" || status != "queued" || !bytes.Contains([]byte(snapshot), []byte("candidate-handoff")) {
		t.Fatalf("consolidation job = (%q, %q, %q, %s), want distinct queued batch-bound job", jobID, kind, status, snapshot)
	}
	recoverable, err := store.RecoverableConsolidations(ctx, time.Now())
	if err != nil {
		t.Fatalf("recover consolidation jobs: %v", err)
	}
	if len(recoverable) != 1 || recoverable[0].JobID != jobID || recoverable[0].BatchID != "candidate-handoff" {
		t.Fatalf("recoverable consolidation jobs = %+v, want the queued batch-bound job", recoverable)
	}
	attempt, err := store.StartConsolidation(ctx, jobID, 2, 100, 10, time.Now())
	if err != nil {
		t.Fatalf("start consolidation attempt: %v", err)
	}
	if attempt != 1 {
		t.Fatalf("consolidation attempt = %d, want 1", attempt)
	}
	lineage := []ConsolidationSourceRef{{SessionID: reservation.SessionID, Incarnation: reservation.Incarnation, MessageID: "original-1", HeadOffset: 12}}
	if err := store.RecordConsolidationInputLineage(ctx, jobID, lineage); err != nil {
		t.Fatalf("record consolidation provider lineage: %v", err)
	}
	var stored []ConsolidationSourceRef
	if err := store.db.QueryRow(`SELECT provider_input_lineage_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(store.ownerID), "candidate-handoff").Scan(&snapshot); err != nil {
		t.Fatalf("read persisted provider lineage: %v", err)
	}
	if err := json.Unmarshal([]byte(snapshot), &stored); err != nil || !reflect.DeepEqual(stored, lineage) {
		t.Fatalf("persisted provider lineage = %+v, error %v; want %+v", stored, err, lineage)
	}
}

func TestCompleteExtractionRejectsInvalidProviderInputLineage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input []EvidenceRef
	}{
		{name: "outside pinned originals", input: []EvidenceRef{{MessageID: "outside", HeadOffset: 36}}},
		{name: "duplicate original", input: []EvidenceRef{{MessageID: "original-a", HeadOffset: 12}, {MessageID: "original-a", HeadOffset: 12}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTransactionTestStore(t)
			ctx := context.Background()
			generation, err := store.MarkDirty(ctx, "session-lineage", "incarnation-lineage", "branch-a", 24, "committed")
			if err != nil {
				t.Fatalf("MarkDirty(): %v", err)
			}
			reservation := ExtractionReservation{
				JobID: "extract-lineage", SessionID: "session-lineage", Incarnation: "incarnation-lineage",
				Generation: generation, MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
				Evidence: []EvidenceRef{{MessageID: "original-a", HeadOffset: 12}, {MessageID: "original-b", HeadOffset: 24}},
			}
			if err := store.ReserveExtraction(ctx, reservation, time.Now()); err != nil {
				t.Fatalf("ReserveExtraction(): %v", err)
			}
			err = store.CompleteExtraction(ctx, ExtractionCompletion{
				JobID: reservation.JobID, BatchID: "batch-lineage", ResultValid: true,
				Candidates: []Candidate{{ID: "candidate-lineage"}}, ProviderInput: tc.input,
			})
			if !errors.Is(err, memory.ErrInvalid) {
				t.Fatalf("CompleteExtraction() error = %v; want memory.ErrInvalid", err)
			}
			progress, err := store.ExtractionProgress(ctx, reservation.SessionID, reservation.Incarnation)
			if err != nil {
				t.Fatalf("ExtractionProgress(): %v", err)
			}
			if progress.ReservedBatchID != reservation.JobID || len(progress.Acknowledged) != 0 {
				t.Fatalf("progress after invalid lineage = %+v; want extraction reservation retained without acknowledgement", progress)
			}
			var batches int
			if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(store.ownerID), "batch-lineage").Scan(&batches); err != nil {
				t.Fatalf("count candidate batches: %v", err)
			}
			if batches != 0 {
				t.Fatalf("candidate batches = %d; want no persisted batch", batches)
			}
		})
	}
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
		Generation: generation, MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
		Evidence: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}
	if err := store.ReserveExtraction(ctx, reservation, time.Now()); err != nil {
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
		Generation: reservedGeneration, MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
		Evidence: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}, time.Now()); err != nil {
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

func TestReserveExtractionRejectsInvalidAndStaleRequests(t *testing.T) {
	t.Run("missing evidence identity", func(t *testing.T) {
		store := newTransactionTestStore(t)
		if err := store.ReserveExtraction(context.Background(), ExtractionReservation{JobID: "job", SessionID: "session", Incarnation: "inc"}, time.Now()); err == nil {
			t.Fatal("ReserveExtraction() accepted an empty evidence set")
		}
	})

	t.Run("budget exceeds quota", func(t *testing.T) {
		store := newTransactionTestStore(t)
		reservation := reserveTestExtraction(t, store, "job-budget-invalid", "session-budget-invalid", 5, 6)
		if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); !errors.Is(err, ErrDailyQuotaExceeded) {
			t.Fatalf("ReserveExtraction() error = %v, want ErrDailyQuotaExceeded", err)
		}
	})

	t.Run("generation changed", func(t *testing.T) {
		store := newTransactionTestStore(t)
		reservation := reserveTestExtraction(t, store, "job-stale-generation", "session-stale-generation", 100, 10)
		if _, err := store.MarkDirty(context.Background(), reservation.SessionID, reservation.Incarnation, "branch-a", 24, "committed"); err != nil {
			t.Fatalf("advance generation: %v", err)
		}
		if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); err == nil {
			t.Fatal("ReserveExtraction() accepted a stale generation")
		}
	})

	t.Run("conflicting active reservation", func(t *testing.T) {
		store := newTransactionTestStore(t)
		first := reserveTestExtraction(t, store, "job-active-a", "session-active", 100, 10)
		if err := store.ReserveExtraction(context.Background(), first, time.Now()); err != nil {
			t.Fatalf("reserve first job: %v", err)
		}
		second := reserveTestExtraction(t, store, "job-active-b", "session-active", 100, 10)
		if err := store.ReserveExtraction(context.Background(), second, time.Now()); err == nil {
			t.Fatal("ReserveExtraction() accepted a second active job for the same session")
		}
	})

	t.Run("changed evidence snapshot", func(t *testing.T) {
		store := newTransactionTestStore(t)
		reservation := reserveTestExtraction(t, store, "job-changed-evidence", "session-changed-evidence", 100, 10)
		now := time.Now().UTC().Truncate(time.Second)
		if err := store.ReserveExtraction(context.Background(), reservation, now); err != nil {
			t.Fatalf("reserve first attempt: %v", err)
		}
		retryAt := now.Add(-time.Second)
		if err := store.FailExtraction(context.Background(), reservation.JobID, "provider_error", reservation.MaxAttempts, now, retryAt); err != nil {
			t.Fatalf("fail first attempt: %v", err)
		}
		reservation.Evidence = append([]EvidenceRef(nil), reservation.Evidence...)
		reservation.Evidence[0].MessageID = "different-message"
		if err := store.ReserveExtraction(context.Background(), reservation, now); err == nil {
			t.Fatal("ReserveExtraction() accepted changed evidence for an existing job")
		}
	})
}

func TestFailExtractionRejectsMissingRunningJob(t *testing.T) {
	store := newTransactionTestStore(t)
	if err := store.FailExtraction(context.Background(), "missing-job", "provider_error", 1, time.Now(), time.Now()); err == nil {
		t.Fatal("FailExtraction() succeeded without a running job")
	}
}

func TestReserveExtractionRejectsCancelledContext(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: "job-cancelled", SessionID: "session-a", Incarnation: "incarnation-a",
		Evidence: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}, time.Now()); !errors.Is(err, context.Canceled) {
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

func reserveTestExtraction(t *testing.T, store *Store, jobID, sessionID string, quota, budget int) ExtractionReservation {
	t.Helper()
	generation, err := store.MarkDirty(context.Background(), sessionID, "incarnation-"+sessionID, "branch-a", 12, "committed")
	if err != nil {
		t.Fatalf("mark %s dirty: %v", sessionID, err)
	}
	return ExtractionReservation{
		JobID: jobID, SessionID: sessionID, Incarnation: "incarnation-" + sessionID,
		Generation: generation, Evidence: []EvidenceRef{{MessageID: "message-" + sessionID, HeadOffset: 12}},
		MaxAttempts: 3, DailyQuota: quota, BudgetTokens: budget,
	}
}

func TestReserveExtractionRejectsExhaustedQuota(t *testing.T) {
	store := newTransactionTestStore(t)
	reservation := reserveTestExtraction(t, store, "job-zero-budget", "session-zero-budget", 0, 1)
	if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); !errors.Is(err, ErrDailyQuotaExceeded) {
		t.Fatalf("zero-quota reservation error = %v, want quota exceeded", err)
	}
	var jobs int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND job_id = ?`,
		string(store.ownerID), reservation.JobID).Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobs != 0 {
		t.Fatalf("jobs created with exhausted quota = %d, want 0", jobs)
	}
}

func TestDailyBudgetReservationsPreventConcurrentOverspend(t *testing.T) {
	store := newTransactionTestStore(t)
	reservations := []ExtractionReservation{
		reserveTestExtraction(t, store, "job-budget-a", "session-budget-a", 10, 6),
		reserveTestExtraction(t, store, "job-budget-b", "session-budget-b", 10, 6),
	}
	start := make(chan struct{})
	results := make(chan error, len(reservations))
	for _, reservation := range reservations {
		go func(reservation ExtractionReservation) {
			<-start
			results <- store.ReserveExtraction(context.Background(), reservation, time.Now())
		}(reservation)
	}
	close(start)
	var admitted, denied int
	for range reservations {
		err := <-results
		switch {
		case err == nil:
			admitted++
		case errors.Is(err, ErrDailyQuotaExceeded):
			denied++
		default:
			t.Fatalf("reservation error = %v", err)
		}
	}
	if admitted != 1 || denied != 1 {
		t.Fatalf("admitted=%d denied=%d, want one of each", admitted, denied)
	}
}

func TestSuccessfulExtractionChargesFixedReservation(t *testing.T) {
	store := newTransactionTestStore(t)
	reservation := reserveTestExtraction(t, store, "job-settled", "session-settled", 10, 7)
	if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	activeReserved, activeUsage, err := store.ExtractionBudget(context.Background(), reservation.JobID)
	if err != nil {
		t.Fatalf("read active extraction budget: %v", err)
	}
	if activeReserved != 7 || activeUsage != 0 {
		t.Fatalf("active budget = (%d, %d), want (7, 0)", activeReserved, activeUsage)
	}
	if err := store.CompleteExtraction(context.Background(), ExtractionCompletion{
		JobID: reservation.JobID, BatchID: "batch-settled", ResultValid: true,
	}); err != nil {
		t.Fatalf("complete extraction: %v", err)
	}
	var status string
	var charged int
	if err := store.db.QueryRow(`SELECT status, reserved_tokens FROM memory_job_attempts WHERE owner_id = ? AND job_id = ? AND attempt_no = 1`,
		string(store.ownerID), reservation.JobID).Scan(&status, &charged); err != nil {
		t.Fatalf("read settled attempt: %v", err)
	}
	if status != "charged" || charged != 7 {
		t.Fatalf("settled attempt = (%q, %d), want (charged, 7)", status, charged)
	}
	reservedAfter, usageAfter, err := store.ExtractionBudget(context.Background(), reservation.JobID)
	if err != nil {
		t.Fatalf("read settled job budget: %v", err)
	}
	if reservedAfter != 0 || usageAfter != 7 {
		t.Fatalf("settled job budget = (%d, %d), want (0, 7)", reservedAfter, usageAfter)
	}
}

func TestRecoveryTerminalizesCrashOnFinalAttempt(t *testing.T) {
	store := newTransactionTestStore(t)
	reservation := reserveTestExtraction(t, store, "job-final-crash", "session-final-crash", 10, 6)
	reservation.MaxAttempts = 1
	if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); err != nil {
		t.Fatalf("reserve final attempt: %v", err)
	}
	jobs, err := store.RecoverableExtractions(context.Background(), time.Now())
	if err != nil {
		t.Fatalf("recover interrupted final attempt: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Status != "failed" || jobs[0].Attempts != 1 || jobs[0].MaxAttempts != 1 {
		t.Fatalf("recovered final attempt = %+v, want terminal failed state", jobs)
	}
	reserved, charged, err := store.ExtractionBudget(context.Background(), reservation.JobID)
	if err != nil {
		t.Fatalf("read final-attempt budget: %v", err)
	}
	if reserved != 0 || charged != 6 {
		t.Fatalf("final-attempt budget = (%d, %d), want (0, 6)", reserved, charged)
	}
}

func TestRecoveryChargesInterruptedAttemptOnItsUTCDate(t *testing.T) {
	store := newTransactionTestStore(t)
	reservation := reserveTestExtraction(t, store, "job-restart", "session-restart", 10, 6)
	if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	priorDay := time.Now().UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour).Unix()
	if _, err := store.db.Exec(`UPDATE memory_job_attempts SET budget_day = ? WHERE owner_id = ? AND job_id = ? AND attempt_no = 1`,
		priorDay, string(store.ownerID), reservation.JobID); err != nil {
		t.Fatalf("simulate previous-day attempt: %v", err)
	}
	jobs, err := store.RecoverableExtractions(context.Background(), time.Now())
	if err != nil {
		t.Fatalf("recover interrupted extraction: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Status != "retry_wait" || jobs[0].Attempts != 1 {
		t.Fatalf("recovered jobs = %+v, want one charged retry_wait attempt", jobs)
	}
	progress, err := store.ExtractionProgress(context.Background(), reservation.SessionID, reservation.Incarnation)
	if err != nil {
		t.Fatalf("read recovered progress: %v", err)
	}
	if progress.ReservedBatchID != "" {
		t.Fatalf("recovered reservation = %q, want released", progress.ReservedBatchID)
	}
	reserved, charged, err := store.ExtractionBudget(context.Background(), reservation.JobID)
	if err != nil {
		t.Fatalf("read recovered job budget: %v", err)
	}
	if reserved != 0 || charged != 6 {
		t.Fatalf("recovered job budget = (%d, %d), want (0, 6)", reserved, charged)
	}
	if err := store.ReserveExtraction(context.Background(), reservation, time.Now()); err != nil {
		t.Fatalf("reserve retry on current UTC day: %v", err)
	}
	second := reserveTestExtraction(t, store, "job-after-restart", "session-after-restart", 10, 5)
	if err := store.ReserveExtraction(context.Background(), second, time.Now()); !errors.Is(err, ErrDailyQuotaExceeded) {
		t.Fatalf("current-day reservation error = %v, want quota exceeded", err)
	}
	var priorDayCharge, currentDayCharge int
	if err := store.db.QueryRow(`SELECT SUM(reserved_tokens) FROM memory_job_attempts WHERE owner_id = ? AND budget_day = ?`,
		string(store.ownerID), priorDay).Scan(&priorDayCharge); err != nil {
		t.Fatalf("read prior-day charge: %v", err)
	}
	currentDay := time.Now().UTC().Truncate(24 * time.Hour).Unix()
	if err := store.db.QueryRow(`SELECT SUM(reserved_tokens) FROM memory_job_attempts WHERE owner_id = ? AND budget_day = ?`,
		string(store.ownerID), currentDay).Scan(&currentDayCharge); err != nil {
		t.Fatalf("read current-day charge: %v", err)
	}
	if priorDayCharge != 6 || currentDayCharge != 6 {
		t.Fatalf("prior/current day charges = %d/%d, want 6/6", priorDayCharge, currentDayCharge)
	}
}

func TestExtractionOperationsRejectConsolidationJobIDCollision(t *testing.T) {
	store := newTransactionTestStore(t)
	batch := seedT1CandidateBatch(t, store, 1)
	ctx := context.Background()
	if _, err := store.StartConsolidation(ctx, newConsolidationJobID(batch.batchID), 2, 100, 10, time.Now()); err != nil {
		t.Fatalf("start T2 job: %v", err)
	}
	jobID := newConsolidationJobID(batch.batchID)

	generation, err := store.MarkDirty(ctx, "other-session", "other-incarnation", "branch", 12, "committed")
	if err != nil {
		t.Fatalf("mark extraction session dirty: %v", err)
	}
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: jobID, SessionID: "other-session", Incarnation: "other-incarnation", Generation: generation,
		Evidence:    []EvidenceRef{{MessageID: "other-message", HeadOffset: 12}},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}, time.Now()); err == nil {
		t.Fatal("ReserveExtraction() accepted a consolidation job ID")
	}
	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: jobID, BatchID: "other-batch", ResultValid: true, Candidates: []Candidate{{ID: "other-candidate"}},
	}); err == nil {
		t.Fatal("CompleteExtraction() accepted a consolidation job ID")
	}
	if err := store.FailExtraction(ctx, jobID, "provider_error", 2, time.Now(), time.Now()); err == nil {
		t.Fatal("FailExtraction() accepted a consolidation job ID")
	}
	assertJobStatus(t, store.db, jobID, "running")
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
	progress, err := store.ExtractionProgress(ctx, "other-session", "other-incarnation")
	if err != nil {
		t.Fatalf("read collision session progress: %v", err)
	}
	if progress.ReservedBatchID != "" {
		t.Fatalf("collision session reservation = %q; want empty", progress.ReservedBatchID)
	}
}

func TestReserveExtractionChecksRetryDeadlineBeforeChangedAttemptLimit(t *testing.T) {
	store := newTransactionTestStore(t)
	reservation := reserveTestExtraction(t, store, "job-changed-limit", "session-changed-limit", 100, 10)
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.ReserveExtraction(context.Background(), reservation, now); err != nil {
		t.Fatalf("reserve first attempt: %v", err)
	}
	retryAt := now.Add(time.Minute)
	if err := store.FailExtraction(context.Background(), reservation.JobID, "provider_error", reservation.MaxAttempts, now, retryAt); err != nil {
		t.Fatalf("fail first attempt: %v", err)
	}

	changed := reservation
	changed.MaxAttempts++
	if err := store.ReserveExtraction(context.Background(), changed, now); !errors.Is(err, ErrRetryNotDue) {
		t.Fatalf("reserve before retry deadline with changed attempt limit error = %v, want ErrRetryNotDue", err)
	}
}
