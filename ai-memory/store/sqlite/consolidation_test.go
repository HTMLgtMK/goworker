package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func allowConsolidationFence(_ context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
	if source.BatchID == "" {
		return errors.New("consolidation fence received empty batch ID")
	}
	return finish(ConsolidationSourceCurrent)
}

func TestApplyConsolidationPersistsEveryCandidateDisposition(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 2)
	ctx := context.Background()
	decisions := []ConsolidationDecision{
		{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop},
		{CandidateID: batch.candidateIDs[1], Operation: ConsolidationDeferConflict, ReasonCode: ConsolidationReason("ambiguous")},
	}

	if _, err := store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID, Decisions: decisions,
	}, allowConsolidationFence); err != nil {
		t.Fatalf("ApplyConsolidation(): %v", err)
	}

	for i, want := range []string{"noop", "deferred"} {
		var got string
		if err := store.db.QueryRow(`SELECT disposition FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`,
			string(store.ownerID), batch.candidateIDs[i]).Scan(&got); err != nil {
			t.Fatalf("read candidate disposition %q: %v", batch.candidateIDs[i], err)
		}
		if got != want {
			t.Errorf("candidate %q disposition = %q, want %q", batch.candidateIDs[i], got, want)
		}
	}
	assertJobStatus(t, store.db, batch.extractJobID, "succeeded")
	assertJobStatus(t, store.db, batch.jobID, "succeeded")
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after T2: %v", err)
	}
	wantEvidence := []EvidenceRef{
		{MessageID: "message-consolidation-1", HeadOffset: 12},
		{MessageID: "message-consolidation-2", HeadOffset: 24},
	}
	if progress.ReservedBatchID != "" || !reflect.DeepEqual(progress.Acknowledged, wantEvidence) {
		t.Fatalf("progress after T2 = %+v, want acknowledged originals and released batch reservation", progress)
	}
}

func TestApplyConsolidationStaleRevisionDoesNotPartiallyCommit(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 2)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	if _, err := store.Update(ctx, memory.UpdateInput{
		ItemID: item.ID, ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key: item.Key, Category: item.Category, Scope: item.Scope,
			Value: json.RawMessage(`"fr"`),
		},
	}); err != nil {
		t.Fatalf("advance target revision: %v", err)
	}

	_, err = store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{
			{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop},
			{CandidateID: batch.candidateIDs[1], Operation: ConsolidationUpdate, TargetID: item.ID, ExpectedRevision: memory.Revision(item.Revision)},
		},
	}, allowConsolidationFence)
	if !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("ApplyConsolidation() error = %v, want memory.ErrConflict", err)
	}

	for _, candidateID := range batch.candidateIDs {
		var gotDisposition string
		if err := store.db.QueryRow(`SELECT disposition FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`,
			string(store.ownerID), candidateID).Scan(&gotDisposition); err != nil {
			t.Fatalf("read candidate %q after stale CAS: %v", candidateID, err)
		}
		if gotDisposition != "pending" {
			t.Errorf("candidate %q disposition after stale CAS = %q, want pending", candidateID, gotDisposition)
		}
	}
	current, err := store.Get(ctx, item.ID)
	if err != nil {
		t.Fatalf("read target after stale CAS: %v", err)
	}
	if current.Revision != item.Revision+1 || string(current.Value) != `"fr"` {
		t.Fatalf("target after stale CAS = revision %d, value %s; want unchanged revision %d value %q",
			current.Revision, current.Value, item.Revision+1, `"fr"`)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
	assertJobStatus(t, store.db, batch.extractJobID, "succeeded")
	assertJobStatus(t, store.db, batch.jobID, "running")
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after stale CAS: %v", err)
	}
	if len(progress.Acknowledged) != 0 || progress.ReservedBatchID != batch.batchID {
		t.Fatalf("progress after stale CAS = %+v, want unacknowledged evidence reserved by the candidate batch", progress)
	}
}

func TestApplyConsolidationRejectsCompletedExtractionJob(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	fenceCalls := 0
	fence := func(_ context.Context, _ ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		fenceCalls++
		return finish(ConsolidationSourceCurrent)
	}

	_, err := store.ApplyConsolidation(context.Background(), ConsolidationApply{
		JobID: batch.extractJobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}, fence)
	if err == nil {
		t.Fatal("ApplyConsolidation() accepted the already-succeeded extraction job")
	}
	if fenceCalls != 0 {
		t.Fatalf("source fence calls = %d, want 0 for the wrong job phase", fenceCalls)
	}
	var disposition string
	if err := store.db.QueryRow(`SELECT disposition FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`,
		string(store.ownerID), batch.candidateIDs[0]).Scan(&disposition); err != nil {
		t.Fatalf("read candidate after rejected T1 job: %v", err)
	}
	if disposition != "pending" {
		t.Fatalf("candidate disposition after rejected T1 job = %q, want pending", disposition)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
	assertJobStatus(t, store.db, batch.extractJobID, "succeeded")
	assertJobStatus(t, store.db, batch.jobID, "running")
	progress, err := store.ExtractionProgress(context.Background(), batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after rejected T1 job: %v", err)
	}
	if len(progress.Acknowledged) != 0 || progress.ReservedBatchID != batch.batchID {
		t.Fatalf("progress after rejected T1 job = %+v, want unchanged pending reservation", progress)
	}
}

func TestApplyConsolidationCancelsOnInvalidatedBranch(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	if _, err := store.MarkDirty(context.Background(), batch.sessionID, batch.incarnation, "branch-b", 24, "committed"); err != nil {
		t.Fatalf("change source branch: %v", err)
	}
	fence := func(_ context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		wantLineage := []ConsolidationSourceRef{
			{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12},
			{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-2", HeadOffset: 24},
		}
		if source.BatchID != batch.batchID || !reflect.DeepEqual(source.Originals, wantLineage) ||
			!reflect.DeepEqual(source.ProviderInput, wantLineage) {
			t.Fatalf("fence source = %+v, want complete batch and provider-input lineage", source)
		}
		return finish(ConsolidationSourceInvalid)
	}

	result, err := store.ApplyConsolidation(context.Background(), ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}, fence)
	if err != nil {
		t.Fatalf("ApplyConsolidation() error = %v, want source invalidation result", err)
	}
	if result.Status != ConsolidationInvalidated {
		t.Fatalf("ApplyConsolidation() status = %q, want invalidated", result.Status)
	}

	var disposition string
	if err := store.db.QueryRow(`SELECT disposition FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`,
		string(store.ownerID), batch.candidateIDs[0]).Scan(&disposition); err != nil {
		t.Fatalf("read candidate after stale source: %v", err)
	}
	if disposition != "invalidated" {
		t.Fatalf("candidate disposition after stale source = %q, want invalidated", disposition)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	progress, err := store.ExtractionProgress(context.Background(), batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read invalidated source progress: %v", err)
	}
	if len(progress.Acknowledged) != 0 || progress.ReservedBatchID != "" {
		t.Fatalf("invalid source progress = %+v, want no acknowledgement and released reservation", progress)
	}
	assertJobStatus(t, store.db, batch.extractJobID, "succeeded")
	assertJobStatus(t, store.db, batch.jobID, "cancelled")
}

func TestApplyConsolidationExactReplayReturnsReceiptWithoutFence(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	apply := ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}
	fenceCalls := 0
	fence := func(_ context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		fenceCalls++
		return finish(ConsolidationSourceCurrent)
	}

	first, err := store.ApplyConsolidation(ctx, apply, fence)
	if err != nil {
		t.Fatalf("first ApplyConsolidation(): %v", err)
	}
	if fenceCalls != 1 {
		t.Fatalf("fence calls after first apply = %d, want 1", fenceCalls)
	}

	replayFence := func(context.Context, ConsolidationSource, func(ConsolidationSourceState) error) error {
		t.Fatal("exact replay called source fence")
		return nil
	}
	replayed, err := store.ApplyConsolidation(ctx, apply, replayFence)
	if err != nil {
		t.Fatalf("replayed ApplyConsolidation(): %v", err)
	}
	if !reflect.DeepEqual(replayed, first) {
		t.Fatalf("replay result = %+v, want original receipt %+v", replayed, first)
	}

	changed := apply
	changed.Decisions = []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationDeferConflict, ReasonCode: ConsolidationReason("ambiguous")}}
	if _, err := store.ApplyConsolidation(ctx, changed, replayFence); !errors.Is(err, ErrConsolidationReplayMismatch) {
		t.Fatalf("changed replay error = %v, want ErrConsolidationReplayMismatch", err)
	}
}

func TestApplyConsolidationReceiptSurvivesStoreReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if store != nil {
			_ = store.Close()
		}
	})
	batch := seedConsolidationTestBatch(t, store, 1)
	apply := ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}
	fenceCalls := 0
	fence := func(_ context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		fenceCalls++
		return finish(ConsolidationSourceCurrent)
	}
	first, err := store.ApplyConsolidation(context.Background(), apply, fence)
	if err != nil {
		_ = store.Close()
		t.Fatalf("ApplyConsolidation(): %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	store = nil

	store, err = Open(path, "owner-a")
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	replayFence := func(context.Context, ConsolidationSource, func(ConsolidationSourceState) error) error {
		t.Fatal("replayed T2 result invoked source fence after reopen")
		return nil
	}
	replayed, err := store.ApplyConsolidation(context.Background(), apply, replayFence)
	if err != nil {
		t.Fatalf("replay after reopen: %v", err)
	}
	if !reflect.DeepEqual(replayed, first) {
		t.Fatalf("replay after reopen = %+v, want durable receipt %+v", replayed, first)
	}
	if fenceCalls != 1 {
		t.Fatalf("source fence calls = %d, want 1 before close", fenceCalls)
	}
}

func TestApplyConsolidationAcknowledgesNonemptyEvidenceOnlyAfterT2(t *testing.T) {
	store := newTransactionTestStore(t)
	batch, _ := seedT1CandidateBatch(t, store, 1)
	ctx := context.Background()

	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after candidate completion: %v", err)
	}
	if len(progress.Acknowledged) != 0 || progress.ReservedBatchID != batch.batchID {
		t.Fatalf("progress before T2 = %+v, want evidence reserved by the candidate batch and unacknowledged", progress)
	}
	assertJobStatus(t, store.db, batch.extractJobID, "succeeded")
}

type consolidationTestBatch struct {
	jobID        string
	extractJobID string
	batchID      string
	sessionID    string
	incarnation  string
	generation   int64
	candidateIDs []string
}

func newConsolidationTestBatch(t *testing.T, candidateCount int) (*Store, consolidationTestBatch) {
	t.Helper()
	store := newTransactionTestStore(t)
	return store, seedConsolidationTestBatch(t, store, candidateCount)
}

func seedConsolidationTestBatch(t *testing.T, store *Store, candidateCount int) consolidationTestBatch {
	t.Helper()
	ctx := context.Background()
	batch, acknowledgedRefs := seedT1CandidateBatch(t, store, candidateCount)
	batch.jobID = "consolidation-job"
	snapshot, err := json.Marshal(struct {
		BatchID          string `json:"batch_id"`
		ForgetGeneration int64  `json:"forget_generation"`
	}{BatchID: batch.batchID, ForgetGeneration: 0})
	if err != nil {
		t.Fatalf("marshal consolidation job snapshot: %v", err)
	}
	providerInput, err := json.Marshal([]ConsolidationSourceRef{
		{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12},
		{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-2", HeadOffset: 24},
	})
	if err != nil {
		t.Fatalf("marshal provider input lineage: %v", err)
	}
	now := time.Now().Unix()
	// Establish the durable pending-batch boundary consumed by T2.
	if err := store.writeTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO memory_jobs
			(owner_id, job_id, kind, status, attempts, evidence_snapshot_json, created_at, updated_at)
			VALUES (?, ?, 'consolidate', 'running', 1, ?, ?, ?)`,
			string(store.ownerID), batch.jobID, snapshot, now, now); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO memory_job_attempts
				(owner_id, job_id, attempt_no, budget_day, reserved_tokens, status, created_at, updated_at)
				VALUES (?, ?, 1, ?, 1, 'reserved', ?, ?)`,
			string(store.ownerID), batch.jobID, time.Unix(now, 0).UTC().Truncate(24*time.Hour).Unix(), now, now); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE memory_candidate_batches SET provider_input_lineage_json = ?
			WHERE owner_id = ? AND batch_id = ?`, providerInput, string(store.ownerID), batch.batchID); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE memory_extraction_progress
			SET acknowledged_refs_json = ?, reserved_batch_id = ?
			WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND generation = ?`,
			acknowledgedRefs, batch.batchID, string(store.ownerID), batch.sessionID, batch.incarnation, batch.generation)
		return err
	}); err != nil {
		t.Fatalf("seed running consolidation job: %v", err)
	}
	return batch
}

func seedT1CandidateBatch(t *testing.T, store *Store, candidateCount int) (consolidationTestBatch, []byte) {
	t.Helper()
	ctx := context.Background()
	batch := consolidationTestBatch{
		extractJobID: "extract-job", batchID: "candidate-batch",
		sessionID: "session-consolidation", incarnation: "incarnation-consolidation",
	}
	generation, err := store.MarkDirty(ctx, batch.sessionID, batch.incarnation, "branch-a", 24, "committed")
	if err != nil {
		t.Fatalf("mark session dirty: %v", err)
	}
	batch.generation = generation
	if err := store.ReserveExtraction(ctx, ExtractionReservation{
		JobID: batch.extractJobID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		Generation: generation, Evidence: []EvidenceRef{
			{MessageID: "message-consolidation-1", HeadOffset: 12},
			{MessageID: "message-consolidation-2", HeadOffset: 24},
		},
		MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
	}, time.Now()); err != nil {
		t.Fatalf("reserve extraction: %v", err)
	}
	var acknowledgedRefs []byte
	if err := store.db.QueryRow(`SELECT acknowledged_refs_json FROM memory_extraction_progress
		WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
		string(store.ownerID), batch.sessionID, batch.incarnation).Scan(&acknowledgedRefs); err != nil {
		t.Fatalf("read prior extraction acknowledgements: %v", err)
	}
	candidates := make([]Candidate, candidateCount)
	batch.candidateIDs = make([]string, candidateCount)
	for i := range candidates {
		id := fmt.Sprintf("candidate-%d", i)
		batch.candidateIDs[i] = id
		candidates[i] = Candidate{ID: id}
	}
	if err := store.CompleteExtraction(ctx, ExtractionCompletion{
		JobID: batch.extractJobID, BatchID: batch.batchID, ResultValid: true, Candidates: candidates,
	}); err != nil {
		t.Fatalf("complete extraction with candidates: %v", err)
	}
	return batch, acknowledgedRefs
}

func assertConsolidationBatchStatus(t *testing.T, db *sql.DB, batchID, want string) {
	t.Helper()
	var got string
	if err := db.QueryRow(`SELECT status FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`,
		"owner-a", batchID).Scan(&got); err != nil {
		t.Fatalf("read candidate batch status: %v", err)
	}
	if got != want {
		t.Fatalf("candidate batch status = %q, want %q", got, want)
	}
}
