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
	store, batch := newConsolidationTestBatch(t, 3)
	ctx := context.Background()
	decisions := []ConsolidationDecision{
		{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop},
		{CandidateID: batch.candidateIDs[1], Operation: ConsolidationDeferConflict, ReasonCode: ConsolidationReason("ambiguous")},
		{CandidateID: batch.candidateIDs[2], Operation: ConsolidationInvalid},
	}

	if _, err := store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID, Decisions: decisions,
	}, allowConsolidationFence); err != nil {
		t.Fatalf("ApplyConsolidation(): %v", err)
	}

	for i, want := range []string{"noop", "deferred", "invalid"} {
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

func TestApplyConsolidationCompletesEmptyCandidateBatch(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	if _, err := store.db.Exec(`DELETE FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`, string(store.ownerID), batch.candidateIDs[0]); err != nil {
		t.Fatalf("remove test candidate to form empty batch: %v", err)
	}

	receipt, err := store.ApplyConsolidation(context.Background(), ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
	}, allowConsolidationFence)
	if err != nil {
		t.Fatalf("ApplyConsolidation() empty batch: %v", err)
	}
	if receipt.Status != ConsolidationApplied || len(receipt.Dispositions) != 0 {
		t.Fatalf("empty batch receipt = %+v; want successful receipt with no candidate dispositions", receipt)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "applied")
	assertJobStatus(t, store.db, batch.jobID, "succeeded")
	progress, err := store.ExtractionProgress(context.Background(), batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after empty T2: %v", err)
	}
	if len(progress.Acknowledged) != 2 || progress.ReservedBatchID != "" {
		t.Fatalf("progress after empty T2 = %+v; want originals acknowledged and reservation released", progress)
	}
}

func TestConsolidationPersistsProvenanceForForget(t *testing.T) {
	for _, operation := range []ConsolidationOperation{ConsolidationCreate, ConsolidationUpdate, ConsolidationSupersede} {
		t.Run(string(operation), func(t *testing.T) {
			store, batch := newConsolidationTestBatch(t, 1)
			ctx := context.Background()
			var target memory.Item
			if operation != ConsolidationCreate {
				var err error
				target, err = store.Remember(ctx, memory.ManualInput{
					Key: "response_language", Category: memory.CategoryPreference,
					Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
				})
				if err != nil {
					t.Fatalf("Remember(): %v", err)
				}
			}
			decision := ConsolidationDecision{
				CandidateID: batch.candidateIDs[0], Operation: operation,
				Input: memory.ManualInput{
					Key: "response_language", Category: memory.CategoryPreference,
					Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"zh"`),
				},
			}
			if operation != ConsolidationCreate {
				decision.TargetID = target.ID
				decision.ExpectedRevision = target.Revision
			}
			if _, err := store.ApplyConsolidation(ctx, ConsolidationApply{
				JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID, Decisions: []ConsolidationDecision{decision},
			}, allowConsolidationFence); err != nil {
				t.Fatalf("ApplyConsolidation(): %v", err)
			}

			itemID := target.ID
			if operation == ConsolidationSupersede {
				oldItem, err := store.Get(ctx, target.ID)
				if err != nil {
					t.Fatalf("Get() superseded item: %v", err)
				}
				if oldItem.Status != memory.ItemSuperseded || len(oldItem.Evidence) != 2 {
					t.Fatalf("superseded item = %+v; want superseded status with source provenance", oldItem)
				}
			}
			if operation == ConsolidationCreate || operation == ConsolidationSupersede {
				query := `SELECT item_id FROM memory_items WHERE owner_id = ? AND canonical_key = ? AND status = 'active'`
				if err := store.db.QueryRowContext(ctx, query, string(store.ownerID), "response_language").Scan(&itemID); err != nil {
					t.Fatalf("find consolidated item: %v", err)
				}
			}
			item, err := store.Get(ctx, itemID)
			if err != nil {
				t.Fatalf("Get() consolidated item: %v", err)
			}
			if len(item.Evidence) != 2 || item.Evidence[0].Owner != store.ownerID || item.Evidence[1].Owner != store.ownerID {
				t.Fatalf("consolidated item evidence = %+v; want both original owner-scoped refs", item.Evidence)
			}
			if err := store.Forget(ctx, item.ID, item.Revision); err != nil {
				t.Fatalf("Forget() consolidated item: %v", err)
			}
			var revoked int
			if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
				string(store.ownerID), batch.sessionID, batch.incarnation).Scan(&revoked); err != nil {
				t.Fatalf("count revoked evidence: %v", err)
			}
			if revoked != 2 {
				t.Fatalf("revoked evidence count = %d; want 2 original refs", revoked)
			}
		})
	}
}

func TestApplyConsolidationReplansAfterForgetChange(t *testing.T) {
	t.Run("forget generation changed", func(t *testing.T) {
		store, batch := newConsolidationTestBatch(t, 1)
		item, err := store.Remember(context.Background(), memory.ManualInput{
			Key: "unrelated", Category: memory.CategoryPreference,
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
		})
		if err != nil {
			t.Fatalf("Remember(): %v", err)
		}
		if err := store.Forget(context.Background(), item.ID, item.Revision); err != nil {
			t.Fatalf("Forget(): %v", err)
		}
		assertConsolidationRetryPending(t, store, batch)
	})

	t.Run("already revoked source evidence is filtered before extraction", func(t *testing.T) {
		store := newTransactionTestStore(t)
		item, err := store.Remember(context.Background(), memory.ManualInput{
			Key: "source", Category: memory.CategoryPreference,
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
		})
		if err != nil {
			t.Fatalf("Remember(): %v", err)
		}
		sourceRef := memory.EvidenceRef{
			Owner: store.ownerID, SessionID: "session-consolidation", Incarnation: "incarnation-consolidation",
			MessageID: "message-consolidation-1", HeadOffset: 12,
		}
		provenance, err := json.Marshal([]memory.EvidenceRef{sourceRef})
		if err != nil {
			t.Fatalf("marshal source provenance: %v", err)
		}
		if _, err := store.db.Exec(`UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(item.ID)); err != nil {
			t.Fatalf("seed source provenance: %v", err)
		}
		if err := store.Forget(context.Background(), item.ID, item.Revision); err != nil {
			t.Fatalf("Forget(): %v", err)
		}
		refs := []EvidenceRef{
			{MessageID: "message-consolidation-1", HeadOffset: 12},
			{MessageID: "message-consolidation-2", HeadOffset: 24},
		}
		remaining, err := store.FilterRevokedEvidence(context.Background(), "session-consolidation", "incarnation-consolidation", refs)
		if err != nil {
			t.Fatalf("FilterRevokedEvidence(): %v", err)
		}
		if !reflect.DeepEqual(remaining, []EvidenceRef{refs[1]}) {
			t.Fatalf("unrevoked evidence = %+v; want only the non-revoked source", remaining)
		}
		generation, err := store.MarkDirty(context.Background(), "session-consolidation", "incarnation-consolidation", "branch-a", 24, "committed")
		if err != nil {
			t.Fatalf("MarkDirty(): %v", err)
		}
		err = store.ReserveExtraction(context.Background(), ExtractionReservation{
			JobID: "revoked-reservation", SessionID: "session-consolidation", Incarnation: "incarnation-consolidation",
			Generation: generation, Evidence: refs, MaxAttempts: 2, DailyQuota: 100, BudgetTokens: 10,
		}, time.Now())
		if !errors.Is(err, ErrEvidenceRevoked) {
			t.Fatalf("ReserveExtraction() error = %v; want ErrEvidenceRevoked", err)
		}
	})

	t.Run("source revoked between T1 and T2", func(t *testing.T) {
		store, batch := newConsolidationTestBatch(t, 1)
		item, err := store.Remember(context.Background(), memory.ManualInput{
			Key: "source", Category: memory.CategoryPreference,
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
		})
		if err != nil {
			t.Fatalf("Remember(): %v", err)
		}
		sourceRef := memory.EvidenceRef{
			Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
			MessageID: "message-consolidation-1", HeadOffset: 12,
		}
		provenance, err := json.Marshal([]memory.EvidenceRef{sourceRef})
		if err != nil {
			t.Fatalf("marshal source provenance: %v", err)
		}
		if _, err := store.db.Exec(`UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(item.ID)); err != nil {
			t.Fatalf("seed source provenance: %v", err)
		}
		if err := store.Forget(context.Background(), item.ID, item.Revision); err != nil {
			t.Fatalf("Forget(): %v", err)
		}
		assertConsolidationRetryPending(t, store, batch)
	})
}

func assertConsolidationRetryPending(t *testing.T, store *Store, batch consolidationTestBatch) {
	t.Helper()
	ctx := context.Background()
	var status string
	if err := store.db.QueryRowContext(ctx, `SELECT status FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(store.ownerID), batch.batchID).Scan(&status); err != nil {
		t.Fatalf("read candidate batch before retry: %v", err)
	}
	if status == "invalidated" {
		assertJobStatus(t, store.db, batch.jobID, "cancelled")
		progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
		if err != nil {
			t.Fatalf("read progress after forget invalidation: %v", err)
		}
		if progress.ReservedBatchID != "" || len(progress.Acknowledged) != 0 {
			t.Fatalf("progress after forget invalidation = %+v; want released reservation and no acknowledgement", progress)
		}
		return
	}
	receipt, err := store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}, allowConsolidationFence)
	if errors.Is(err, memory.ErrConflict) {
		assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
		assertJobStatus(t, store.db, batch.jobID, "running")
		progress, progressErr := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
		if progressErr != nil {
			t.Fatalf("read progress after stale plan: %v", progressErr)
		}
		if progress.ReservedBatchID != batch.batchID || progress.Generation != batch.generation || len(progress.Acknowledged) != 0 {
			t.Fatalf("progress after stale plan = %+v; want pinned batch and no acknowledgement", progress)
		}
		return
	}
	if err != nil {
		t.Fatalf("ApplyConsolidation(): %v", err)
	}
	if receipt.Status != ConsolidationInvalidated {
		t.Fatalf("receipt status = %q; want invalidated for revoked source", receipt.Status)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	assertJobStatus(t, store.db, batch.jobID, "cancelled")
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after source invalidation: %v", err)
	}
	if progress.ReservedBatchID != "" || len(progress.Acknowledged) != 0 || progress.Generation <= batch.generation {
		t.Fatalf("progress after source invalidation = %+v; want released reservation and unacknowledged evidence", progress)
	}
}

func TestRecordConsolidationInputLineageRejectsUnpinnedSources(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lineage func(consolidationTestBatch) []ConsolidationSourceRef
	}{
		{
			name: "outside originals",
			lineage: func(batch consolidationTestBatch) []ConsolidationSourceRef {
				return []ConsolidationSourceRef{{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "outside", HeadOffset: 36}}
			},
		},
		{
			name: "duplicate originals",
			lineage: func(batch consolidationTestBatch) []ConsolidationSourceRef {
				ref := ConsolidationSourceRef{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12}
				return []ConsolidationSourceRef{ref, ref}
			},
		},
		{
			name: "foreign session identity",
			lineage: func(batch consolidationTestBatch) []ConsolidationSourceRef {
				return []ConsolidationSourceRef{{SessionID: "foreign-session", Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, batch := newConsolidationTestBatch(t, 1)
			err := store.RecordConsolidationInputLineage(context.Background(), batch.jobID, tc.lineage(batch))
			if !errors.Is(err, memory.ErrInvalid) {
				t.Fatalf("RecordConsolidationInputLineage() error = %v; want memory.ErrInvalid", err)
			}
		})
	}
}

func TestRecordConsolidationInputLineageRejectsRevokedSources(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "source", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	provenance, err := json.Marshal([]memory.EvidenceRef{{
		Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}})
	if err != nil {
		t.Fatalf("marshal provenance: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(item.ID)); err != nil {
		t.Fatalf("seed provenance: %v", err)
	}
	if err := store.Forget(ctx, item.ID, item.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	lineage := []ConsolidationSourceRef{{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12}}
	if err := store.RecordConsolidationInputLineage(ctx, batch.jobID, lineage); err == nil {
		t.Fatal("RecordConsolidationInputLineage() accepted a cancelled batch after forgetting its source")
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	assertJobStatus(t, store.db, batch.jobID, "cancelled")
}

func TestPrepareConsolidationRefreshesForgetGenerationBeforeDispatch(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "unrelated", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	if err := store.Forget(ctx, item.ID, item.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	ready, err := store.PrepareConsolidation(ctx, batch.jobID, 1, time.Now())
	if err != nil {
		t.Fatalf("PrepareConsolidation(): %v", err)
	}
	if !ready {
		t.Fatal("PrepareConsolidation() ready = false; revocation check passed and refreshed plan should dispatch")
	}
	assertJobStatus(t, store.db, batch.jobID, "running")
	var attemptStatus string
	if err := store.db.QueryRowContext(ctx, `SELECT status FROM memory_job_attempts WHERE owner_id = ? AND job_id = ? AND attempt_no = 1`, string(store.ownerID), batch.jobID).Scan(&attemptStatus); err != nil {
		t.Fatalf("read prepared attempt: %v", err)
	}
	if attemptStatus != "reserved" {
		t.Fatalf("attempt status = %q; want reservation retained for dispatch", attemptStatus)
	}
	var snapshotJSON []byte
	if err := store.db.QueryRowContext(ctx, `SELECT evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ?`, string(store.ownerID), batch.jobID).Scan(&snapshotJSON); err != nil {
		t.Fatalf("read refreshed consolidation snapshot: %v", err)
	}
	var snapshot consolidationJobSnapshot
	if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
		t.Fatalf("decode refreshed consolidation snapshot: %v", err)
	}
	var currentGeneration int64
	if err := store.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0) FROM memory_forget_fences WHERE owner_id = ?`, string(store.ownerID)).Scan(&currentGeneration); err != nil {
		t.Fatalf("read current forget generation: %v", err)
	}
	if snapshot.ForgetGeneration != currentGeneration {
		t.Fatalf("forget generation = %d; want current generation %d", snapshot.ForgetGeneration, currentGeneration)
	}
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read reservation after refresh: %v", err)
	}
	if progress.ReservedBatchID != batch.batchID || len(progress.Acknowledged) != 0 {
		t.Fatalf("progress after refresh = %+v; want pinned reservation and no acknowledgement", progress)
	}
}

func TestPrepareConsolidationInvalidatesRevokedLineageBeforeDispatch(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "source", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	provenance, err := json.Marshal([]memory.EvidenceRef{{
		Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}})
	if err != nil {
		t.Fatalf("marshal provenance: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(item.ID)); err != nil {
		t.Fatalf("seed provenance: %v", err)
	}
	if err := store.Forget(ctx, item.ID, item.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	if _, err := store.PrepareConsolidation(ctx, batch.jobID, 1, time.Now()); err == nil {
		t.Fatal("PrepareConsolidation() accepted a batch cancelled by forget")
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	assertJobStatus(t, store.db, batch.jobID, "cancelled")
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after revoked lineage: %v", err)
	}
	if progress.ReservedBatchID != "" || len(progress.Acknowledged) != 0 {
		t.Fatalf("progress after revoked lineage = %+v; want released reservation and no acknowledgement", progress)
	}
}

func TestFailedConsolidationRetainsReservation(t *testing.T) {
	for _, test := range []struct {
		name    string
		failJob bool
	}{
		{name: "attempt exhausted by runner", failJob: true},
		{name: "legacy failed job remains pinned", failJob: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, batch := newConsolidationTestBatch(t, 1)
			if test.failJob {
				if err := store.FailConsolidation(context.Background(), batch.jobID, "provider_error", 1, time.Now(), time.Now().Add(time.Minute)); err != nil {
					t.Fatalf("FailConsolidation(): %v", err)
				}
			} else if _, err := store.db.Exec(`UPDATE memory_jobs SET status = 'failed' WHERE owner_id = ? AND job_id = ?`, string(store.ownerID), batch.jobID); err != nil {
				t.Fatalf("seed failed job: %v", err)
			}
			jobs, err := store.RecoverableConsolidations(context.Background(), time.Now())
			if err != nil {
				t.Fatalf("RecoverableConsolidations(): %v", err)
			}
			if len(jobs) != 0 {
				t.Fatalf("recoverable jobs = %+v; want failed job to require explicit retry", jobs)
			}
			assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
			assertJobStatus(t, store.db, batch.jobID, "failed")
			progress, err := store.ExtractionProgress(context.Background(), batch.sessionID, batch.incarnation)
			if err != nil {
				t.Fatalf("read progress after terminal failure: %v", err)
			}
			if progress.ReservedBatchID != batch.batchID || progress.Generation != batch.generation || len(progress.Acknowledged) != 0 {
				t.Fatalf("progress after terminal failure = %+v; want original reservation/generation retained without ack", progress)
			}
		})
	}
}

func TestConsolidationCreateArchivesExpiredTypedTarget(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	expired, err := store.Remember(ctx, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember() expired target: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET valid_until = ? WHERE owner_id = ? AND item_id = ?`,
		time.Now().Add(-time.Hour).UnixNano(), string(store.ownerID), string(expired.ID)); err != nil {
		t.Fatalf("expire target: %v", err)
	}

	if _, err := store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{
			CandidateID: batch.candidateIDs[0], Operation: ConsolidationCreate,
			Input: memory.ManualInput{
				Key: "response_language", Category: memory.CategoryPreference,
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"zh"`),
			},
		}},
	}, allowConsolidationFence); err != nil {
		t.Fatalf("ApplyConsolidation() replacement create: %v", err)
	}
	archived, err := store.Get(ctx, expired.ID)
	if err != nil {
		t.Fatalf("Get() expired target: %v", err)
	}
	if archived.Status != memory.ItemArchived {
		t.Fatalf("expired target status = %q; want archived", archived.Status)
	}
	var currentValue []byte
	if err := store.db.QueryRowContext(ctx, `SELECT value_json FROM memory_items WHERE owner_id = ? AND canonical_key = ? AND status = 'active'`,
		string(store.ownerID), "response_language").Scan(&currentValue); err != nil {
		t.Fatalf("read replacement target: %v", err)
	}
	if string(currentValue) != `"zh"` {
		t.Fatalf("replacement target value = %s; want %q", currentValue, `"zh"`)
	}
}

func TestApplyConsolidationReplansWhenNoopTargetExpires(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	target, err := store.Remember(ctx, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember() target: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET valid_until = ? WHERE owner_id = ? AND item_id = ?`,
		time.Now().Add(-time.Hour).UnixNano(), string(store.ownerID), string(target.ID)); err != nil {
		t.Fatalf("expire no-op target: %v", err)
	}

	_, err = store.ApplyConsolidation(ctx, ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{
			CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop,
			TargetID: target.ID, ExpectedRevision: target.Revision,
		}},
	}, allowConsolidationFence)
	if !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("ApplyConsolidation() error = %v; want replan conflict", err)
	}
	assertJobStatus(t, store.db, batch.jobID, "running")
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "pending")
	progress, err := store.ExtractionProgress(ctx, batch.sessionID, batch.incarnation)
	if err != nil {
		t.Fatalf("read progress after expired target: %v", err)
	}
	if progress.ReservedBatchID != batch.batchID || len(progress.Acknowledged) != 0 {
		t.Fatalf("progress after expired target = %+v; want unchanged reservation and no acknowledgement", progress)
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
	batch := seedT1CandidateBatch(t, store, 1)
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
	batch := seedT1CandidateBatch(t, store, candidateCount)
	batch.jobID = newConsolidationJobID(batch.batchID)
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
		result, err := tx.Exec(`UPDATE memory_jobs SET status = 'running', attempts = 1, updated_at = ?
			WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'queued'`, now, string(store.ownerID), batch.jobID)
		if err != nil {
			return err
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if rows != 1 {
			return fmt.Errorf("T1-created consolidation job %q is not uniquely queued", batch.jobID)
		}
		var jobCount int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND kind = 'consolidate' AND json_extract(evidence_snapshot_json, '$.batch_id') = ?`, string(store.ownerID), batch.batchID).Scan(&jobCount); err != nil {
			return err
		}
		if jobCount != 1 || batch.jobID == batch.extractJobID || batch.jobID == batch.batchID {
			return fmt.Errorf("T1 consolidation job count/identity = %d/%q, want one distinct batch-bound job", jobCount, batch.jobID)
		}
		if _, err := tx.Exec(`INSERT INTO memory_job_attempts
				(owner_id, job_id, attempt_no, budget_day, reserved_tokens, status, created_at, updated_at)
				VALUES (?, ?, 1, ?, 1, 'reserved', ?, ?)`,
			string(store.ownerID), batch.jobID, time.Unix(now, 0).UTC().Truncate(24*time.Hour).Unix(), now, now); err != nil {
			return err
		}
		_, err = tx.Exec(`UPDATE memory_candidate_batches SET provider_input_lineage_json = ?
			WHERE owner_id = ? AND batch_id = ?`, providerInput, string(store.ownerID), batch.batchID)
		return err
	}); err != nil {
		t.Fatalf("seed running consolidation job: %v", err)
	}
	return batch
}

func seedT1CandidateBatch(t *testing.T, store *Store, candidateCount int) consolidationTestBatch {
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
	return batch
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
