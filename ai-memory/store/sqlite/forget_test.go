package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestForgetKeepsOriginalLineageRevokedAcrossReRememberAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	var batch consolidationTestBatch
	t.Cleanup(func() {
		if store != nil {
			_ = store.Close()
		}
	})
	batch = seedConsolidationTestBatch(t, store, 1)
	ctx := context.Background()
	forgotten, err := store.Remember(ctx, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember() source: %v", err)
	}
	original := memory.EvidenceRef{
		Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}
	provenance, err := json.Marshal([]memory.EvidenceRef{original})
	if err != nil {
		t.Fatalf("marshal source provenance: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(forgotten.ID)); err != nil {
		t.Fatalf("seed source provenance: %v", err)
	}
	derived, err := store.Remember(ctx, memory.ManualInput{
		Key: "alternate:response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember() derived copy: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(derived.ID)); err != nil {
		t.Fatalf("seed derived provenance: %v", err)
	}
	uncited := ConsolidationSourceRef{
		SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-2", HeadOffset: 24,
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_candidates SET payload_json = ? WHERE owner_id = ? AND candidate_id = ?`,
		`{"private":"synthetic-candidate-body"}`, string(store.ownerID), batch.candidateIDs[0]); err != nil {
		t.Fatalf("seed candidate body: %v", err)
	}
	if err := store.RecordConsolidationInputLineage(ctx, batch.jobID, []ConsolidationSourceRef{uncited}); err != nil {
		t.Fatalf("record provider input that omits revoked original: %v", err)
	}
	if err := store.Forget(ctx, forgotten.ID, forgotten.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	if _, err := store.Get(ctx, derived.ID); err != memory.ErrNotFound && !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("Get() derived copy after forget error = %v; want ErrNotFound", err)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	assertJobStatus(t, store.db, batch.jobID, "cancelled")
	var candidateDisposition string
	var candidatePayload []byte
	if err := store.db.QueryRowContext(ctx, `SELECT disposition, payload_json FROM memory_candidates WHERE owner_id = ? AND candidate_id = ?`,
		string(store.ownerID), batch.candidateIDs[0]).Scan(&candidateDisposition, &candidatePayload); err != nil {
		t.Fatalf("read candidate after forget: %v", err)
	}
	if candidateDisposition != "invalidated" || string(candidatePayload) != "{}" {
		t.Fatalf("candidate after forget disposition=%q payload=%s; want invalidated and purged", candidateDisposition, candidatePayload)
	}
	remembered, err := store.Remember(ctx, memory.ManualInput{
		Key: forgotten.Key, Category: forgotten.Category, Scope: forgotten.Scope, Value: json.RawMessage(`"fr"`),
	})
	if err != nil {
		t.Fatalf("explicit re-remember: %v", err)
	}
	if remembered.ID == forgotten.ID || len(remembered.Evidence) != 0 {
		t.Fatalf("explicit re-remember = %+v; want a new item without old provenance", remembered)
	}
	var reauthorized int
	identityKey := forgetIdentityKey(store.ownerID, forgotten.Scope, forgotten.Category, forgotten.Key, string(forgotten.ID))
	if err := store.db.QueryRowContext(ctx, `SELECT reauthorized FROM memory_forget_fences WHERE owner_id = ? AND identity_key = ? AND scope_kind = ? AND scope_id = ? AND category = ?`,
		string(store.ownerID), identityKey, string(forgotten.Scope.Kind), forgotten.Scope.ID, string(forgotten.Category)).Scan(&reauthorized); err != nil {
		t.Fatalf("read explicit identity reauthorization: %v", err)
	}
	if reauthorized != 1 {
		t.Fatalf("identity reauthorization = %d; want explicit remember to reopen only the key fence", reauthorized)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store before restart: %v", err)
	}
	store, err = Open(path, "owner-a")
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}

	remaining, err := store.FilterRevokedEvidence(ctx, batch.sessionID, batch.incarnation, []EvidenceRef{
		{MessageID: original.MessageID, HeadOffset: original.HeadOffset},
		{MessageID: uncited.MessageID, HeadOffset: uncited.HeadOffset},
	})
	if err != nil {
		t.Fatalf("FilterRevokedEvidence() after restart: %v", err)
	}
	wantRemaining := []EvidenceRef{{MessageID: uncited.MessageID, HeadOffset: uncited.HeadOffset}}
	if !reflect.DeepEqual(remaining, wantRemaining) {
		t.Fatalf("unrevoked source refs = %+v; want %+v", remaining, wantRemaining)
	}

	createAlternateKey := ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{
			CandidateID: batch.candidateIDs[0], Operation: ConsolidationCreate,
			Input: memory.ManualInput{
				Key: "alternate:response_language", Category: memory.CategoryPreference,
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
			},
		}},
	}
	fence := func(_ context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		wantOriginals := []ConsolidationSourceRef{
			{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-1", HeadOffset: 12},
			{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "message-consolidation-2", HeadOffset: 24},
		}
		if !reflect.DeepEqual(source.Originals, wantOriginals) || !reflect.DeepEqual(source.ProviderInput, []ConsolidationSourceRef{uncited}) {
			t.Fatalf("dispatch lineage = %+v; want complete originals and only uncited provider ref", source)
		}
		return finish(ConsolidationSourceCurrent)
	}
	if _, err := store.ApplyConsolidation(ctx, createAlternateKey, fence); err == nil {
		t.Fatal("ApplyConsolidation() accepted a batch invalidated before commit")
	}
	var alternateCount int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND canonical_key = ?`, string(store.ownerID), "alternate:response_language").Scan(&alternateCount); err != nil {
		t.Fatalf("count alternate-key item: %v", err)
	}
	if alternateCount != 0 {
		t.Fatalf("alternate-key item count = %d; revoked source was resurrected", alternateCount)
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
}

func TestForgetDuringDispatchInvalidatesCommit(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	target, err := store.Remember(ctx, memory.ManualInput{
		Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember() target: %v", err)
	}
	provenance, err := json.Marshal([]memory.EvidenceRef{{
		Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}})
	if err != nil {
		t.Fatalf("marshal target provenance: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ?`, provenance, string(store.ownerID), string(target.ID)); err != nil {
		t.Fatalf("seed target provenance: %v", err)
	}
	request := ConsolidationApply{
		JobID: batch.jobID, Attempt: 1, BatchID: batch.batchID,
		Decisions: []ConsolidationDecision{{
			CandidateID: batch.candidateIDs[0], Operation: ConsolidationCreate,
			Input: memory.ManualInput{
				Key: "new-response-language", Category: memory.CategoryPreference,
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
			},
		}},
	}
	fence := func(ctx context.Context, source ConsolidationSource, finish func(ConsolidationSourceState) error) error {
		if source.BatchID != batch.batchID {
			t.Fatalf("dispatch batch = %q; want %q", source.BatchID, batch.batchID)
		}
		if err := store.Forget(ctx, target.ID, target.Revision); err != nil {
			return err
		}
		return finish(ConsolidationSourceCurrent)
	}
	if _, err := store.ApplyConsolidation(ctx, request, fence); err == nil {
		t.Fatal("ApplyConsolidation() committed a stale dispatched result after forget")
	}
	var count int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND canonical_key = ?`, string(store.ownerID), "new-response-language").Scan(&count); err != nil {
		t.Fatalf("count post-forget write: %v", err)
	}
	if count != 0 {
		t.Fatalf("post-forget write count = %d; stale dispatch committed", count)
	}
}
