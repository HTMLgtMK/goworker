package sqlite

import (
	"context"
	"encoding/json"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestForgetInvalidatesConflictsByTargetAndEvidenceLineage(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	batch := seedT1CandidateBatch(t, store, 2)
	forgotten, err := store.Remember(ctx, memory.ManualInput{
		Key: "source-item", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`"en"`),
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := memory.EvidenceRef{
		Owner: store.ownerID, SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}
	encoded, err := json.Marshal([]memory.EvidenceRef{ref})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE memory_items SET provenance_json=? WHERE owner_id=? AND item_id=?`, encoded, string(store.ownerID), string(forgotten.ID)); err != nil {
		t.Fatal(err)
	}
	insertTestConflict(t, store, batch.candidateIDs[0], "conflict-target-purge", string(forgotten.ID), int64(forgotten.Revision), nil, "ambiguous")
	insertTestConflict(t, store, batch.candidateIDs[1], "conflict-evidence-purge", "", 0, []ConsolidationSourceRef{{
		SessionID: ref.SessionID, Incarnation: ref.Incarnation, MessageID: ref.MessageID, HeadOffset: ref.HeadOffset,
	}}, "ambiguous")

	if err := store.Forget(ctx, forgotten.ID, forgotten.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	for _, id := range []string{"conflict-target-purge", "conflict-evidence-purge"} {
		conflict, err := store.GetConflict(ctx, id)
		if err != nil || conflict.Status != memory.ConflictDismissed || conflict.Resolution != memory.ConflictDismiss || len(conflict.SourceRefs) != 0 {
			t.Fatalf("forgotten conflict %q = %+v, err=%v", id, conflict, err)
		}
	}
	assertConsolidationBatchStatus(t, store.db, batch.batchID, "invalidated")
	assertJobStatus(t, store.db, newConsolidationJobID(batch.batchID), "cancelled")
	for _, id := range batch.candidateIDs {
		var disposition string
		if err := store.db.QueryRowContext(ctx, `SELECT disposition FROM memory_candidates WHERE owner_id=? AND candidate_id=?`, string(store.ownerID), id).Scan(&disposition); err != nil {
			t.Fatal(err)
		}
		if disposition != "invalidated" {
			t.Fatalf("candidate %q disposition = %q", id, disposition)
		}
	}
}
