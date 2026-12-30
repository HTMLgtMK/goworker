package sqlite

import (
	"context"
	"testing"
	"time"
)

func TestStartConsolidationRejectsInvalidAdmissionStates(t *testing.T) {
	t.Run("invalid limits and missing job", func(t *testing.T) {
		store := newTransactionTestStore(t)
		now := time.Now().UTC()
		for _, input := range []struct {
			jobID  string
			max    int
			quota  int
			budget int
		}{
			{jobID: "job", max: 1, quota: 10, budget: 10},
			{jobID: "missing", max: 1, quota: 10, budget: 10},
		} {
			if _, err := store.StartConsolidation(context.Background(), input.jobID, input.max, input.quota, input.budget, now); err == nil {
				t.Fatalf("StartConsolidation(%q) unexpectedly succeeded", input.jobID)
			}
		}
		if _, err := store.StartConsolidation(context.Background(), "job", 0, 10, 1, now); err == nil {
			t.Fatal("invalid attempt limit was accepted")
		}
	})

	t.Run("snapshot limit mismatch", func(t *testing.T) {
		store := newTransactionTestStore(t)
		batch := seedT1CandidateBatch(t, store, 1)
		batch.jobID = newConsolidationJobID(batch.batchID)
		if _, err := store.StartConsolidation(context.Background(), batch.jobID, 1, 100, 10, time.Now()); err == nil {
			t.Fatal("changed snapshot attempt limit was accepted")
		}
	})

	t.Run("missing or mismatched reservation", func(t *testing.T) {
		for _, mismatch := range []bool{false, true} {
			store := newTransactionTestStore(t)
			batch := seedT1CandidateBatch(t, store, 1)
			batch.jobID = newConsolidationJobID(batch.batchID)
			if mismatch {
				if _, err := store.db.Exec(`UPDATE memory_candidate_batches SET session_id='other-session' WHERE owner_id=? AND batch_id=?`, string(store.ownerID), batch.batchID); err != nil {
					t.Fatal(err)
				}
			} else if _, err := store.db.Exec(`UPDATE memory_extraction_progress SET reserved_batch_id='' WHERE owner_id=? AND session_id=?`, string(store.ownerID), batch.sessionID); err != nil {
				t.Fatal(err)
			}
			if _, err := store.StartConsolidation(context.Background(), batch.jobID, 2, 100, 10, time.Now()); err == nil {
				t.Fatalf("reservation mismatch=%t was accepted", mismatch)
			}
		}
	})

	t.Run("daily quota exceeded", func(t *testing.T) {
		store := newTransactionTestStore(t)
		batch := seedT1CandidateBatch(t, store, 1)
		batch.jobID = newConsolidationJobID(batch.batchID)
		if _, err := store.StartConsolidation(context.Background(), batch.jobID, 2, 5, 1, time.Now()); err == nil {
			t.Fatal("attempt over daily quota was accepted")
		}
	})

	t.Run("retry not due and running job", func(t *testing.T) {
		store, batch := newConsolidationTestBatch(t, 1)
		if _, err := store.StartConsolidation(context.Background(), batch.jobID, 2, 100, 10, time.Now()); err == nil {
			t.Fatal("running consolidation job started a second attempt")
		}
		now := time.Now().UTC().Truncate(time.Second)
		if err := store.FailConsolidation(context.Background(), batch.jobID, "provider_error", 2, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.StartConsolidation(context.Background(), batch.jobID, 2, 100, 10, now); err == nil {
			t.Fatal("retry before retry_at was accepted")
		}
	})
}
