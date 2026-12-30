package sqlite

import (
	"context"
	"testing"
	"time"
)

func TestRecoverableConsolidationsRetriesInterruptedAttemptsThenStopsAtLimit(t *testing.T) {
	store := newTransactionTestStore(t)
	batch := seedT1CandidateBatch(t, store, 1)
	batch.jobID = newConsolidationJobID(batch.batchID)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)

	jobs, err := store.RecoverableConsolidations(ctx, now)
	if err != nil || len(jobs) != 1 || jobs[0].JobID != batch.jobID || jobs[0].Status != "queued" {
		t.Fatalf("initial recoverable jobs = %+v, err=%v", jobs, err)
	}
	attempt, err := store.StartConsolidation(ctx, batch.jobID, 2, 100, 10, now)
	if err != nil || attempt != 1 {
		t.Fatalf("first consolidation attempt = %d, err=%v", attempt, err)
	}

	jobs, err = store.RecoverableConsolidations(ctx, now.Add(time.Second))
	if err != nil || len(jobs) != 1 || jobs[0].Status != "retry_wait" || jobs[0].Attempts != 1 {
		t.Fatalf("recovered first attempt = %+v, err=%v", jobs, err)
	}
	attempt, err = store.StartConsolidation(ctx, batch.jobID, 2, 100, 10, now.Add(2*time.Second))
	if err != nil || attempt != 2 {
		t.Fatalf("second consolidation attempt = %d, err=%v", attempt, err)
	}

	jobs, err = store.RecoverableConsolidations(ctx, now.Add(3*time.Second))
	if err != nil || len(jobs) != 0 {
		t.Fatalf("jobs after maximum attempts = %+v, err=%v", jobs, err)
	}
	assertJobStatus(t, store.db, batch.jobID, "failed")
}
