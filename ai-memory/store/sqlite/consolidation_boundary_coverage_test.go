package sqlite

import (
	"context"
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestApplyConsolidationRejectsInvalidBoundaryBeforeStorageAccess(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fence := func(context.Context, ConsolidationSource, func(ConsolidationSourceState) error) error { return nil }
	if _, err := store.ApplyConsolidation(ctx, ConsolidationApply{JobID: "job", BatchID: "batch", Attempt: 1}, fence); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled request error = %v", err)
	}
	for _, request := range []ConsolidationApply{
		{},
		{JobID: "job", BatchID: "job", Attempt: 1},
		{JobID: "job", BatchID: "batch", Attempt: 0},
	} {
		if _, err := store.ApplyConsolidation(context.Background(), request, fence); !errors.Is(err, memory.ErrInvalid) {
			t.Errorf("invalid request %+v error = %v", request, err)
		}
	}
	if _, err := store.ApplyConsolidation(context.Background(), ConsolidationApply{
		JobID: "job", BatchID: "batch", Attempt: 1,
		Decisions: []ConsolidationDecision{{CandidateID: "candidate", Operation: ConsolidationCreate, Input: memory.ManualInput{Value: []byte("not-json")}}},
	}, fence); err == nil {
		t.Fatal("request with invalid JSON was hashed")
	}
	if _, err := store.ApplyConsolidation(context.Background(), ConsolidationApply{JobID: "job", BatchID: "batch", Attempt: 1}, nil); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("nil source fence error = %v", err)
	}
}
