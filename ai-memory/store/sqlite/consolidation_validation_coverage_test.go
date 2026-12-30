package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestValidateConsolidationDecisionsCoversOperationContracts(t *testing.T) {
	ids := map[string]struct{}{"candidate-a": {}, "candidate-b": {}}
	cases := []struct {
		name     string
		decision ConsolidationDecision
		wantErr  bool
	}{
		{name: "noop without target", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationNoop}},
		{name: "noop missing revision", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationNoop, TargetID: "item-a"}, wantErr: true},
		{name: "defer conflict", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationDeferConflict, ReasonCode: ConsolidationReason("ambiguous")}},
		{name: "defer conflict reason required", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationDeferConflict}, wantErr: true},
		{name: "create cannot target", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationCreate, TargetID: "item-a"}, wantErr: true},
		{name: "invalid cannot target", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationInvalid, ExpectedRevision: 1}, wantErr: true},
		{name: "merge requires target", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationMerge}, wantErr: true},
		{name: "update requires revision", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationUpdate, TargetID: "item-a"}, wantErr: true},
		{name: "supersede target", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationSupersede, TargetID: "item-a", ExpectedRevision: 1}},
		{name: "unsupported", decision: ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationOperation("unknown")}, wantErr: true},
		{name: "unknown candidate", decision: ConsolidationDecision{CandidateID: "candidate-c", Operation: ConsolidationNoop}, wantErr: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := validateConsolidationDecision(ids, make(map[string]struct{}), test.decision)
			if errors.Is(err, memory.ErrInvalid) != test.wantErr {
				t.Fatalf("validation error = %v, wantErr=%t", err, test.wantErr)
			}
		})
	}
	seen := map[string]struct{}{"candidate-a": {}}
	if err := validateConsolidationDecision(ids, seen, ConsolidationDecision{CandidateID: "candidate-a", Operation: ConsolidationNoop}); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("duplicate candidate error = %v", err)
	}
	store := newTransactionTestStore(t)
	batch := seedT1CandidateBatch(t, store, 2)
	if err := validateConsolidationDecisions(context.Background(), store.db, store.ownerID, ConsolidationApply{
		BatchID:   batch.batchID,
		Decisions: []ConsolidationDecision{{CandidateID: batch.candidateIDs[0], Operation: ConsolidationNoop}},
	}); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("incomplete candidate dispositions error = %v", err)
	}
}

func TestNewConsolidatedTaskItemNormalizesTaskState(t *testing.T) {
	item, state, err := newConsolidatedItem("owner-a", memory.ManualInput{
		Key: "task-a", Category: memory.CategoryTask, Scope: memory.Scope{Kind: memory.ScopeGlobal},
		Value: json.RawMessage(`{"status":"closed","title":"done"}`),
	}, nil, time.Now().UTC())
	if err != nil || state != "closed" || !json.Valid(item.Value) {
		t.Fatalf("closed task = item:%+v state:%v err:%v", item, state, err)
	}
	if _, _, err := newConsolidatedItem("owner-a", memory.ManualInput{
		Category: memory.CategoryTask, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(`[]`),
	}, nil, time.Now().UTC()); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("invalid task value error = %v", err)
	}
}
