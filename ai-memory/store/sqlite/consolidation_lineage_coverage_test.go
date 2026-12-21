package sqlite

import (
	"context"
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestRecordConsolidationInputLineageRejectsInvalidAdmission(t *testing.T) {
	store, batch := newConsolidationTestBatch(t, 1)
	ctx := context.Background()
	original := ConsolidationSourceRef{
		SessionID: batch.sessionID, Incarnation: batch.incarnation,
		MessageID: "message-consolidation-1", HeadOffset: 12,
	}
	cases := []struct {
		name    string
		lineage []ConsolidationSourceRef
	}{
		{name: "foreign identity", lineage: []ConsolidationSourceRef{{SessionID: "other-session", Incarnation: batch.incarnation, MessageID: original.MessageID, HeadOffset: original.HeadOffset}}},
		{name: "outside pinned originals", lineage: []ConsolidationSourceRef{{SessionID: batch.sessionID, Incarnation: batch.incarnation, MessageID: "outside", HeadOffset: 99}}},
		{name: "duplicate refs", lineage: []ConsolidationSourceRef{original, original}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if err := store.RecordConsolidationInputLineage(ctx, batch.jobID, test.lineage); !errors.Is(err, memory.ErrInvalid) {
				t.Fatalf("RecordConsolidationInputLineage() error = %v", err)
			}
		})
	}
	if err := store.RecordConsolidationInputLineage(ctx, "", nil); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("empty job error = %v", err)
	}
	tooMany := make([]ConsolidationSourceRef, 129)
	if err := store.RecordConsolidationInputLineage(ctx, batch.jobID, tooMany); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("oversized lineage error = %v", err)
	}
	if err := store.RecordConsolidationInputLineage(ctx, "missing-job", nil); err == nil {
		t.Fatal("missing running consolidation job accepted provider lineage")
	}
}
