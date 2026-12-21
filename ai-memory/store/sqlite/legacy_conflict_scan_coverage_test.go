package sqlite

import (
	"context"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestScanConflictRestoresLegacyDeferAndDismissDecisions(t *testing.T) {
	store := newTransactionTestStore(t)
	batch := seedT1CandidateBatch(t, store, 2)
	for index, test := range []struct {
		id       string
		decision string
		want     memory.ConflictResolution
	}{
		{id: "legacy-defer", decision: "defer", want: memory.ConflictKeepExisting},
		{id: "legacy-dismiss", decision: "dismiss", want: memory.ConflictDismiss},
	} {
		insertTestConflict(t, store, batch.candidateIDs[index], test.id, "", 0, nil, "ambiguous")
		if _, err := store.db.Exec(`UPDATE memory_conflicts SET decision=?, resolution='' WHERE owner_id=? AND conflict_id=?`, test.decision, string(store.ownerID), test.id); err != nil {
			t.Fatal(err)
		}
		conflict, err := store.GetConflict(context.Background(), test.id)
		if err != nil || conflict.Resolution != test.want {
			t.Fatalf("legacy %s decision = %+v, err=%v", test.decision, conflict, err)
		}
	}
}
