package sqlite

import (
	"context"
	"encoding/json"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestTaskUpdatePreservesCanonicalState(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key: "task-state", Category: memory.CategoryTask, Scope: memory.Scope{Kind: memory.ScopeGlobal},
		Value: json.RawMessage(`{"status":"closed","title":"old"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := store.Update(ctx, memory.UpdateInput{
		ItemID: item.ID, ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key: item.Key, Category: item.Category, Scope: item.Scope,
			Value: json.RawMessage(`{"title":"updated"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var value struct {
		Status string `json:"status"`
		Title  string `json:"title"`
	}
	if err := json.Unmarshal(updated.Value, &value); err != nil || value.Status != "open" || value.Title != "updated" {
		t.Fatalf("updated task = %s, err=%v", updated.Value, err)
	}
}
