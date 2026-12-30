package memory_test

import (
	"context"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestServiceListReturnsRecentScopedItems(t *testing.T) {
	_, service, _ := newManualService(t)
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "test"}
	created, err := service.Remember(context.Background(), actor, memory.ManualInput{
		Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "managed item",
	})
	if err != nil {
		t.Fatal(err)
	}

	items, err := service.List(context.Background(), actor, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].ID != created.ID {
		t.Fatalf("listed items = %+v, want item %q", items, created.ID)
	}
}
