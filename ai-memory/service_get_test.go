package memory_test

import (
	"context"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestServiceGetReturnsManagedItemByID(t *testing.T) {
	_, service, _ := newManualService(t)
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "test"}
	created, err := service.Remember(context.Background(), actor, memory.ManualInput{
		Key: "get-test", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "managed item",
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := service.Get(context.Background(), actor, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != created.ID || got.Revision != created.Revision || got.Content != created.Content {
		t.Fatalf("got item = %+v, created = %+v", got, created)
	}
}
