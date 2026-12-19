package retriever

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestRetrieverFiltersScopeOwnerExpiryAndArchivedTasks(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	owner := memory.OwnerID("owner-a")
	store := &readStoreStub{items: []memory.Item{
		{Owner: owner, ID: "global", Key: "language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "English is used by the client", Status: memory.ItemActive, UpdatedAt: now},
		{Owner: owner, ID: "session", Key: "language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}, Content: "French", Status: memory.ItemActive, UpdatedAt: now},
		{Owner: owner, ID: "expired", Key: "language-old", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "English language", Status: memory.ItemActive, ValidUntil: timePointer(now.Add(-time.Second)), UpdatedAt: now},
		{Owner: owner, ID: "closed-task", Category: memory.CategoryTask, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "Language migration", Status: memory.ItemArchived, Tags: []string{"closed"}, Value: json.RawMessage(`{"status":"closed"}`), UpdatedAt: now},
		{Owner: "owner-b", ID: "other-owner", Key: "language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "English", Status: memory.ItemActive, UpdatedAt: now},
	}}
	retriever := New(owner, store)

	results, err := retriever.Search(context.Background(), memory.SearchQuery{Text: "language", Scope: memory.Scope{Kind: memory.ScopeGlobal}})
	if err != nil {
		t.Fatalf("Search(): %v", err)
	}
	if len(results) != 1 || results[0].ID != "global" {
		t.Fatalf("active global results = %+v", results)
	}

	history, err := retriever.Search(context.Background(), memory.SearchQuery{
		Text:           "language",
		Scope:          memory.Scope{Kind: memory.ScopeGlobal},
		IncludeHistory: true,
	})
	if err != nil {
		t.Fatalf("Search(history): %v", err)
	}
	if len(history) != 2 || history[0].ID != "global" || history[1].ID != "closed-task" {
		t.Fatalf("history results = %+v", history)
	}

	session, err := retriever.Search(context.Background(), memory.SearchQuery{Text: "French", Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}})
	if err != nil {
		t.Fatalf("Search(session): %v", err)
	}
	if len(session) != 1 || session[0].ID != "session" {
		t.Fatalf("session results = %+v", session)
	}
}

func TestRetrieverRanksExactKnownKeyAndBoundsResults(t *testing.T) {
	now := time.Now().UTC()
	owner := memory.OwnerID("owner-a")
	store := &readStoreStub{items: []memory.Item{
		{Owner: owner, ID: "broad-content", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "language language language English", Status: memory.ItemActive, UpdatedAt: now},
		{Owner: owner, ID: "exact-key", Key: "language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "English", Status: memory.ItemActive, UpdatedAt: now.Add(-time.Hour)},
		{Owner: owner, ID: "newer-content", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "language preference", Status: memory.ItemActive, UpdatedAt: now.Add(time.Minute)},
	}}
	retriever := New(owner, store)
	results, err := retriever.Search(context.Background(), memory.SearchQuery{
		Text:  "language",
		Scope: memory.Scope{Kind: memory.ScopeGlobal},
		Limit: 2,
	})
	if err != nil {
		t.Fatalf("Search(): %v", err)
	}
	if len(results) != 2 || results[0].ID != "exact-key" || results[1].ID != "newer-content" {
		t.Fatalf("ranked bounded results = %+v", results)
	}
}

type readStoreStub struct {
	items []memory.Item
}

func (s *readStoreStub) Search(_ context.Context, _ memory.SearchQuery) ([]memory.Item, error) {
	return append([]memory.Item(nil), s.items...), nil
}

func (s *readStoreStub) Get(_ context.Context, id memory.ItemID) (memory.Item, error) {
	for _, item := range s.items {
		if item.ID == id {
			return item, nil
		}
	}
	return memory.Item{}, memory.ErrNotFound
}

func timePointer(value time.Time) *time.Time {
	return &value
}
