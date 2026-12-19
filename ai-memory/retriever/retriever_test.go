package retriever

import (
	"context"
	"encoding/json"
	"errors"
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

func TestRetrieverValidatesQueryAndPropagatesStoreErrors(t *testing.T) {
	validQuery := memory.SearchQuery{Text: "query", Scope: memory.Scope{Kind: memory.ScopeGlobal}}
	for _, tc := range []struct {
		name  string
		owner memory.OwnerID
		store memory.ReadStore
		query memory.SearchQuery
	}{
		{name: "invalid owner", owner: " ", store: &readStoreStub{}, query: validQuery},
		{name: "missing store", owner: "owner-a", query: validQuery},
		{name: "unsupported scope", owner: "owner-a", store: &readStoreStub{}, query: memory.SearchQuery{Text: "query", Scope: memory.Scope{Kind: memory.ScopeProject, ID: "/repo"}}},
		{name: "negative limit", owner: "owner-a", store: &readStoreStub{}, query: memory.SearchQuery{Text: "query", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Limit: -1}},
		{name: "invalid category", owner: "owner-a", store: &readStoreStub{}, query: memory.SearchQuery{Text: "query", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{"unknown"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.owner, tc.store).Search(context.Background(), tc.query); err == nil {
				t.Fatal("invalid retriever query was accepted")
			}
		})
	}
	storeErr := errors.New("store unavailable")
	store := &readStoreStub{err: storeErr}
	if _, err := New("owner-a", store).Search(context.Background(), validQuery); !errors.Is(err, storeErr) {
		t.Fatalf("Search() error = %v, want store error", err)
	}
}

func TestRetrieverSkipsBlankQueriesAndAppliesCategoryFilter(t *testing.T) {
	store := &readStoreStub{items: []memory.Item{
		{Owner: "owner-a", ID: "preference", Key: "language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "English", Status: memory.ItemActive},
		{Owner: "owner-a", ID: "knowledge-b", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "language facts", Status: memory.ItemActive},
		{Owner: "owner-a", ID: "knowledge-a", Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "language facts", Status: memory.ItemActive},
	}}
	retriever := New("owner-a", store)
	if results, err := retriever.Search(context.Background(), memory.SearchQuery{Text: "  ", Scope: memory.Scope{Kind: memory.ScopeGlobal}}); err != nil || len(results) != 0 {
		t.Fatalf("blank query results=%+v error=%v", results, err)
	}
	if store.calls != 0 {
		t.Fatalf("blank query called the store %d times", store.calls)
	}
	results, err := retriever.Search(context.Background(), memory.SearchQuery{
		Text:       "language",
		Scope:      memory.Scope{Kind: memory.ScopeGlobal},
		Categories: []memory.Category{memory.CategoryKnowledge},
	})
	if err != nil {
		t.Fatalf("category-filtered Search(): %v", err)
	}
	if len(results) != 2 || results[0].ID != "knowledge-a" || results[1].ID != "knowledge-b" {
		t.Fatalf("category-filtered stable results = %+v", results)
	}
}

type readStoreStub struct {
	items []memory.Item
	calls int
	err   error
}

func (s *readStoreStub) Search(_ context.Context, _ memory.SearchQuery) ([]memory.Item, error) {
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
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
