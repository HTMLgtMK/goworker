package memory_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	_ "modernc.org/sqlite"
)

func TestServiceScopedManualCRUDAndCanonicalKeyUniqueness(t *testing.T) {
	store, service, _ := newManualService(t)
	ctx := context.Background()
	operator := memory.Actor{Kind: memory.ActorOperator, ID: "local-operator"}

	global, err := service.Remember(ctx, operator, memory.ManualInput{
		Key:      "  Locale  ",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "English",
	})
	if err != nil {
		t.Fatalf("remember global preference: %v", err)
	}
	if global.Owner != "owner-service-test" || global.Key != "locale" || global.Revision != 1 {
		t.Fatalf("remembered item = %+v", global)
	}
	if global.CreatedAt.IsZero() || global.UpdatedAt.IsZero() || !global.CreatedAt.Equal(global.UpdatedAt) {
		t.Fatalf("initial timestamps are invalid: created=%s updated=%s", global.CreatedAt, global.UpdatedAt)
	}

	if _, err := service.Remember(ctx, operator, memory.ManualInput{
		Key:      "locale",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "French",
	}); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("duplicate canonical key error = %v, want ErrConflict", err)
	}

	sessionItem, err := service.Remember(ctx, operator, memory.ManualInput{
		Key:      "locale",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeSession, ID: "session-a"},
		Content:  "French",
	})
	if err != nil {
		t.Fatalf("remember scoped preference: %v", err)
	}
	if sessionItem.ID == global.ID {
		t.Fatal("same key in a different scope reused the global item ID")
	}

	globalResults, err := service.Search(ctx, operator, memory.SearchQuery{Text: "English", Scope: memory.Scope{Kind: memory.ScopeGlobal}})
	if err != nil {
		t.Fatalf("search global scope: %v", err)
	}
	if len(globalResults) != 1 || globalResults[0].ID != global.ID {
		t.Fatalf("global results = %+v", globalResults)
	}
	sessionResults, err := service.Search(ctx, memory.Actor{Kind: memory.ActorRun, ID: "session-a"}, memory.SearchQuery{Text: "French", Scope: memory.Scope{Kind: memory.ScopeSession, ID: "session-a"}})
	if err != nil {
		t.Fatalf("search session scope: %v", err)
	}
	if len(sessionResults) != 1 || sessionResults[0].ID != sessionItem.ID {
		t.Fatalf("session results = %+v", sessionResults)
	}

	updated, err := service.Update(ctx, operator, memory.UpdateInput{
		ItemID:           global.ID,
		ExpectedRevision: global.Revision,
		ManualInput: memory.ManualInput{
			Key:      "locale",
			Category: memory.CategoryPreference,
			Scope:    memory.Scope{Kind: memory.ScopeGlobal},
			Content:  "French",
		},
	})
	if err != nil {
		t.Fatalf("update item: %v", err)
	}
	if updated.Revision != global.Revision+1 || updated.Content != "French" || !updated.CreatedAt.Equal(global.CreatedAt) || !updated.UpdatedAt.After(global.UpdatedAt) {
		t.Fatalf("updated item did not preserve revision/timestamp invariants: before=%+v after=%+v", global, updated)
	}

	archived, err := service.Archive(ctx, operator, global.ID, updated.Revision)
	if err != nil {
		t.Fatalf("archive item: %v", err)
	}
	if archived.Status != memory.ItemArchived || archived.Revision != updated.Revision+1 {
		t.Fatalf("archived item = %+v", archived)
	}
	if err := service.Forget(ctx, operator, archived.ID, archived.Revision); err != nil {
		t.Fatalf("forget archived item: %v", err)
	}
	activeResults, err := service.Search(ctx, operator, memory.SearchQuery{Text: "French", Scope: memory.Scope{Kind: memory.ScopeGlobal}})
	if err != nil {
		t.Fatalf("search after forget: %v", err)
	}
	if len(activeResults) != 0 {
		t.Fatalf("forgotten item remains visible: %+v", activeResults)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
}

func TestServiceRejectsCallerSuppliedOperatorActorWithoutHostGrant(t *testing.T) {
	store, _, _ := newManualService(t)
	owner := memory.OwnerID("owner-service-test")
	service, err := memory.NewService(owner, store, memory.ServiceOptions{Searcher: retriever.New(owner, store)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Remember(context.Background(), memory.Actor{Kind: memory.ActorOperator, ID: "caller-controlled"}, memory.ManualInput{
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "UTC",
	})
	if !errors.Is(err, memory.ErrUnauthorized) {
		t.Fatalf("caller-supplied operator actor error = %v, want ErrUnauthorized", err)
	}
}

func TestServiceManagementGrantOverridesActorKind(t *testing.T) {
	_, service, _ := newManualService(t)
	_, err := service.Remember(context.Background(), memory.Actor{Kind: memory.ActorRun, ID: "audit-run"}, memory.ManualInput{
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "UTC",
	})
	if err != nil {
		t.Fatalf("typed host management grant was ignored for audit actor: %v", err)
	}
}

func TestServiceUsesRetrieverForActiveAndExplicitHistorySearch(t *testing.T) {
	store, _, _ := newManualService(t)
	ctx := context.Background()
	owner := memory.OwnerID("owner-service-test")
	operator := memory.Actor{Kind: memory.ActorOperator, ID: "operator"}
	content, err := store.Remember(ctx, memory.ManualInput{
		Category: memory.CategoryKnowledge,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "language preference details",
	})
	if err != nil {
		t.Fatal(err)
	}
	exactKey, err := store.Remember(ctx, memory.ManualInput{
		Key:      "language",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "English",
	})
	if err != nil {
		t.Fatal(err)
	}
	task, err := store.Remember(ctx, memory.ManualInput{
		Category: memory.CategoryTask,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "language migration",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Archive(ctx, task.ID, task.Revision); err != nil {
		t.Fatal(err)
	}
	backend := retriever.New(owner, store)
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: backend, Authority: authority, ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatalf("NewService(): %v", err)
	}
	active, err := service.Search(ctx, operator, memory.SearchQuery{Text: "language", Scope: memory.Scope{Kind: memory.ScopeGlobal}})
	if err != nil {
		t.Fatalf("active Search(): %v", err)
	}
	if len(active) != 2 || active[0].ID != exactKey.ID || active[1].ID != content.ID {
		t.Fatalf("active retrieval results = %+v", active)
	}
	history, err := service.Search(ctx, operator, memory.SearchQuery{
		Text:           "language",
		Scope:          memory.Scope{Kind: memory.ScopeGlobal},
		Categories:     []memory.Category{memory.CategoryTask},
		IncludeHistory: true,
	})
	if err != nil {
		t.Fatalf("history Search(): %v", err)
	}
	if len(history) != 1 || history[0].ID != task.ID || history[0].Status != memory.ItemArchived {
		t.Fatalf("history retrieval results = %+v", history)
	}
}

func TestServiceRunSearchRequiresScopedHostGrant(t *testing.T) {
	store, _, _ := newManualService(t)
	owner := memory.OwnerID("owner-service-test")
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{Searcher: retriever.New(owner, store), Authority: authority})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Remember(context.Background(), memory.ManualInput{
		Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "value",
	}); err != nil {
		t.Fatalf("seed run-search result: %v", err)
	}
	actor := memory.Actor{Kind: memory.ActorModel, ID: "audit-model"}
	grant := authority.IssueRunGrant("session-bound", "inc-bound", memory.EvidenceSourceACP, true)
	results, err := service.SearchRun(context.Background(), actor, grant, memory.SearchQuery{Text: "value", Scope: memory.Scope{Kind: memory.ScopeGlobal}})
	if err != nil {
		t.Fatalf("global run search: %v", err)
	}
	if len(results) != 1 || results[0].Score <= 0 || results[0].Item.Content != "value" {
		t.Fatalf("global run search results = %+v, want one scored item", results)
	}
	if _, err := service.SearchRun(context.Background(), actor, grant, memory.SearchQuery{Text: "value", Scope: memory.Scope{Kind: memory.ScopeSession, ID: "other-session"}}); !errors.Is(err, memory.ErrUnauthorized) {
		t.Fatalf("cross-session run search error = %v, want ErrUnauthorized", err)
	}
}

func TestServiceRejectsStoreBoundToAnotherOwner(t *testing.T) {
	store, _, _ := newManualService(t)
	if _, err := memory.NewService(memory.OwnerID("owner-b"), store); !errors.Is(err, memory.ErrOwnerMismatch) {
		t.Fatalf("NewService() owner mismatch error = %v, want ErrOwnerMismatch", err)
	}
}

func TestServiceEvidenceNotifierIsExplicit(t *testing.T) {
	store, _, _ := newManualService(t)
	plain, err := memory.NewService(memory.OwnerID("owner-service-test"), store, memory.ServiceOptions{Searcher: retriever.New(memory.OwnerID("owner-service-test"), store)})
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.NotifyCommitted(context.Background(), memory.EvidenceSignal{SessionID: "session-a"}); err == nil {
		t.Fatal("service silently discarded a committed-evidence signal")
	}
	notifier := &evidenceNotifierStub{}
	wired, err := memory.NewService(memory.OwnerID("owner-service-test"), store, memory.ServiceOptions{Searcher: retriever.New(memory.OwnerID("owner-service-test"), store), Notifier: notifier})
	if err != nil {
		t.Fatal(err)
	}
	if err := wired.NotifyCommitted(context.Background(), memory.EvidenceSignal{SessionID: "session-a"}); err != nil {
		t.Fatalf("forward committed-evidence signal: %v", err)
	}
	if !notifier.notified {
		t.Fatal("committed-evidence signal was not forwarded")
	}
}

type evidenceNotifierStub struct {
	notified bool
}

func (n *evidenceNotifierStub) NotifyCommitted(_ context.Context, _ memory.EvidenceSignal) error {
	n.notified = true
	return nil
}

func TestServiceRequiresConfiguredSearcher(t *testing.T) {
	store, _, _ := newManualService(t)
	if _, err := memory.NewService(memory.OwnerID("owner-service-test"), store); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("NewService() missing searcher error = %v, want ErrInvalid", err)
	}
}

func TestServiceRejectsInvalidCategoryBeforeStoreWrite(t *testing.T) {
	_, service, _ := newManualService(t)
	_, err := service.Remember(context.Background(), memory.Actor{Kind: memory.ActorOperator, ID: "operator"}, memory.ManualInput{
		Category: memory.Category("made-up"),
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "value",
	})
	if !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("invalid category error = %v, want ErrInvalid", err)
	}
}

func TestServicePreservesManualLockAndAuthorizesBeforeScopeValidation(t *testing.T) {
	store, service, path := newManualService(t)
	ctx := context.Background()
	operator := memory.Actor{Kind: memory.ActorOperator, ID: "operator"}
	item, err := service.Remember(ctx, operator, memory.ManualInput{
		Key:      "timezone",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "UTC",
	})
	if err != nil {
		t.Fatalf("remember item: %v", err)
	}

	lockDB, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open lock database: %v", err)
	}
	defer lockDB.Close()
	if _, err := lockDB.Exec(`UPDATE memory_items SET locked = 1 WHERE owner_id = ? AND item_id = ?`, string(item.Owner), string(item.ID)); err != nil {
		t.Fatalf("lock item: %v", err)
	}
	updated, err := service.Update(ctx, operator, memory.UpdateInput{
		ItemID:           item.ID,
		ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key:      item.Key,
			Category: item.Category,
			Scope:    item.Scope,
			Content:  "UTC+00:00",
		},
	})
	if err != nil {
		t.Fatalf("explicit operator update of protected item: %v", err)
	}
	if !updated.Locked {
		t.Fatal("manual update cleared the protection flag")
	}

	deniedService, err := memory.NewService(memory.OwnerID("owner-service-test"), store, memory.ServiceOptions{
		Searcher: retriever.New(memory.OwnerID("owner-service-test"), store),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = deniedService.Remember(ctx, memory.Actor{Kind: memory.ActorOperator, ID: "caller-controlled"}, memory.ManualInput{
		Category: memory.Category("invalid"),
		Scope:    memory.Scope{Kind: memory.ScopeProject, ID: "/repo"},
	})
	if !errors.Is(err, memory.ErrUnauthorized) {
		t.Fatalf("caller-controlled actor error = %v, want ErrUnauthorized before validation", err)
	}
	_, err = service.Remember(ctx, operator, memory.ManualInput{
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeProject, ID: "/repo"},
	})
	if !errors.Is(err, memory.ErrUnsupportedScope) {
		t.Fatalf("authorized unsupported-scope error = %v, want ErrUnsupportedScope", err)
	}
}

func newManualService(t *testing.T) (*sqlite.Store, memory.Service, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := sqlite.Open(path, memory.OwnerID("owner-service-test"))
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close sqlite store: %v", err)
		}
	})
	owner := memory.OwnerID("owner-service-test")
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatalf("create memory authority: %v", err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatalf("create memory service: %v", err)
	}
	return store, service, path
}
