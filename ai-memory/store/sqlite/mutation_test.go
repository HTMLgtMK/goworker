package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestManualMutationsRejectMissingStaleAndIdentityChanges(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	if _, err := store.Get(ctx, " "); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Get() empty ID error = %v, want ErrInvalid", err)
	}
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("Get() missing ID error = %v, want ErrNotFound", err)
	}
	if _, err := store.Update(ctx, memory.UpdateInput{ManualInput: memory.ManualInput{
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "value",
	}}); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Update() empty input error = %v, want ErrInvalid", err)
	}
	if _, err := store.Archive(ctx, "", 0); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Archive() empty input error = %v, want ErrInvalid", err)
	}
	if err := store.Forget(ctx, "", 0); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Forget() empty input error = %v, want ErrInvalid", err)
	}
	item, err := store.Remember(ctx, memory.ManualInput{
		Key:      "stable-key",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "value",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, memory.UpdateInput{
		ItemID:           item.ID,
		ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key:      "changed-key",
			Category: item.Category,
			Scope:    item.Scope,
			Content:  "new value",
		},
	}); !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Update() identity change error = %v, want ErrInvalid", err)
	}
	if _, err := store.Archive(ctx, item.ID, item.Revision+1); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("Archive() stale revision error = %v, want ErrConflict", err)
	}
	if err := store.Forget(ctx, "missing", 1); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("Forget() missing item error = %v, want ErrNotFound", err)
	}
}

func TestRememberRejectsDuplicateActiveCanonicalKey(t *testing.T) {
	store := newTransactionTestStore(t)
	input := memory.ManualInput{
		Key:      "same-key",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "first value",
	}
	if _, err := store.Remember(context.Background(), input); err != nil {
		t.Fatalf("first Remember(): %v", err)
	}
	input.Content = "duplicate value"
	if _, err := store.Remember(context.Background(), input); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("duplicate Remember() error = %v, want ErrConflict", err)
	}
}

func TestManualMutationRevisionCASAndArchive(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key:      "locale",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "English",
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	if item.Owner != store.ownerID || item.Revision != 1 || item.CreatedAt.IsZero() || !item.CreatedAt.Equal(item.UpdatedAt) {
		t.Fatalf("created item = %+v", item)
	}

	updated, err := store.Update(ctx, memory.UpdateInput{
		ItemID:           item.ID,
		ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key:      item.Key,
			Category: item.Category,
			Scope:    item.Scope,
			Content:  "French",
		},
	})
	if err != nil {
		t.Fatalf("Update(): %v", err)
	}
	if updated.Revision != item.Revision+1 || updated.Content != "French" || !updated.CreatedAt.Equal(item.CreatedAt) || !updated.UpdatedAt.After(item.UpdatedAt) {
		t.Fatalf("updated item = %+v", updated)
	}

	if _, err := store.Update(ctx, memory.UpdateInput{
		ItemID:           item.ID,
		ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key:      item.Key,
			Category: item.Category,
			Scope:    item.Scope,
			Content:  "Stale write",
		},
	}); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("stale Update() error = %v, want ErrConflict", err)
	}

	archived, err := store.Archive(ctx, updated.ID, updated.Revision)
	if err != nil {
		t.Fatalf("Archive(): %v", err)
	}
	if archived.Status != memory.ItemArchived || archived.Revision != updated.Revision+1 {
		t.Fatalf("archived item = %+v", archived)
	}
	loaded, err := store.Get(ctx, item.ID)
	if err != nil {
		t.Fatalf("Get() archived item: %v", err)
	}
	if loaded.Status != memory.ItemArchived || loaded.Content != "French" {
		t.Fatalf("archived history was not retained: %+v", loaded)
	}
}

func TestManualForgetPurgesItemAndRevisionsAndWritesContentFreeFence(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	item, err := store.Remember(ctx, memory.ManualInput{
		Key:      "private-note",
		Category: memory.CategoryKnowledge,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "synthetic-sensitive-body",
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	updated, err := store.Update(ctx, memory.UpdateInput{
		ItemID:           item.ID,
		ExpectedRevision: item.Revision,
		ManualInput: memory.ManualInput{
			Key:      item.Key,
			Category: item.Category,
			Scope:    item.Scope,
			Content:  "replacement-body",
		},
	})
	if err != nil {
		t.Fatalf("Update(): %v", err)
	}
	if err := store.Forget(ctx, item.ID, updated.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	if _, err := store.Get(ctx, item.ID); !errors.Is(err, memory.ErrNotFound) {
		t.Fatalf("Get() forgotten item error = %v, want ErrNotFound", err)
	}
	recreated, err := store.Remember(ctx, memory.ManualInput{
		Key:      "private-note",
		Category: memory.CategoryKnowledge,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "new explicit remember",
	})
	if err != nil {
		t.Fatalf("re-remember explicitly forgotten key: %v", err)
	}
	if err := store.Forget(ctx, recreated.ID, recreated.Revision); err != nil {
		t.Fatalf("forget re-remembered item: %v", err)
	}

	var itemCount, revisionCount, fenceCount, auditCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&itemCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_revisions WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&revisionCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_forget_fences WHERE owner_id = ? AND scope_kind = ? AND scope_id = ? AND category = ?`, string(store.ownerID), string(item.Scope.Kind), item.Scope.ID, string(item.Category)).Scan(&fenceCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_audit WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&auditCount); err != nil {
		t.Fatal(err)
	}
	if itemCount != 0 || revisionCount != 0 || fenceCount != 1 || auditCount == 0 {
		t.Fatalf("forget counts: items=%d revisions=%d fences=%d audit=%d", itemCount, revisionCount, fenceCount, auditCount)
	}
	var fenceIdentity string
	if err := store.db.QueryRow(`SELECT identity_key FROM memory_forget_fences WHERE owner_id = ? AND scope_kind = ? AND scope_id = ? AND category = ?`, string(store.ownerID), string(item.Scope.Kind), item.Scope.ID, string(item.Category)).Scan(&fenceIdentity); err != nil {
		t.Fatal(err)
	}
	if fenceIdentity == item.Key || strings.Contains(fenceIdentity, item.Key) {
		t.Fatalf("forget fence exposed the free-form key: %q", fenceIdentity)
	}
	auditRows, err := store.db.Query(`SELECT operation, source_type, reason_code FROM memory_audit WHERE owner_id = ?`, string(store.ownerID))
	if err != nil {
		t.Fatal(err)
	}
	defer auditRows.Close()
	foundForgetAudit := false
	for auditRows.Next() {
		var operation, sourceType, reason string
		if err := auditRows.Scan(&operation, &sourceType, &reason); err != nil {
			t.Fatal(err)
		}
		if operation == "forget" && sourceType == "manual" {
			foundForgetAudit = true
		}
		if reason == "synthetic-sensitive-body" || reason == "replacement-body" {
			t.Errorf("audit leaked content: %q %q %q", operation, sourceType, reason)
		}
	}
	if err := auditRows.Err(); err != nil {
		t.Fatal(err)
	}
	if !foundForgetAudit {
		t.Fatal("forget audit record is missing")
	}
}

func TestManualForgetRejectsStaleRevision(t *testing.T) {
	store := newTransactionTestStore(t)
	item, err := store.Remember(context.Background(), memory.ManualInput{
		Key:      "preference",
		Category: memory.CategoryPreference,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "value",
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	if err := store.Forget(context.Background(), item.ID, item.Revision+1); !errors.Is(err, memory.ErrConflict) {
		t.Fatalf("stale Forget() error = %v, want ErrConflict", err)
	}
	if _, err := store.Get(context.Background(), item.ID); err != nil {
		t.Fatalf("stale forget removed item: %v", err)
	}
}

func TestManualMutationRejectsInvalidTaskValue(t *testing.T) {
	store := newTransactionTestStore(t)
	_, err := store.Remember(context.Background(), memory.ManualInput{
		Category: memory.CategoryTask,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "task title",
		Value:    []byte(`[]`),
	})
	if !errors.Is(err, memory.ErrInvalid) {
		t.Fatalf("Remember() task value error = %v, want ErrInvalid", err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ?`, string(store.ownerID)).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("invalid task value created %d items", count)
	}
}

func TestSQLiteSearchFiltersOwnerScopeCategoryExpiryHistoryAndLimit(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	remember := func(key string, category memory.Category, scope memory.Scope) memory.Item {
		t.Helper()
		item, err := store.Remember(ctx, memory.ManualInput{Key: key, Category: category, Scope: scope, Content: key})
		if err != nil {
			t.Fatalf("Remember(%q): %v", key, err)
		}
		return item
	}
	globalPreference := remember("global-pref", memory.CategoryPreference, memory.Scope{Kind: memory.ScopeGlobal})
	sessionPreference := remember("session-pref", memory.CategoryPreference, memory.Scope{Kind: memory.ScopeSession, ID: "session-a"})
	globalKnowledge := remember("global-knowledge", memory.CategoryKnowledge, memory.Scope{Kind: memory.ScopeGlobal})
	task := remember("global-task", memory.CategoryTask, memory.Scope{Kind: memory.ScopeGlobal})
	archivedTask, err := store.Archive(ctx, task.ID, task.Revision)
	if err != nil {
		t.Fatalf("Archive() task: %v", err)
	}
	expired := remember("expired-pref", memory.CategoryPreference, memory.Scope{Kind: memory.ScopeGlobal})
	if _, err := store.db.Exec(`UPDATE memory_items SET valid_until = ? WHERE owner_id = ? AND item_id = ?`, time.Now().Add(-time.Second).UnixNano(), string(store.ownerID), string(expired.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO memory_items (owner_id, item_id, category, scope_kind, content, status, updated_at) VALUES ('owner-b', 'other-owner', 'preference', 'global', 'foreign', 'active', ?)`, time.Now().UnixNano()); err != nil {
		t.Fatal(err)
	}

	preferenceOnly, err := store.Search(ctx, memory.SearchQuery{
		Scope:      memory.Scope{Kind: memory.ScopeGlobal},
		Categories: []memory.Category{memory.CategoryPreference},
		Limit:      1,
	})
	if err != nil {
		t.Fatalf("Search(preferences): %v", err)
	}
	if len(preferenceOnly) != 1 || preferenceOnly[0].ID != globalPreference.ID {
		t.Fatalf("bounded preference results = %+v", preferenceOnly)
	}

	globalHistory, err := store.Search(ctx, memory.SearchQuery{
		Scope:          memory.Scope{Kind: memory.ScopeGlobal},
		IncludeHistory: true,
		Limit:          1000,
	})
	if err != nil {
		t.Fatalf("Search(history): %v", err)
	}
	found := make(map[memory.ItemID]memory.Item, len(globalHistory))
	for _, item := range globalHistory {
		found[item.ID] = item
		if item.Owner != store.ownerID || item.Scope.Kind != memory.ScopeGlobal {
			t.Errorf("Search() returned wrong owner or scope: %+v", item)
		}
	}
	for _, id := range []memory.ItemID{globalPreference.ID, globalKnowledge.ID, archivedTask.ID} {
		if _, ok := found[id]; !ok {
			t.Errorf("Search(history) omitted %q: %+v", id, globalHistory)
		}
	}
	for _, id := range []memory.ItemID{sessionPreference.ID, expired.ID, "other-owner"} {
		if _, ok := found[id]; ok {
			t.Errorf("Search(history) leaked %q: %+v", id, globalHistory)
		}
	}

	sessionResults, err := store.Search(ctx, memory.SearchQuery{Scope: sessionPreference.Scope})
	if err != nil {
		t.Fatalf("Search(session): %v", err)
	}
	if len(sessionResults) != 1 || sessionResults[0].ID != sessionPreference.ID {
		t.Fatalf("session results = %+v", sessionResults)
	}
}

func TestSQLiteSearchRejectsInvalidScopeAndCategory(t *testing.T) {
	store := newTransactionTestStore(t)
	for _, query := range []memory.SearchQuery{
		{Scope: memory.Scope{Kind: memory.ScopeProject, ID: "/repo"}},
		{Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{"unknown"}},
	} {
		if _, err := store.Search(context.Background(), query); !errors.Is(err, memory.ErrInvalid) && !errors.Is(err, memory.ErrUnsupportedScope) {
			t.Errorf("Search(%+v) error = %v, want scope/category validation", query, err)
		}
	}
}

func TestManualTaskStatePersistsAcrossUpdateAndArchive(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx := context.Background()
	task, err := store.Remember(ctx, memory.ManualInput{
		Category: memory.CategoryTask,
		Scope:    memory.Scope{Kind: memory.ScopeGlobal},
		Content:  "task title",
		Value:    []byte(`{"details":"retained","status":"closed"}`),
	})
	if err != nil {
		t.Fatalf("Remember() task: %v", err)
	}
	assertTaskState(t, store, task.ID, "open")
	updated, err := store.Update(ctx, memory.UpdateInput{
		ItemID:           task.ID,
		ExpectedRevision: task.Revision,
		ManualInput: memory.ManualInput{
			Category: memory.CategoryTask,
			Scope:    task.Scope,
			Content:  "updated title",
			Value:    []byte(`{"details":"updated"}`),
		},
	})
	if err != nil {
		t.Fatalf("Update() task: %v", err)
	}
	var taskValue map[string]string
	if err := json.Unmarshal(updated.Value, &taskValue); err != nil {
		t.Fatal(err)
	}
	if taskValue["details"] != "updated" || taskValue["status"] != "open" {
		t.Fatalf("updated task value = %s", updated.Value)
	}
	assertTaskState(t, store, task.ID, "open")
	archived, err := store.Archive(ctx, task.ID, updated.Revision)
	if err != nil {
		t.Fatalf("Archive() task: %v", err)
	}
	if err := json.Unmarshal(archived.Value, &taskValue); err != nil {
		t.Fatal(err)
	}
	if taskValue["status"] != "closed" {
		t.Fatalf("archived task value = %s", archived.Value)
	}
	assertTaskState(t, store, task.ID, "closed")
}

func assertTaskState(t *testing.T, store *Store, itemID memory.ItemID, want string) {
	t.Helper()
	var got string
	if err := store.db.QueryRow(`SELECT task_state FROM memory_items WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(itemID)).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("task_state = %q, want %q", got, want)
	}
}

func TestManualMutationRejectsUnsupportedScopeWithoutWriting(t *testing.T) {
	store := newTransactionTestStore(t)
	_, err := store.Remember(context.Background(), memory.ManualInput{
		Key:      "project-value",
		Category: memory.CategoryKnowledge,
		Scope:    memory.Scope{Kind: memory.ScopeProject, ID: "/repo"},
		Content:  "value",
	})
	if !errors.Is(err, memory.ErrUnsupportedScope) {
		t.Fatalf("Remember() unsupported scope error = %v, want ErrUnsupportedScope", err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ?`, string(store.ownerID)).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("unsupported-scope write created %d items", count)
	}
}
