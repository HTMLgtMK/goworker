package sqlite

import (
	"context"
	"errors"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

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

	var itemCount, revisionCount, fenceCount, auditCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&itemCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_revisions WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&revisionCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_forget_fences WHERE owner_id = ? AND identity_key = ?`, string(store.ownerID), item.Key).Scan(&fenceCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_audit WHERE owner_id = ? AND item_id = ?`, string(store.ownerID), string(item.ID)).Scan(&auditCount); err != nil {
		t.Fatal(err)
	}
	if itemCount != 0 || revisionCount != 0 || fenceCount != 1 || auditCount == 0 {
		t.Fatalf("forget counts: items=%d revisions=%d fences=%d audit=%d", itemCount, revisionCount, fenceCount, auditCount)
	}
	auditRows, err := store.db.Query(`SELECT operation, source_type, reason_code FROM memory_audit WHERE owner_id = ?`, string(store.ownerID))
	if err != nil {
		t.Fatal(err)
	}
	defer auditRows.Close()
	for auditRows.Next() {
		var operation, sourceType, reason string
		if err := auditRows.Scan(&operation, &sourceType, &reason); err != nil {
			t.Fatal(err)
		}
		if operation != "forget" || sourceType != "manual" || reason == "synthetic-sensitive-body" || reason == "replacement-body" {
			t.Errorf("audit leaked content or has unexpected metadata: %q %q %q", operation, sourceType, reason)
		}
	}
	if err := auditRows.Err(); err != nil {
		t.Fatal(err)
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
