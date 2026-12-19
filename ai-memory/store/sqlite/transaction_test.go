package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func newTransactionTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "memory.sqlite"), "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestOpenSetsSchemaVersion(t *testing.T) {
	store := newTransactionTestStore(t)
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if version != 1 {
		t.Fatalf("schema version = %d, want 1", version)
	}
}

func TestWriteTransactionRollsBackAsOneUnit(t *testing.T) {
	store := newTransactionTestStore(t)
	rollback := errors.New("abort transaction")
	err := store.writeTx(context.Background(), func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO memory_items (owner_id, item_id, revision) VALUES (?, ?, ?)`, "owner-a", "item-a", 1); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("writeTx error = %v, want rollback cause", err)
	}

	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND item_id = ?`, "owner-a", "item-a").Scan(&count); err != nil {
		t.Fatalf("count after rollback: %v", err)
	}
	if count != 0 {
		t.Fatalf("rows after rollback = %d, want 0", count)
	}
}

func TestRevisionCompareAndSwapIsIdempotent(t *testing.T) {
	store := newTransactionTestStore(t)
	if _, err := store.db.Exec(`INSERT INTO memory_items (owner_id, item_id, revision) VALUES (?, ?, ?)`, "owner-a", "item-a", 1); err != nil {
		t.Fatalf("insert initial item: %v", err)
	}
	advance := func(expected int) (int64, error) {
		var changed int64
		err := store.writeTx(context.Background(), func(tx *sql.Tx) error {
			result, err := tx.Exec(`UPDATE memory_items SET revision = revision + 1 WHERE owner_id = ? AND item_id = ? AND revision = ?`, "owner-a", "item-a", expected)
			if err != nil {
				return err
			}
			changed, err = result.RowsAffected()
			return err
		})
		return changed, err
	}

	if changed, err := advance(1); err != nil || changed != 1 {
		t.Fatalf("first CAS = (%d, %v), want (1, nil)", changed, err)
	}
	if changed, err := advance(1); err != nil || changed != 0 {
		t.Fatalf("replayed CAS = (%d, %v), want (0, nil)", changed, err)
	}
	var revision int
	if err := store.db.QueryRow(`SELECT revision FROM memory_items WHERE owner_id = ? AND item_id = ?`, "owner-a", "item-a").Scan(&revision); err != nil {
		t.Fatal(err)
	}
	if revision != 2 {
		t.Fatalf("revision after replay = %d, want 2", revision)
	}
}

func TestOwnerCompositeKeysConstrainRevisions(t *testing.T) {
	store := newTransactionTestStore(t)
	for _, owner := range []string{"owner-a", "owner-b"} {
		if _, err := store.db.Exec(`INSERT INTO memory_items (owner_id, item_id, revision) VALUES (?, ?, ?)`, owner, "same-id", 1); err != nil {
			t.Fatalf("insert item for %s: %v", owner, err)
		}
	}
	if _, err := store.db.Exec(`INSERT INTO memory_revisions (owner_id, item_id, revision) VALUES (?, ?, ?)`, "owner-a", "same-id", 1); err != nil {
		t.Fatalf("insert matching revision: %v", err)
	}
	if _, err := store.db.Exec(`INSERT INTO memory_revisions (owner_id, item_id, revision) VALUES (?, ?, ?)`, "owner-c", "same-id", 1); err == nil {
		t.Fatal("revision with a different owner was accepted for an existing item ID")
	}
}
