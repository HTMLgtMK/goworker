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

func TestOpenCreatesMemoryServiceSchema(t *testing.T) {
	store := newTransactionTestStore(t)
	rows, err := store.db.Query(`SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		t.Fatalf("list schema tables: %v", err)
	}
	defer rows.Close()
	found := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		found[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate schema tables: %v", err)
	}
	for _, name := range []string{
		"memory_metadata", "memory_items", "memory_revisions", "memory_dirty_sessions",
		"memory_extraction_progress", "memory_jobs", "memory_candidate_batches",
		"memory_candidates", "memory_forget_fences", "memory_revoked_evidence", "memory_audit",
	} {
		if !found[name] {
			t.Errorf("schema is missing table %q", name)
		}
	}
}

func TestWriteTransactionHonorsCancellation(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := store.writeTx(ctx, func(*sql.Tx) error {
		t.Fatal("write callback ran after context cancellation")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("writeTx error = %v, want context.Canceled", err)
	}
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
