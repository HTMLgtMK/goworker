package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
		"memory_extraction_progress", "memory_jobs", "memory_job_attempts", "memory_candidate_batches",
		"memory_candidates", "memory_conflicts", "memory_forget_fences", "memory_revoked_evidence", "memory_audit",
		"memory_import_state", "memory_imported_items",
	} {
		if !found[name] {
			t.Errorf("schema is missing table %q", name)
		}
	}
}

func TestWriteTransactionBoundsBusyWait(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	locker, err := sql.Open("sqlite", databaseDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	defer locker.Close()
	locker.SetMaxOpenConns(1)
	lockTx, err := locker.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin competing writer: %v", err)
	}
	defer lockTx.Rollback()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = store.writeTx(ctx, func(*sql.Tx) error { return nil })
	if err == nil {
		t.Fatal("write transaction succeeded while another writer held the database")
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("busy write took %s, exceeded the bounded wait", elapsed)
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

func TestWriteTransactionRollsBackWhenCanceledAfterCallbackStarts(t *testing.T) {
	store := newTransactionTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := store.writeTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO memory_items (owner_id, item_id, revision) VALUES (?, ?, ?)`, "owner-a", "item-canceled", 1); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("writeTx error = %v, want context.Canceled", err)
	}

	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM memory_items WHERE owner_id = ? AND item_id = ?`, "owner-a", "item-canceled").Scan(&count); err != nil {
		t.Fatalf("count after canceled transaction: %v", err)
	}
	if count != 0 {
		t.Fatalf("rows after canceled transaction = %d, want 0", count)
	}
}

func TestCandidateForeignKeyIndexesHaveLeadingColumns(t *testing.T) {
	store := newTransactionTestStore(t)
	for _, tt := range []struct {
		table   string
		columns []string
	}{
		{table: "memory_candidates", columns: []string{"owner_id", "batch_id"}},
		{table: "memory_conflicts", columns: []string{"owner_id", "candidate_id"}},
	} {
		t.Run(tt.table, func(t *testing.T) {
			assertIndexWithLeadingColumns(t, store.db, tt.table, tt.columns)
		})
	}
}

func assertIndexWithLeadingColumns(t *testing.T, db *sql.DB, table string, want []string) {
	t.Helper()

	rows, err := db.Query(`PRAGMA index_list(` + table + `)`)
	if err != nil {
		t.Fatalf("list indexes for %s: %v", table, err)
	}
	var indexNames []string
	for rows.Next() {
		var seq, unique, partial int
		var name, origin string
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			rows.Close()
			t.Fatalf("scan index for %s: %v", table, err)
		}
		indexNames = append(indexNames, name)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatalf("iterate indexes for %s: %v", table, err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close indexes for %s: %v", table, err)
	}

	for _, name := range indexNames {
		quotedName := `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
		columns, err := db.Query(`PRAGMA index_info(` + quotedName + `)`)
		if err != nil {
			t.Fatalf("read columns for index %q: %v", name, err)
		}
		var got []string
		for columns.Next() {
			var seq, columnID int
			var column string
			if err := columns.Scan(&seq, &columnID, &column); err != nil {
				columns.Close()
				t.Fatalf("scan columns for index %q: %v", name, err)
			}
			got = append(got, column)
		}
		if err := columns.Err(); err != nil {
			columns.Close()
			t.Fatalf("iterate columns for index %q: %v", name, err)
		}
		if err := columns.Close(); err != nil {
			t.Fatalf("close columns for index %q: %v", name, err)
		}
		if hasLeadingColumns(got, want) {
			return
		}
	}

	t.Fatalf("%s has no index with leading columns %v", table, want)
}

func hasLeadingColumns(got, want []string) bool {
	if len(got) < len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestOpenSetsSchemaVersion(t *testing.T) {
	store := newTransactionTestStore(t)
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	if version != 6 {
		t.Fatalf("schema version = %d, want 6", version)
	}
}

func TestInitializeSchemaMigratesVersionOneImportColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	db, err := sql.Open("sqlite", databaseDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE memory_items (owner_id TEXT NOT NULL, item_id TEXT NOT NULL, PRIMARY KEY (owner_id, item_id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE memory_candidates (owner_id TEXT NOT NULL, batch_id TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE memory_conflicts (owner_id TEXT NOT NULL, candidate_id TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE memory_jobs (owner_id TEXT NOT NULL, job_id TEXT NOT NULL, PRIMARY KEY (owner_id, job_id))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	if err := initializeSchema(db); err != nil {
		t.Fatalf("migrate schema version 1: %v", err)
	}
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 6 {
		t.Fatalf("migrated schema version = %d, want 6", version)
	}
	assertIndexWithLeadingColumns(t, db, "memory_candidates", []string{"owner_id", "batch_id"})
	assertIndexWithLeadingColumns(t, db, "memory_conflicts", []string{"owner_id", "candidate_id"})
	for _, column := range []string{"legacy_id", "source_type"} {
		var count int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('memory_items') WHERE name = ?`, column).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Errorf("migrated memory_items is missing %q", column)
		}
	}
}

func TestInitializeSchemaMigratesVersionTwoIndexes(t *testing.T) {
	store := newTransactionTestStore(t)
	for _, index := range []string{"memory_candidates_owner_batch", "memory_conflicts_owner_candidate"} {
		if _, err := store.db.Exec(`DROP INDEX ` + index); err != nil {
			t.Fatalf("drop index %s: %v", index, err)
		}
	}
	if _, err := store.db.Exec(`DROP TABLE memory_job_attempts`); err != nil {
		t.Fatalf("drop v4 attempt ledger: %v", err)
	}
	if _, err := store.db.Exec(`PRAGMA user_version = 2`); err != nil {
		t.Fatal(err)
	}
	if err := initializeSchema(store.db); err != nil {
		t.Fatalf("migrate schema version 2: %v", err)
	}
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 6 {
		t.Fatalf("migrated schema version = %d, want 6", version)
	}
	assertIndexWithLeadingColumns(t, store.db, "memory_candidates", []string{"owner_id", "batch_id"})
	assertIndexWithLeadingColumns(t, store.db, "memory_conflicts", []string{"owner_id", "candidate_id"})
}

func TestInitializeSchemaMigratesVersionThreeAttemptLedger(t *testing.T) {
	store := newTransactionTestStore(t)
	if _, err := store.db.Exec(`DROP TABLE memory_job_attempts`); err != nil {
		t.Fatalf("drop v4 attempt ledger: %v", err)
	}
	if _, err := store.db.Exec(`PRAGMA user_version = 3`); err != nil {
		t.Fatal(err)
	}
	if err := initializeSchema(store.db); err != nil {
		t.Fatalf("migrate schema version 3: %v", err)
	}
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 6 {
		t.Fatalf("migrated schema version = %d, want 6", version)
	}
	assertIndexWithLeadingColumns(t, store.db, "memory_job_attempts", []string{"owner_id", "budget_day"})
}

func TestOpenValidatesDurableConnectionSettings(t *testing.T) {
	store := newTransactionTestStore(t)
	var foreignKeys, synchronous int
	var journalMode string
	if err := store.db.QueryRow(`PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		t.Fatal(err)
	}
	if foreignKeys != 1 || !strings.EqualFold(journalMode, "delete") || synchronous != 2 {
		t.Fatalf("connection settings = foreign_keys:%d journal_mode:%q synchronous:%d", foreignKeys, journalMode, synchronous)
	}
}

func TestSchemaV6AddsExplicitForgetReauthorization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if _, err := store.db.Exec(`ALTER TABLE memory_forget_fences DROP COLUMN reauthorized`); err != nil {
		t.Fatalf("prepare v5 fence table: %v", err)
	}
	if _, err := store.db.Exec(`ALTER TABLE memory_conflicts DROP COLUMN resolution`); err != nil {
		t.Fatalf("prepare v5 conflict table: %v", err)
	}
	if _, err := store.db.Exec(`ALTER TABLE memory_conflicts DROP COLUMN revision`); err != nil {
		t.Fatalf("prepare v5 conflict table: %v", err)
	}
	if _, err := store.db.Exec(`PRAGMA user_version = 5`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, "owner-a")
	if err != nil {
		t.Fatalf("migrate v5 store: %v", err)
	}
	defer store.Close()
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 6 {
		t.Fatalf("schema version = %d; want 6", version)
	}
	rows, err := store.db.Query(`PRAGMA table_info(memory_forget_fences)`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notNull, primaryKey int
		var name, columnType string
		var defaultValue any
		if err := rows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			t.Fatal(err)
		}
		if name == "reauthorized" {
			return
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Fatal("memory_forget_fences is missing the reauthorized column")
}

func TestOpenRejectsUnsupportedSchemaVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	store, err := Open(path, "owner-a")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if _, err := store.db.Exec(`PRAGMA user_version = 7`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, "owner-a")
	if reopened != nil {
		_ = reopened.Close()
	}
	if err == nil {
		t.Fatal("unsupported schema version was accepted")
	}
}

func TestVerifyConnectionSettingsRejectsUnsafePragma(t *testing.T) {
	for _, tc := range []struct {
		name   string
		pragma string
	}{
		{name: "foreign keys disabled", pragma: `PRAGMA foreign_keys = OFF`},
		{name: "write-ahead journal", pragma: `PRAGMA journal_mode = WAL`},
		{name: "non-full synchronous", pragma: `PRAGMA synchronous = NORMAL`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTransactionTestStore(t)
			if _, err := store.db.Exec(tc.pragma); err != nil {
				t.Fatalf("change pragma: %v", err)
			}
			if err := verifyConnectionSettings(store.db); err == nil {
				t.Fatal("unsafe SQLite connection settings were accepted")
			}
		})
	}
}

func TestInitializeSchemaRejectsUnversionedApplicationTables(t *testing.T) {
	store := newTransactionTestStore(t)
	if _, err := store.db.Exec(`PRAGMA user_version = 0`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`CREATE TABLE unexpected (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := initializeSchema(store.db); err == nil {
		t.Fatal("unversioned application tables were accepted")
	}
}

func TestInitializeSchemaRollsBackAfterDDLFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "memory.sqlite")
	db, err := sql.Open("sqlite", databaseDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE memory_metadata (singleton INTEGER PRIMARY KEY, owner_id TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO memory_metadata (singleton, owner_id) VALUES (1, 'owner-a')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA query_only = ON`); err != nil {
		t.Fatal(err)
	}
	if err := initializeSchema(db); err == nil {
		t.Fatal("schema initialization succeeded on a read-only connection")
	}
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 0 {
		t.Fatalf("schema version after failed initialization = %d, want 0", version)
	}
}

func TestSQLiteSetupRejectsClosedDatabase(t *testing.T) {
	store := newTransactionTestStore(t)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bindDatabaseOwner(store.db, "owner-a", true); err == nil {
		t.Fatal("owner binding succeeded on a closed database")
	}
	if err := initializeSchema(store.db); err == nil {
		t.Fatal("schema initialization succeeded on a closed database")
	}
	if err := verifyConnectionSettings(store.db); err == nil {
		t.Fatal("connection verification succeeded on a closed database")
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
