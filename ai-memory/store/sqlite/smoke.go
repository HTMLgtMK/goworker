//go:build memory_sqlite_smoke

package sqlite

import (
	"database/sql"
	"fmt"
	"net/url"

	_ "modernc.org/sqlite"
)

// RunSmoke verifies SQLite persistence and transaction rollback on the current target.
func RunSmoke(path string) error {
	dsn := (&url.URL{Scheme: "file", Path: path}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("open sqlite: %w", err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS smoke (id INTEGER PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		return fmt.Errorf("create smoke table: %w", err)
	}
	if _, err := db.Exec(`INSERT INTO smoke (id, value) VALUES (1, 'before') ON CONFLICT(id) DO UPDATE SET value = excluded.value`); err != nil {
		return fmt.Errorf("write initial value: %w", err)
	}

	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("begin rollback probe: %w", err)
	}
	if _, err := tx.Exec(`UPDATE smoke SET value = 'uncommitted' WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("write rollback probe: %w", err)
	}
	if err := tx.Rollback(); err != nil {
		return fmt.Errorf("rollback probe: %w", err)
	}

	var got string
	if err := db.QueryRow(`SELECT value FROM smoke WHERE id = 1`).Scan(&got); err != nil {
		return fmt.Errorf("read rolled back value: %w", err)
	}
	if got != "before" {
		return fmt.Errorf("rollback left value %q, want %q", got, "before")
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("close before reopen: %w", err)
	}

	db, err = sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("reopen sqlite: %w", err)
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT value FROM smoke WHERE id = 1`).Scan(&got); err != nil {
		return fmt.Errorf("read after reopen: %w", err)
	}
	if got != "before" {
		return fmt.Errorf("reopened value %q, want %q", got, "before")
	}
	return nil
}
