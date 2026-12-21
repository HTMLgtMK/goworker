package sqlite

import (
	"context"
	"database/sql"
	"fmt"
)

const schemaVersion = 6

var schemaStatements = []string{
	`CREATE TABLE memory_items (
		owner_id TEXT NOT NULL,
		item_id TEXT NOT NULL,
		legacy_id TEXT NOT NULL DEFAULT '',
		source_type TEXT NOT NULL DEFAULT 'manual',
		canonical_key TEXT NOT NULL DEFAULT '',
		category TEXT NOT NULL DEFAULT 'legacy' CHECK (category IN ('profile', 'preference', 'knowledge', 'experience', 'task', 'legacy')),
		scope_kind TEXT NOT NULL DEFAULT 'global' CHECK (scope_kind IN ('global', 'session')),
		scope_id TEXT NOT NULL DEFAULT '',
		content TEXT NOT NULL DEFAULT '',
		value_json BLOB,
		tags_json BLOB NOT NULL DEFAULT '[]',
		status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disputed', 'superseded', 'archived')),
		task_state TEXT CHECK (task_state IS NULL OR task_state IN ('open', 'closed')),
		locked INTEGER NOT NULL DEFAULT 0 CHECK (locked IN (0, 1)),
		revision INTEGER NOT NULL DEFAULT 1 CHECK (revision > 0),
		provenance_json BLOB NOT NULL DEFAULT '[]',
		created_at INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL DEFAULT 0,
		valid_until INTEGER,
		PRIMARY KEY (owner_id, item_id),
		CHECK ((scope_kind = 'global' AND scope_id = '') OR (scope_kind = 'session' AND scope_id <> ''))
	)`,
	`CREATE UNIQUE INDEX memory_items_active_key ON memory_items (owner_id, scope_kind, scope_id, category, canonical_key)
		WHERE canonical_key <> '' AND status IN ('active', 'disputed')`,
	`CREATE TABLE memory_revisions (
		owner_id TEXT NOT NULL,
		item_id TEXT NOT NULL,
		revision INTEGER NOT NULL CHECK (revision > 0),
		category TEXT NOT NULL DEFAULT 'legacy' CHECK (category IN ('profile', 'preference', 'knowledge', 'experience', 'task', 'legacy')),
		scope_kind TEXT NOT NULL DEFAULT 'global' CHECK (scope_kind IN ('global', 'session')),
		scope_id TEXT NOT NULL DEFAULT '',
		canonical_key TEXT NOT NULL DEFAULT '',
		content TEXT NOT NULL DEFAULT '',
		value_json BLOB,
		tags_json BLOB NOT NULL DEFAULT '[]',
		status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disputed', 'superseded', 'archived')),
		locked INTEGER NOT NULL DEFAULT 0 CHECK (locked IN (0, 1)),
		provenance_json BLOB NOT NULL DEFAULT '[]',
		reason_code TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, item_id, revision),
		FOREIGN KEY (owner_id, item_id) REFERENCES memory_items (owner_id, item_id) ON DELETE CASCADE
	)`,
	`CREATE TABLE memory_dirty_sessions (
		owner_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		incarnation TEXT NOT NULL,
		branch_id TEXT NOT NULL DEFAULT '',
		head_offset INTEGER NOT NULL DEFAULT 0,
		generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
		trigger TEXT NOT NULL DEFAULT '',
		debounce_until INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, session_id, incarnation)
	)`,
	`CREATE TABLE memory_extraction_progress (
		owner_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		incarnation TEXT NOT NULL,
		acknowledged_refs_json BLOB NOT NULL DEFAULT '[]',
		reserved_batch_id TEXT NOT NULL DEFAULT '',
		generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
		updated_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, session_id, incarnation)
	)`,
	`CREATE TABLE memory_jobs (
		owner_id TEXT NOT NULL,
		job_id TEXT NOT NULL,
		kind TEXT NOT NULL,
		status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'retry_wait', 'succeeded', 'failed', 'cancelled')),
		attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
		retry_at INTEGER NOT NULL DEFAULT 0,
		evidence_snapshot_json BLOB NOT NULL DEFAULT '[]',
		budget_reserved INTEGER NOT NULL DEFAULT 0 CHECK (budget_reserved >= 0),
		usage_tokens INTEGER NOT NULL DEFAULT 0 CHECK (usage_tokens >= 0),
		reason_code TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, job_id)
	)`,
	`CREATE TABLE memory_candidate_batches (
		owner_id TEXT NOT NULL,
		batch_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		incarnation TEXT NOT NULL,
		generation INTEGER NOT NULL CHECK (generation >= 0),
		original_refs_json BLOB NOT NULL DEFAULT '[]',
		provider_input_lineage_json BLOB NOT NULL DEFAULT '[]',
		status TEXT NOT NULL,
		created_at INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, batch_id)
	)`,
	`CREATE TABLE memory_candidates (
		owner_id TEXT NOT NULL,
		candidate_id TEXT NOT NULL,
		batch_id TEXT NOT NULL,
		payload_json BLOB NOT NULL,
		disposition TEXT NOT NULL DEFAULT 'pending' CHECK (disposition IN ('pending', 'applied', 'noop', 'deferred', 'invalid', 'invalidated')),
		reason_code TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, candidate_id),
		FOREIGN KEY (owner_id, batch_id) REFERENCES memory_candidate_batches (owner_id, batch_id) ON DELETE CASCADE
	)`,
	`CREATE INDEX memory_candidates_owner_batch ON memory_candidates (owner_id, batch_id)`,
	`CREATE TABLE memory_conflicts (
		owner_id TEXT NOT NULL,
		conflict_id TEXT NOT NULL,
		candidate_id TEXT NOT NULL,
		target_item_id TEXT NOT NULL DEFAULT '',
		expected_revision INTEGER,
		source_refs_json BLOB NOT NULL DEFAULT '[]',
		reason_code TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved', 'dismissed')),
		decision TEXT NOT NULL DEFAULT '' CHECK (decision IN ('', 'apply', 'dismiss', 'defer')),
		created_at INTEGER NOT NULL DEFAULT 0,
		updated_at INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (owner_id, conflict_id),
		FOREIGN KEY (owner_id, candidate_id) REFERENCES memory_candidates (owner_id, candidate_id) ON DELETE CASCADE
	)`,
	`CREATE INDEX memory_conflicts_owner_candidate ON memory_conflicts (owner_id, candidate_id)`,
	`CREATE TABLE memory_forget_fences (
		owner_id TEXT NOT NULL,
		identity_key TEXT NOT NULL,
		scope_kind TEXT NOT NULL,
		scope_id TEXT NOT NULL,
		category TEXT NOT NULL,
		generation INTEGER NOT NULL CHECK (generation >= 0),
		created_at INTEGER NOT NULL,
		PRIMARY KEY (owner_id, identity_key, scope_kind, scope_id, category)
	)`,
	`CREATE TABLE memory_revoked_evidence (
		owner_id TEXT NOT NULL,
		session_id TEXT NOT NULL,
		incarnation TEXT NOT NULL,
		message_id TEXT NOT NULL,
		head_offset INTEGER NOT NULL,
		generation INTEGER NOT NULL CHECK (generation >= 0),
		PRIMARY KEY (owner_id, session_id, incarnation, message_id, head_offset)
	)`,
	`CREATE TABLE memory_audit (
		owner_id TEXT NOT NULL,
		audit_id TEXT NOT NULL,
		operation TEXT NOT NULL,
		source_type TEXT NOT NULL,
		item_id TEXT NOT NULL DEFAULT '',
		prior_revision INTEGER,
		new_revision INTEGER,
		reason_code TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL,
		PRIMARY KEY (owner_id, audit_id)
	)`,
	`CREATE TABLE memory_import_state (
		owner_id TEXT PRIMARY KEY,
		source_hash TEXT NOT NULL,
		fact_count INTEGER NOT NULL CHECK (fact_count >= 0),
		task_count INTEGER NOT NULL CHECK (task_count >= 0),
		imported_at INTEGER NOT NULL
	)`,
	`CREATE TABLE memory_imported_items (
		owner_id TEXT NOT NULL,
		source_kind TEXT NOT NULL CHECK (source_kind IN ('fact', 'task')),
		legacy_id TEXT NOT NULL,
		item_id TEXT NOT NULL,
		PRIMARY KEY (owner_id, source_kind, legacy_id),
		UNIQUE (owner_id, item_id),
		FOREIGN KEY (owner_id, item_id) REFERENCES memory_items (owner_id, item_id) ON DELETE CASCADE
	)`,
}

var schemaV2MigrationStatements = []string{
	`ALTER TABLE memory_items ADD COLUMN legacy_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE memory_items ADD COLUMN source_type TEXT NOT NULL DEFAULT 'manual'`,
	`CREATE TABLE memory_import_state (
		owner_id TEXT PRIMARY KEY,
		source_hash TEXT NOT NULL,
		fact_count INTEGER NOT NULL CHECK (fact_count >= 0),
		task_count INTEGER NOT NULL CHECK (task_count >= 0),
		imported_at INTEGER NOT NULL
	)`,
	`CREATE TABLE memory_imported_items (
		owner_id TEXT NOT NULL,
		source_kind TEXT NOT NULL CHECK (source_kind IN ('fact', 'task')),
		legacy_id TEXT NOT NULL,
		item_id TEXT NOT NULL,
		PRIMARY KEY (owner_id, source_kind, legacy_id),
		UNIQUE (owner_id, item_id),
		FOREIGN KEY (owner_id, item_id) REFERENCES memory_items (owner_id, item_id) ON DELETE CASCADE
	)`,
}

var schemaV3MigrationStatements = []string{
	`CREATE INDEX memory_candidates_owner_batch ON memory_candidates (owner_id, batch_id)`,
	`CREATE INDEX memory_conflicts_owner_candidate ON memory_conflicts (owner_id, candidate_id)`,
}

var schemaV4MigrationStatements = []string{
	`CREATE TABLE memory_job_attempts (
		owner_id TEXT NOT NULL,
		job_id TEXT NOT NULL,
		attempt_no INTEGER NOT NULL CHECK (attempt_no > 0),
		budget_day INTEGER NOT NULL,
		reserved_tokens INTEGER NOT NULL CHECK (reserved_tokens > 0),
		status TEXT NOT NULL CHECK (status IN ('reserved', 'charged')),
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL,
		PRIMARY KEY (owner_id, job_id, attempt_no),
		FOREIGN KEY (owner_id, job_id) REFERENCES memory_jobs (owner_id, job_id) ON DELETE CASCADE
	)`,
	`CREATE INDEX memory_job_attempts_owner_day ON memory_job_attempts (owner_id, budget_day)`,
}

var schemaV5MigrationStatements = []string{
	`CREATE TABLE IF NOT EXISTS memory_consolidation_receipts (
		owner_id TEXT NOT NULL,
		job_id TEXT NOT NULL,
		attempt_no INTEGER NOT NULL CHECK (attempt_no > 0),
		request_hash TEXT NOT NULL,
		result_json BLOB NOT NULL,
		created_at INTEGER NOT NULL,
		PRIMARY KEY (owner_id, job_id, attempt_no),
		FOREIGN KEY (owner_id, job_id) REFERENCES memory_jobs (owner_id, job_id) ON DELETE CASCADE
	)`,
}

func migrateSchemaV6(tx *sql.Tx) error {
	for _, column := range []struct {
		table     string
		name      string
		statement string
	}{
		{"memory_forget_fences", "reauthorized", `ALTER TABLE memory_forget_fences ADD COLUMN reauthorized INTEGER NOT NULL DEFAULT 0 CHECK (reauthorized IN (0, 1))`},
		{"memory_conflicts", "revision", `ALTER TABLE memory_conflicts ADD COLUMN revision INTEGER NOT NULL DEFAULT 1 CHECK (revision > 0)`},
		{"memory_conflicts", "resolution", `ALTER TABLE memory_conflicts ADD COLUMN resolution TEXT NOT NULL DEFAULT '' CHECK (resolution IN ('', 'KEEP_EXISTING', 'ACCEPT_CANDIDATE', 'MERGE', 'DISMISS'))`},
	} {
		if err := ensureSchemaColumn(tx, column.table, column.name, column.statement); err != nil {
			return err
		}
	}
	return nil
}

func ensureSchemaColumn(tx *sql.Tx, table, column, alter string) error {
	rows, err := tx.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return err
	}
	found := false
	for rows.Next() {
		var cid, notNull, primaryKey int
		var name, columnType string
		var defaultValue any
		if err := rows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			_ = rows.Close()
			return err
		}
		found = found || name == column
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if found {
		return nil
	}
	var tableExists int
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)`, table).Scan(&tableExists); err != nil {
		return err
	}
	if tableExists == 0 {
		return nil
	}
	_, err = tx.Exec(alter)
	return err
}

func initializeSchema(db *sql.DB) error {
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin schema transaction: %w", err)
	}
	defer tx.Rollback()

	var currentVersion int
	if err := tx.QueryRow(`PRAGMA user_version`).Scan(&currentVersion); err != nil {
		return fmt.Errorf("sqlite: read schema version: %w", err)
	}
	switch currentVersion {
	case schemaVersion:
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("sqlite: finish schema verification: %w", err)
		}
		return nil
	case 1, 2, 3, 4, 5:
		if currentVersion == 1 {
			for i, statement := range schemaV2MigrationStatements {
				if _, err := tx.Exec(statement); err != nil {
					return fmt.Errorf("sqlite: migrate schema object %d: %w", i+1, err)
				}
			}
			if _, err := tx.Exec(`PRAGMA user_version = 2`); err != nil {
				return fmt.Errorf("sqlite: set schema version: %w", err)
			}
		}
		if currentVersion <= 2 {
			for i, statement := range schemaV3MigrationStatements {
				if _, err := tx.Exec(statement); err != nil {
					return fmt.Errorf("sqlite: migrate schema object %d: %w", i+1, err)
				}
			}
			if _, err := tx.Exec(`PRAGMA user_version = 3`); err != nil {
				return fmt.Errorf("sqlite: set schema version: %w", err)
			}
		}
		if currentVersion <= 3 {
			for i, statement := range schemaV4MigrationStatements {
				if _, err := tx.Exec(statement); err != nil {
					return fmt.Errorf("sqlite: migrate schema object %d: %w", i+1, err)
				}
			}
		}
		if currentVersion <= 4 {
			for i, statement := range schemaV5MigrationStatements {
				if _, err := tx.Exec(statement); err != nil {
					return fmt.Errorf("sqlite: migrate schema object %d: %w", i+1, err)
				}
			}
		}
		if currentVersion <= 5 {
			if err := migrateSchemaV6(tx); err != nil {
				return fmt.Errorf("sqlite: migrate schema version 6: %w", err)
			}
		}
		if _, err := tx.Exec(`PRAGMA user_version = 6`); err != nil {
			return fmt.Errorf("sqlite: set schema version: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("sqlite: commit schema migration: %w", err)
		}
		return nil
	case 0:
	default:
		return fmt.Errorf("sqlite: unsupported schema version %d", currentVersion)
	}

	var unexpectedTables int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name <> 'memory_metadata'`).Scan(&unexpectedTables); err != nil {
		return fmt.Errorf("sqlite: inspect unversioned schema: %w", err)
	}
	if unexpectedTables != 0 {
		return fmt.Errorf("sqlite: unversioned database contains application tables")
	}
	for i, statement := range schemaStatements {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("sqlite: create schema object %d: %w", i+1, err)
		}
	}
	for i, statement := range schemaV4MigrationStatements {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("sqlite: create schema object %d: %w", len(schemaStatements)+i+1, err)
		}
	}
	for i, statement := range schemaV5MigrationStatements {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("sqlite: create schema object %d: %w", len(schemaStatements)+len(schemaV4MigrationStatements)+i+1, err)
		}
	}
	if err := migrateSchemaV6(tx); err != nil {
		return fmt.Errorf("sqlite: create schema version 6: %w", err)
	}
	if _, err := tx.Exec(`PRAGMA user_version = 6`); err != nil {
		return fmt.Errorf("sqlite: set schema version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit schema: %w", err)
	}
	return nil
}
