package workflow

import (
	"context"
	"fmt"
	"strings"
)

// Migrate installs the Workflow schema. A PostgreSQL advisory transaction lock
// makes concurrent daemon startup safe: only one process applies a migration.
func (u *PostgresUnitOfWork) Migrate(ctx context.Context) error {
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("workflow: begin schema migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var lockResult any
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(719204817331)`).Scan(&lockResult); err != nil {
		return fmt.Errorf("workflow: acquire migration lock: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS workflow_schema_migrations (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return fmt.Errorf("workflow: create migration table: %w", err)
	}
	migrations := []struct {
		version int
		schema  string
	}{{1, workflowSchemaV1}, {2, workflowSchemaV2}, {3, workflowSchemaV3}, {4, workflowSchemaV4}, {5, workflowSchemaV5}, {6, workflowSchemaV6}, {7, workflowSchemaV7}, {8, workflowSchemaV8}, {9, workflowSchemaV9}}
	for _, migration := range migrations {
		version, schema := migration.version, migration.schema
		var applied bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_schema_migrations WHERE version = $1)`, version).Scan(&applied); err != nil {
			return fmt.Errorf("workflow: check schema version %d: %w", version, err)
		}
		if applied {
			continue
		}
		for _, statement := range strings.Split(schema, ";") {
			statement = stripSQLLineComments(statement)
			if statement == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("workflow: apply schema v%d: %w", version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_schema_migrations(version) VALUES ($1)`, version); err != nil {
			return fmt.Errorf("workflow: record schema v%d: %w", version, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("workflow: commit schema migration: %w", err)
	}
	return nil
}

func stripSQLLineComments(statement string) string {
	lines := strings.Split(statement, "\n")
	kept := lines[:0]
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimSpace(strings.Join(kept, "\n"))
}
