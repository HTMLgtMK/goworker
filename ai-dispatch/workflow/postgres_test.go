package workflow

import (
	"errors"
	"strings"
	"testing"
)

type postgresStateError string

func (e postgresStateError) Error() string    { return string(e) }
func (e postgresStateError) SQLState() string { return string(e) }

func TestPostgresTransactionRetryClassification(t *testing.T) {
	for _, code := range []string{"40001", "40P01"} {
		if !isRetryableTransactionError(postgresStateError(code)) {
			t.Fatalf("SQLSTATE %s should be retried", code)
		}
	}
	for _, code := range []string{"23505", "55P03", "08006"} {
		if isRetryableTransactionError(postgresStateError(code)) {
			t.Fatalf("SQLSTATE %s must not be retried", code)
		}
	}
	if isRetryableTransactionError(errors.New("connection reset")) {
		t.Fatal("unclassified error must not be retried")
	}
}

func TestWorkflowSchemaContainsCrossProcessSafetyConstraints(t *testing.T) {
	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS workflow_plan_revisions",
		"UNIQUE(workflow_id, sequence)",
		"idx_execution_one_active_per_task",
		"available_at TIMESTAMPTZ",
		"workflow_outbox",
	} {
		if !strings.Contains(workflowSchemaV1, fragment) {
			t.Fatalf("workflow schema is missing %q", fragment)
		}
	}
	if !strings.Contains(workflowSchemaV8, "recovery_lease_owner") || !strings.Contains(workflowSchemaV8, "recovery_lease_until") || !strings.Contains(workflowSchemaV8, "idx_execution_recovery_lease") {
		t.Fatal("recovery lease migration is incomplete")
	}
	if !strings.Contains(workflowSchemaV9, "recovery_next_at") || !strings.Contains(workflowSchemaV9, "idx_execution_recovery_due") {
		t.Fatal("recovery fairness migration is incomplete")
	}
	statements := strings.Split(workflowSchemaV1, ";")
	for _, statement := range statements {
		cleaned := stripSQLLineComments(statement)
		if cleaned == "" {
			continue
		}
		if strings.HasPrefix(cleaned, "--") {
			t.Fatalf("migration contains a comment-only statement: %q", cleaned)
		}
	}
}
