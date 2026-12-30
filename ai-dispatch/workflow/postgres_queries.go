package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

func (u *PostgresUnitOfWork) PlanRevision(ctx context.Context, workflowID string, revision int64) (PlanRevision, error) {
	var planJSON, changeJSON []byte
	var result PlanRevision
	var createdBy sql.NullString
	err := u.db.QueryRowContext(ctx, `SELECT revision, parent_revision, plan_json, change_set_json, created_by_turn_id, created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision=$2`, workflowID, revision).Scan(&result.Revision, &result.ParentRevision, &planJSON, &changeJSON, &createdBy, &result.CreatedAt)
	result.CreatedByTurnID = createdBy.String
	if errors.Is(err, sql.ErrNoRows) {
		return PlanRevision{}, ErrPlanNotFound
	}
	if err != nil {
		return PlanRevision{}, fmt.Errorf("workflow: load plan revision: %w", err)
	}
	result.WorkflowID = workflowID
	if err := json.Unmarshal(planJSON, &result.Plan); err != nil {
		return PlanRevision{}, err
	}
	if len(changeJSON) > 0 {
		if err := json.Unmarshal(changeJSON, &result.ChangeSet); err != nil {
			return PlanRevision{}, err
		}
	}
	return result, nil
}

// PlanRevisionHistory returns immutable revisions in ascending order.
func (u *PostgresUnitOfWork) PlanRevisionHistory(ctx context.Context, workflowID string, afterRevision int64, limit int) ([]PlanRevision, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := u.db.QueryContext(ctx, `SELECT revision, parent_revision, plan_json, change_set_json, created_by_turn_id, created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision>$2 ORDER BY revision ASC LIMIT $3`, workflowID, afterRevision, limit)
	if err != nil {
		return nil, fmt.Errorf("workflow: query plan history: %w", err)
	}
	defer rows.Close()
	var revisions []PlanRevision
	for rows.Next() {
		var revision PlanRevision
		var planJSON, changeJSON []byte
		var createdBy sql.NullString
		if err := rows.Scan(&revision.Revision, &revision.ParentRevision, &planJSON, &changeJSON, &createdBy, &revision.CreatedAt); err != nil {
			return nil, err
		}
		revision.WorkflowID = workflowID
		revision.CreatedByTurnID = createdBy.String
		if err := json.Unmarshal(planJSON, &revision.Plan); err != nil {
			return nil, err
		}
		if len(changeJSON) > 0 {
			if err := json.Unmarshal(changeJSON, &revision.ChangeSet); err != nil {
				return nil, err
			}
		}
		revisions = append(revisions, revision)
	}
	return revisions, rows.Err()
}

func (u *PostgresUnitOfWork) LoadOrchestrationInput(ctx context.Context, workflowID, triggerEventID string) (OrchestrationInput, error) {
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return OrchestrationInput{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var input OrchestrationInput
	var featureJSON, workflowJSON []byte
	err = tx.QueryRowContext(ctx, `SELECT f.payload_json, w.payload_json FROM workflows w JOIN workflow_features f ON f.id=w.feature_id WHERE w.id=$1`, workflowID).Scan(&featureJSON, &workflowJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return OrchestrationInput{}, ErrWorkflowNotFound
	}
	if err != nil {
		return OrchestrationInput{}, err
	}
	if err := json.Unmarshal(featureJSON, &input.Feature); err != nil {
		return OrchestrationInput{}, err
	}
	if err := json.Unmarshal(workflowJSON, &input.Workflow); err != nil {
		return OrchestrationInput{}, err
	}
	input.Plan, err = u.planRevisionInTx(ctx, tx, workflowID, input.Workflow.CurrentPlanRevision)
	if err != nil {
		return OrchestrationInput{}, err
	}
	input.Tasks, err = loadPayloadRows[Task](ctx, tx, `SELECT payload_json FROM workflow_tasks WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
	if err != nil {
		return OrchestrationInput{}, err
	}
	plannedTaskIDs := make(map[string]struct{}, len(input.Plan.Plan.Tasks))
	for _, spec := range input.Plan.Plan.Tasks {
		plannedTaskIDs[spec.ID] = struct{}{}
	}
	currentTasks := input.Tasks[:0]
	for _, task := range input.Tasks {
		if _, exists := plannedTaskIDs[task.ID]; exists {
			currentTasks = append(currentTasks, task)
		}
	}
	input.Tasks = currentTasks
	input.Executions, err = loadPayloadRows[Execution](ctx, tx, `SELECT payload_json FROM workflow_executions WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
	if err != nil {
		return OrchestrationInput{}, err
	}
	input.Interactions, err = loadPayloadRows[Interaction](ctx, tx, `SELECT payload_json FROM workflow_interactions WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
	if err != nil {
		return OrchestrationInput{}, err
	}
	if triggerEventID != "" {
		var payload []byte
		err := tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_events WHERE id=$1 AND workflow_id=$2`, triggerEventID, workflowID).Scan(&payload)
		if err != nil {
			return OrchestrationInput{}, fmt.Errorf("workflow: load trigger event: %w", err)
		}
		if err := json.Unmarshal(payload, &input.Trigger); err != nil {
			return OrchestrationInput{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return OrchestrationInput{}, err
	}
	return input, nil
}

func (u *PostgresUnitOfWork) planRevisionInTx(ctx context.Context, tx *sql.Tx, workflowID string, revision int64) (PlanRevision, error) {
	var result PlanRevision
	var planJSON, changeJSON []byte
	var createdBy sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT revision,parent_revision,plan_json,change_set_json,created_by_turn_id,created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision=$2`, workflowID, revision).Scan(&result.Revision, &result.ParentRevision, &planJSON, &changeJSON, &createdBy, &result.CreatedAt)
	result.CreatedByTurnID = createdBy.String
	if errors.Is(err, sql.ErrNoRows) {
		return PlanRevision{}, ErrPlanNotFound
	}
	if err != nil {
		return PlanRevision{}, err
	}
	result.WorkflowID = workflowID
	if err := json.Unmarshal(planJSON, &result.Plan); err != nil {
		return PlanRevision{}, err
	}
	if len(changeJSON) > 0 {
		if err := json.Unmarshal(changeJSON, &result.ChangeSet); err != nil {
			return PlanRevision{}, err
		}
	}
	return result, nil
}

type queryContexter interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func loadPayloadRows[T any](ctx context.Context, queryer queryContexter, query string, args ...any) ([]T, error) {
	rows, err := queryer.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values []T
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var value T
		if err := json.Unmarshal(payload, &value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

// RecoverableExecutions lists non-terminal executions after daemon restart.
// The caller reconciles each RuntimeHandle with its adapter before deciding
// whether to resume, wait, cancel, or create a replacement execution.
func (u *PostgresUnitOfWork) RecoverableExecutions(ctx context.Context, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	return loadPayloadRows[Execution](ctx, u.db, `SELECT payload_json FROM workflow_executions WHERE status IN ('created','starting','start_unknown','running','suspended') ORDER BY created_at ASC LIMIT $1`, limit)
}
