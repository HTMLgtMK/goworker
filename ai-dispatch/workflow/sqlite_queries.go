package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func (u *SQLiteUnitOfWork) PlanRevision(ctx context.Context, workflowID string, revision int64) (PlanRevision, error) {
	var planJSON, changeJSON []byte
	var result PlanRevision
	var createdBy sql.NullString
	var createdAt int64
	err := u.db.QueryRowContext(ctx, `SELECT revision, parent_revision, plan_json, change_set_json, created_by_turn_id, created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision=$2`, workflowID, revision).Scan(&result.Revision, &result.ParentRevision, &planJSON, &changeJSON, &createdBy, &createdAt)
	result.CreatedByTurnID = createdBy.String
	result.CreatedAt = sqliteTime(createdAt)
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
func (u *SQLiteUnitOfWork) PlanRevisionHistory(ctx context.Context, workflowID string, afterRevision int64, limit int) ([]PlanRevision, error) {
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
		var createdAt int64
		if err := rows.Scan(&revision.Revision, &revision.ParentRevision, &planJSON, &changeJSON, &createdBy, &createdAt); err != nil {
			return nil, err
		}
		revision.WorkflowID = workflowID
		revision.CreatedByTurnID = createdBy.String
		revision.CreatedAt = sqliteTime(createdAt)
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

func (u *SQLiteUnitOfWork) LoadOrchestrationInput(ctx context.Context, workflowID, triggerEventID string) (OrchestrationInput, error) {
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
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
		if errors.Is(err, sql.ErrNoRows) {
			return OrchestrationInput{}, ErrWorkflowEventNotFound
		}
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

func (u *SQLiteUnitOfWork) planRevisionInTx(ctx context.Context, tx *sql.Tx, workflowID string, revision int64) (PlanRevision, error) {
	var result PlanRevision
	var planJSON, changeJSON []byte
	var createdBy sql.NullString
	var createdAt int64
	err := tx.QueryRowContext(ctx, `SELECT revision,parent_revision,plan_json,change_set_json,created_by_turn_id,created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision=$2`, workflowID, revision).Scan(&result.Revision, &result.ParentRevision, &planJSON, &changeJSON, &createdBy, &createdAt)
	result.CreatedByTurnID = createdBy.String
	result.CreatedAt = sqliteTime(createdAt)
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
func (u *SQLiteUnitOfWork) RecoverableExecutions(ctx context.Context, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	return loadPayloadRows[Execution](ctx, u.db, `SELECT payload_json FROM workflow_executions WHERE status IN ('created','starting','start_unknown','running','suspended') ORDER BY created_at ASC LIMIT $1`, limit)
}

func (u *SQLiteUnitOfWork) GetFeature(ctx context.Context, featureID string) (Feature, error) {
	var payload []byte
	if err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_features WHERE id=$1`, featureID).Scan(&payload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Feature{}, ErrFeatureNotFound
		}
		return Feature{}, err
	}
	var feature Feature
	if err := json.Unmarshal(payload, &feature); err != nil {
		return Feature{}, err
	}
	rows, err := u.db.QueryContext(ctx, `SELECT status FROM workflows WHERE feature_id=$1`, featureID)
	if err != nil {
		return Feature{}, err
	}
	var results []WorkflowResult
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			rows.Close()
			return Feature{}, err
		}
		results = append(results, WorkflowResult{Status: WorkflowStatus(status)})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Feature{}, err
	}
	rows.Close()
	if len(results) > 0 {
		feature.Status = BuildFeatureResult(feature, results).Status
	}
	return feature, nil
}

// ListFeatures returns stored Features ordered by creation time. The web
// Feature Console reads this list through GET /v1/features.
func (u *SQLiteUnitOfWork) ListFeatures(ctx context.Context, limit int) ([]Feature, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	return loadPayloadRows[Feature](ctx, u.db, `SELECT payload_json FROM workflow_features ORDER BY created_at ASC LIMIT $1`, limit)
}

func (u *SQLiteUnitOfWork) GetWorkflow(ctx context.Context, workflowID string) (Workflow, error) {
	var payload []byte
	if err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflows WHERE id=$1`, workflowID).Scan(&payload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Workflow{}, ErrWorkflowNotFound
		}
		return Workflow{}, err
	}
	var workflow Workflow
	if err := json.Unmarshal(payload, &workflow); err != nil {
		return Workflow{}, err
	}
	return workflow, nil
}

func (u *SQLiteUnitOfWork) ListWorkflows(ctx context.Context, limit int) ([]Workflow, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	return loadPayloadRows[Workflow](ctx, u.db, `SELECT payload_json FROM workflows ORDER BY created_at ASC LIMIT $1`, limit)
}

func (u *SQLiteUnitOfWork) Tasks(ctx context.Context, workflowID string) ([]Task, error) {
	return loadPayloadRows[Task](ctx, u.db, `SELECT payload_json FROM workflow_tasks WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
}

func (u *SQLiteUnitOfWork) Interactions(ctx context.Context, workflowID string) ([]Interaction, error) {
	return loadPayloadRows[Interaction](ctx, u.db, `SELECT payload_json FROM workflow_interactions WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
}

func (u *SQLiteUnitOfWork) GetTask(ctx context.Context, workflowID, taskID string) (Task, error) {
	var payload []byte
	err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2`, workflowID, taskID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, err
	}
	var v Task
	if err := json.Unmarshal(payload, &v); err != nil {
		return Task{}, err
	}
	return v, nil
}

func (u *SQLiteUnitOfWork) GetExecution(ctx context.Context, workflowID, taskID, executionID string) (Execution, error) {
	var payload []byte
	err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND id=$3`, workflowID, taskID, executionID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, ErrExecutionNotFound
	}
	if err != nil {
		return Execution{}, err
	}
	var v Execution
	if err := json.Unmarshal(payload, &v); err != nil {
		return Execution{}, err
	}
	return v, nil
}

var _ WorkflowEntityQueryRepository = (*SQLiteUnitOfWork)(nil)

func (u *SQLiteUnitOfWork) GetExecutionByID(ctx context.Context, workflowID, executionID string) (Execution, error) {
	var payload []byte
	err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_executions WHERE workflow_id=$1 AND id=$2`, workflowID, executionID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, ErrExecutionNotFound
	}
	if err != nil {
		return Execution{}, err
	}
	var v Execution
	if err := json.Unmarshal(payload, &v); err != nil {
		return Execution{}, err
	}
	return v, nil
}

var _ WorkflowExecutionLookup = (*SQLiteUnitOfWork)(nil)

func (u *SQLiteUnitOfWork) Executions(ctx context.Context, workflowID string) ([]Execution, error) {
	return loadPayloadRows[Execution](ctx, u.db, `SELECT payload_json FROM workflow_executions WHERE workflow_id=$1 ORDER BY created_at,id`, workflowID)
}

func (u *SQLiteUnitOfWork) GetInteraction(ctx context.Context, workflowID, interactionID string) (Interaction, error) {
	var payload []byte
	err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_interactions WHERE workflow_id=$1 AND id=$2`, workflowID, interactionID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Interaction{}, ErrInteractionNotFound
	}
	if err != nil {
		return Interaction{}, err
	}
	var v Interaction
	if err := json.Unmarshal(payload, &v); err != nil {
		return Interaction{}, err
	}
	return v, nil
}

func (u *SQLiteUnitOfWork) FindPlanRevisionByCreator(ctx context.Context, workflowID, creatorKey string) (PlanRevision, bool, error) {
	var revision PlanRevision
	var planJSON, changeJSON []byte
	var createdBy sql.NullString
	var createdAt int64
	err := u.db.QueryRowContext(ctx, `SELECT revision,parent_revision,plan_json,change_set_json,created_by_turn_id,created_at FROM workflow_plan_revisions WHERE workflow_id=$1 AND created_by_turn_id=$2`, workflowID, creatorKey).Scan(&revision.Revision, &revision.ParentRevision, &planJSON, &changeJSON, &createdBy, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return PlanRevision{}, false, nil
	}
	if err != nil {
		return PlanRevision{}, false, err
	}
	revision.WorkflowID = workflowID
	revision.CreatedByTurnID = createdBy.String
	revision.CreatedAt = sqliteTime(createdAt)
	if err := json.Unmarshal(planJSON, &revision.Plan); err != nil {
		return PlanRevision{}, false, err
	}
	if len(changeJSON) > 0 {
		if err := json.Unmarshal(changeJSON, &revision.ChangeSet); err != nil {
			return PlanRevision{}, false, err
		}
	}
	return revision, true, nil
}

var _ PlanRevisionIdempotencyRepository = (*SQLiteUnitOfWork)(nil)

func (u *SQLiteUnitOfWork) GetFeatureByIdempotencyKey(ctx context.Context, key string) (Feature, error) {
	var payload []byte
	err := u.db.QueryRowContext(ctx, `SELECT payload_json FROM workflow_features WHERE idempotency_key=$1`, key).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Feature{}, ErrFeatureNotFound
	}
	if err != nil {
		return Feature{}, err
	}
	var feature Feature
	if err := json.Unmarshal(payload, &feature); err != nil {
		return Feature{}, err
	}
	return feature, nil
}

var _ FeatureIdempotencyRepository = (*SQLiteUnitOfWork)(nil)

// ClaimRecoverableExecutions atomically leases recovery candidates. The single
// connection plus BEGIN IMMEDIATE serializes claims across the daemon.
func (u *SQLiteUnitOfWork) ClaimRecoverableExecutions(ctx context.Context, workerID string, limit int, lease time.Duration) ([]Execution, error) {
	if workerID == "" {
		return nil, errors.New("workflow: recovery worker id is required")
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if lease <= 0 {
		lease = 5 * time.Minute
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("workflow: claim recoverable executions: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now()
	rows, err := tx.QueryContext(ctx, `
		SELECT id, payload_json FROM workflow_executions
		WHERE status IN ('created','starting','start_unknown','running','suspended')
		  AND (recovery_lease_until IS NULL OR recovery_lease_until <= $1)
		  AND (recovery_next_at IS NULL OR recovery_next_at <= $1)
		ORDER BY COALESCE(recovery_next_at, created_at) ASC, created_at ASC
		LIMIT $2`, sqliteMillis(now), limit)
	if err != nil {
		return nil, fmt.Errorf("workflow: claim recoverable executions: %w", err)
	}
	type item struct {
		id      string
		payload []byte
	}
	var items []item
	for rows.Next() {
		var v item
		if err := rows.Scan(&v.id, &v.payload); err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, v)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	leaseUntil := sqliteMillis(now.Add(lease))
	nextAt := sqliteMillis(now.Add(time.Minute))
	var executions []Execution
	for _, v := range items {
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET recovery_lease_owner=$1, recovery_lease_until=$2, recovery_next_at=$3 WHERE id=$4`, workerID, leaseUntil, nextAt, v.id); err != nil {
			return nil, err
		}
		var execution Execution
		if err := json.Unmarshal(v.payload, &execution); err != nil {
			return nil, err
		}
		executions = append(executions, execution)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return executions, nil
}

// RenewRecoveryClaim extends a recovery lease while a potentially slow Runtime
// inspection or resume is in progress. It never renews a lease owned by another worker.
func (u *SQLiteUnitOfWork) RenewRecoveryClaim(ctx context.Context, workerID, executionID string, lease time.Duration) error {
	if workerID == "" || executionID == "" {
		return errors.New("workflow: recovery worker and execution ids are required")
	}
	if lease <= 0 {
		lease = 5 * time.Minute
	}
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_executions SET recovery_lease_until=$1 WHERE id=$2 AND recovery_lease_owner=$3 AND recovery_lease_until>$4`, sqliteMillis(time.Now().Add(lease)), executionID, workerID, sqliteMillis(time.Now()))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("workflow: recovery lease lost")
	}
	return nil
}

// ReleaseRecoveryClaim releases only the lease owned by this daemon process.
func (u *SQLiteUnitOfWork) ReleaseRecoveryClaim(ctx context.Context, workerID, executionID string) error {
	if workerID == "" || executionID == "" {
		return errors.New("workflow: recovery worker and execution ids are required")
	}
	_, err := u.db.ExecContext(ctx, `UPDATE workflow_executions SET recovery_lease_owner=NULL,recovery_lease_until=NULL WHERE id=$1 AND recovery_lease_owner=$2 AND recovery_lease_until>$3`, executionID, workerID, sqliteMillis(time.Now()))
	return err
}

var _ WorkflowRecoveryRepository = (*SQLiteUnitOfWork)(nil)
