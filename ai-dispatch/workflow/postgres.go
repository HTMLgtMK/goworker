package workflow

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// PostgresUnitOfWork implements the Workflow transaction boundary using
// PostgreSQL row locks and serializable transactions. The caller owns the
// database/sql driver registration and connection pool.
//
// A single transaction locks the workflow row, which serializes commands for
// one workflow across daemon processes while allowing different workflows to
// progress concurrently.
//
//go:embed migrations/001_workflow.sql
var workflowSchemaV1 string

//go:embed migrations/002_action_queue.sql
var workflowSchemaV2 string

//go:embed migrations/003_runtime_event_receipts.sql
var workflowSchemaV3 string

//go:embed migrations/004_interaction_idempotency.sql
var workflowSchemaV4 string

//go:embed migrations/005_turn_trigger_idempotency.sql
var workflowSchemaV5 string

//go:embed migrations/006_feature_idempotency.sql
var workflowSchemaV6 string

//go:embed migrations/007_feature_idempotency_hash.sql
var workflowSchemaV7 string

//go:embed migrations/008_execution_recovery_leases.sql
var workflowSchemaV8 string

//go:embed migrations/009_execution_recovery_fairness.sql
var workflowSchemaV9 string

type PostgresUnitOfWork struct {
	db *sql.DB
}

func NewPostgresUnitOfWork(db *sql.DB) (*PostgresUnitOfWork, error) {
	if db == nil {
		return nil, errors.New("workflow: postgres database is required")
	}
	return &PostgresUnitOfWork{db: db}, nil
}

func (u *PostgresUnitOfWork) WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error {
	if workflowID == "" {
		return errors.New("workflow: workflow id is required")
	}
	if fn == nil {
		return errors.New("workflow: transaction callback is required")
	}
	const maxAttempts = 4
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := u.runWorkflowTransaction(ctx, workflowID, fn)
		if err == nil || !isRetryableTransactionError(err) || attempt == maxAttempts {
			return err
		}
		delay := time.Duration(attempt*attempt) * 10 * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return errors.New("workflow: transaction retry exhausted")
}

func (u *PostgresUnitOfWork) runWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) (err error) {
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("workflow: begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var currentRevision int64
	var workflowStatus string
	if err = tx.QueryRowContext(ctx,
		`SELECT current_plan_revision,status FROM workflows WHERE id = $1 FOR UPDATE`, workflowID,
	).Scan(&currentRevision, &workflowStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrWorkflowNotFound
		}
		return fmt.Errorf("workflow: lock workflow: %w", err)
	}

	workflowTx := &postgresWorkflowTx{tx: tx, workflowID: workflowID, currentRevision: currentRevision, workflowStatus: WorkflowStatus(workflowStatus)}
	if err = fn(workflowTx); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("workflow: commit transaction: %w", err)
	}
	return nil
}

type sqlStateError interface{ SQLState() string }

func isRetryableTransactionError(err error) bool {
	var stateErr sqlStateError
	if !errors.As(err, &stateErr) {
		return false
	}
	switch stateErr.SQLState() {
	case "40001", "40P01": // serialization_failure, deadlock_detected
		return true
	default:
		return false
	}
}

type postgresWorkflowTx struct {
	tx               *sql.Tx
	workflowID       string
	currentRevision  int64
	workflowStatus   WorkflowStatus
	currentPlan      WorkflowPlan
	planLoaded       bool
	planRevisionDone bool
}

func (t *postgresWorkflowTx) LoadPlanState(ctx context.Context) (PlanState, error) {
	var planJSON []byte
	var changeJSON []byte
	var parentRevision int64
	var createdBy sql.NullString
	var createdAt time.Time
	err := t.tx.QueryRowContext(ctx, `
		SELECT parent_revision, plan_json, change_set_json, created_by_turn_id, created_at
		FROM workflow_plan_revisions
		WHERE workflow_id = $1 AND revision = $2`, t.workflowID, t.currentRevision,
	).Scan(&parentRevision, &planJSON, &changeJSON, &createdBy, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return PlanState{}, ErrPlanNotFound
		}
		return PlanState{}, fmt.Errorf("workflow: load current plan: %w", err)
	}
	var plan WorkflowPlan
	if err := json.Unmarshal(planJSON, &plan); err != nil {
		return PlanState{}, fmt.Errorf("workflow: decode plan revision: %w", err)
	}
	var change PlanChangeSet
	if len(changeJSON) != 0 {
		if err := json.Unmarshal(changeJSON, &change); err != nil {
			return PlanState{}, fmt.Errorf("workflow: decode plan change set: %w", err)
		}
	}
	t.currentPlan = clonePlan(plan)
	t.planLoaded = true
	state := PlanState{
		Current: PlanRevision{
			WorkflowID: t.workflowID, Revision: t.currentRevision,
			ParentRevision: parentRevision, Plan: plan,
			ChangeSet: change, CreatedByTurnID: createdBy.String, CreatedAt: createdAt,
		},
		TaskStates: make(map[string]TaskStateSnapshot),
	}
	rows, err := t.tx.QueryContext(ctx, `SELECT id, status, version FROM workflow_tasks WHERE workflow_id = $1`, t.workflowID)
	if err != nil {
		return PlanState{}, fmt.Errorf("workflow: load task state snapshots: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, status string
		var version int64
		if err := rows.Scan(&id, &status, &version); err != nil {
			return PlanState{}, fmt.Errorf("workflow: scan task state: %w", err)
		}
		state.TaskStates[id] = TaskStateSnapshot{Status: TaskStatus(status), Version: version}
	}
	if err := rows.Err(); err != nil {
		return PlanState{}, fmt.Errorf("workflow: iterate task states: %w", err)
	}
	return state, nil
}

func (t *postgresWorkflowTx) FindPlanRevisionByCreator(ctx context.Context, creatorKey string) (PlanRevision, bool, error) {
	var payload []byte
	err := t.tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_plan_revisions WHERE workflow_id=$1 AND created_by_turn_id=$2`, t.workflowID, creatorKey).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return PlanRevision{}, false, nil
	}
	if err != nil {
		return PlanRevision{}, false, err
	}
	var revision PlanRevision
	if err := json.Unmarshal(payload, &revision); err != nil {
		return PlanRevision{}, false, err
	}
	return revision, true, nil
}

func (t *postgresWorkflowTx) CommitPlanRevision(ctx context.Context, expectedRevision int64, expectedTaskVersions map[string]int64, revision PlanRevision) error {
	if t.planRevisionDone {
		return errors.New("workflow: plan revision already committed in transaction")
	}
	if expectedRevision != t.currentRevision || revision.WorkflowID != t.workflowID || revision.Revision != expectedRevision+1 {
		return ErrPlanRevisionConflict
	}
	if t.workflowStatus != WorkflowCreated && t.workflowStatus != WorkflowActive && t.workflowStatus != WorkflowWaiting {
		return fmt.Errorf("%w: cannot change plan while workflow is %s", ErrInvalidStateTransition, t.workflowStatus)
	}
	for taskID, expectedVersion := range expectedTaskVersions {
		var actualVersion int64
		err := t.tx.QueryRowContext(ctx, `
			SELECT version FROM workflow_tasks
			WHERE workflow_id = $1 AND id = $2 FOR UPDATE`, t.workflowID, taskID,
		).Scan(&actualVersion)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && actualVersion != expectedVersion) {
			return ErrTaskStateConflict
		}
		if err != nil {
			return fmt.Errorf("workflow: lock task %q: %w", taskID, err)
		}
	}
	planJSON, err := json.Marshal(revision.Plan)
	if err != nil {
		return fmt.Errorf("workflow: encode plan revision: %w", err)
	}
	changeJSON, err := json.Marshal(revision.ChangeSet)
	if err != nil {
		return fmt.Errorf("workflow: encode plan change set: %w", err)
	}
	_, err = t.tx.ExecContext(ctx, `
		INSERT INTO workflow_plan_revisions
		(workflow_id, revision, parent_revision, plan_json, change_set_json, created_by_turn_id, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, $7)`,
		t.workflowID, revision.Revision, expectedRevision, string(planJSON), string(changeJSON), revision.CreatedByTurnID, revision.CreatedAt)
	if err != nil {
		return fmt.Errorf("workflow: insert plan revision: %w", err)
	}
	updatedAt := time.Now().UTC()
	result, err := t.tx.ExecContext(ctx, `
		UPDATE workflows SET current_plan_revision = $1, version = version + 1, updated_at = $2,
			payload_json = jsonb_set(
				jsonb_set(
					jsonb_set(payload_json, '{current_plan_revision}', to_jsonb($1::bigint), true),
					'{version}', to_jsonb(version + 1), true
				),
				'{updated_at}', to_jsonb($2::timestamptz), true
			)
		WHERE id = $3 AND current_plan_revision = $4`, revision.Revision, updatedAt, t.workflowID, expectedRevision)
	if err != nil {
		return fmt.Errorf("workflow: advance current plan revision: %w", err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		if err != nil {
			return fmt.Errorf("workflow: inspect plan revision update: %w", err)
		}
		return ErrPlanRevisionConflict
	}
	if !t.planLoaded {
		return errors.New("workflow: LoadPlanState must be called before CommitPlanRevision")
	}
	currentIDs := make(map[string]struct{}, len(t.currentPlan.Tasks))
	for _, spec := range t.currentPlan.Tasks {
		currentIDs[spec.ID] = struct{}{}
	}
	for _, spec := range revision.ChangeSet.UpdateTasks {
		var taskJSON []byte
		var taskStatus string
		var taskVersion int64
		if err := t.tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, t.workflowID, spec.ID).Scan(&taskStatus, &taskVersion, &taskJSON); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrTaskStateConflict
			}
			return fmt.Errorf("workflow: load task %q for plan update: %w", spec.ID, err)
		}
		var task Task
		if err := json.Unmarshal(taskJSON, &task); err != nil {
			return err
		}
		task.Status = TaskStatus(taskStatus)
		task.Version = taskVersion
		task.Title = spec.Title
		task.Description = spec.Description
		task.Version++
		task.UpdatedAt = time.Now().UTC()
		updatedJSON, err := json.Marshal(task)
		if err != nil {
			return err
		}
		if _, err := t.tx.ExecContext(ctx, `UPDATE workflow_tasks SET version=$1,updated_at=$2,payload_json=$3::jsonb WHERE workflow_id=$4 AND id=$5`, task.Version, task.UpdatedAt, string(updatedJSON), t.workflowID, spec.ID); err != nil {
			return fmt.Errorf("workflow: update task metadata %q: %w", spec.ID, err)
		}
	}
	for _, spec := range revision.Plan.Tasks {
		if _, existed := currentIDs[spec.ID]; existed {
			continue
		}
		var alreadyUsed bool
		if err := t.tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_tasks WHERE workflow_id=$1 AND id=$2)`, t.workflowID, spec.ID).Scan(&alreadyUsed); err != nil {
			return err
		}
		if alreadyUsed {
			return fmt.Errorf("%w: %s", ErrTaskIDAlreadyUsed, spec.ID)
		}
		task := Task{ID: spec.ID, WorkflowID: t.workflowID, Title: spec.Title, Description: spec.Description, Status: TaskPending, Version: 1, CreatedAt: revision.CreatedAt, UpdatedAt: revision.CreatedAt}
		taskJSON, err := json.Marshal(task)
		if err != nil {
			return err
		}
		if _, err := t.tx.ExecContext(ctx, `INSERT INTO workflow_tasks (id,workflow_id,status,version,payload_json,created_at,updated_at) VALUES ($1,$2,$3,1,$4::jsonb,$5,$5)`, task.ID, t.workflowID, string(TaskPending), string(taskJSON), task.CreatedAt); err != nil {
			return fmt.Errorf("workflow: create task from plan %q: %w", spec.ID, err)
		}
	}
	t.currentRevision = revision.Revision
	t.planRevisionDone = true
	return nil
}

func (t *postgresWorkflowTx) AppendWorkflowEvents(ctx context.Context, events ...WorkflowEvent) error {
	for _, event := range events {
		if err := appendWorkflowEventTx(ctx, t.tx, t.workflowID, event); err != nil {
			return err
		}
	}
	return nil
}

var _ WorkflowUnitOfWork = (*PostgresUnitOfWork)(nil)
var _ WorkflowRepository = (*PostgresUnitOfWork)(nil)
var _ WorkflowCommandRepository = (*PostgresUnitOfWork)(nil)
var _ WorkflowOutboxRepository = (*PostgresUnitOfWork)(nil)

var _ WorkflowOrchestrationRepository = (*PostgresUnitOfWork)(nil)

var _ WorkflowActionIdempotencyRepository = (*PostgresUnitOfWork)(nil)
