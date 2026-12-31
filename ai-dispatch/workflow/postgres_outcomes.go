package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func (u *PostgresUnitOfWork) FinishExecution(ctx context.Context, workflowID, taskID, executionID string, expectedVersion int64, status ExecutionStatus, resultValue *ExecutionResult, failure *Failure, eventID, causationID string) (Execution, error) {
	if eventID == "" {
		return Execution{}, errors.New("workflow: event id is required")
	}
	if status != ExecutionSucceeded && status != ExecutionFailed && status != ExecutionCancelled {
		return Execution{}, errors.New("workflow: execution outcome must be terminal")
	}
	if (status == ExecutionSucceeded && failure != nil) || (status == ExecutionFailed && failure == nil) {
		return Execution{}, errors.New("workflow: execution result/failure does not match terminal status")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Execution{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Execution{}, ErrWorkflowNotFound
		}
		return Execution{}, err
	}
	var current string
	var version int64
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND id=$3 FOR UPDATE`, workflowID, taskID, executionID).Scan(&current, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, ErrExecutionNotFound
	}
	if err != nil {
		return Execution{}, err
	}
	if version != expectedVersion {
		return Execution{}, ErrExecutionVersionConflict
	}
	if err := ValidateExecutionTransition(ExecutionStatus(current), status); err != nil {
		return Execution{}, err
	}
	var execution Execution
	if err := json.Unmarshal(payload, &execution); err != nil {
		return Execution{}, err
	}
	now := time.Now().UTC()
	execution.Status = status
	execution.Result = resultValue
	execution.Failure = failure
	execution.Version++
	execution.FinishedAt = &now
	if execution.Result != nil && execution.Result.FinishedAt == nil {
		execution.Result.FinishedAt = &now
	}
	updated, err := json.Marshal(execution)
	if err != nil {
		return Execution{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET status=$1,version=$2,finished_at=$3,payload_json=$4::jsonb WHERE workflow_id=$5 AND task_id=$6 AND id=$7 AND version=$8`, string(status), execution.Version, now, string(updated), workflowID, taskID, executionID, expectedVersion); err != nil {
		return Execution{}, err
	}
	eventType := EventExecutionStatusChanged
	if status == ExecutionSucceeded {
		eventType = EventExecutionCompleted
	} else if status == ExecutionFailed {
		eventType = EventExecutionFailed
	} else {
		eventType = EventExecutionCancelled
	}
	data, _ := json.Marshal(map[string]any{"status": status, "result": resultValue, "failure": failure, "version": execution.Version})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, CausationID: causationID, PlanRevision: revision, OccurredAt: now, Data: data}); err != nil {
		return Execution{}, err
	}
	if err := tx.Commit(); err != nil {
		return Execution{}, fmt.Errorf("workflow: commit execution outcome: %w", err)
	}
	return execution, nil
}

func (u *PostgresUnitOfWork) CompleteTask(ctx context.Context, workflowID, taskID string, expectedVersion int64, resultValue TaskResult, eventID, causationID string) (Task, error) {
	return u.finishTask(ctx, workflowID, taskID, expectedVersion, TaskCompleted, &resultValue, nil, eventID, causationID)
}
func (u *PostgresUnitOfWork) FailTask(ctx context.Context, workflowID, taskID string, expectedVersion int64, failure Failure, eventID, causationID string) (Task, error) {
	return u.finishTask(ctx, workflowID, taskID, expectedVersion, TaskFailed, nil, &failure, eventID, causationID)
}
func (u *PostgresUnitOfWork) finishTask(ctx context.Context, workflowID, taskID string, expectedVersion int64, status TaskStatus, resultValue *TaskResult, failure *Failure, eventID, causationID string) (Task, error) {
	if eventID == "" {
		return Task{}, errors.New("workflow: event id is required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Task{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Task{}, ErrWorkflowNotFound
		}
		return Task{}, err
	}
	var current string
	var version int64
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, workflowID, taskID).Scan(&current, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, err
	}
	if version != expectedVersion {
		return Task{}, ErrTaskVersionConflict
	}
	if err := ValidateTaskTransition(TaskStatus(current), status); err != nil {
		return Task{}, err
	}
	if status == TaskCompleted {
		var pendingInteraction bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_interactions WHERE workflow_id=$1 AND task_id=$2 AND status='pending')`, workflowID, taskID).Scan(&pendingInteraction); err != nil {
			return Task{}, err
		}
		if pendingInteraction {
			return Task{}, ErrTaskHasPendingInteraction
		}
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND status IN ('created','starting','start_unknown','running','suspended'))`, workflowID, taskID).Scan(&active); err != nil {
		return Task{}, err
	}
	if active {
		return Task{}, ErrTaskHasActiveExecution
	}
	var task Task
	if err := json.Unmarshal(payload, &task); err != nil {
		return Task{}, err
	}
	now := time.Now().UTC()
	task.Status = status
	task.Result = resultValue
	task.Failure = failure
	task.Version++
	task.UpdatedAt = now
	updated, err := json.Marshal(task)
	if err != nil {
		return Task{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_tasks SET status=$1,version=$2,updated_at=$3,payload_json=$4::jsonb WHERE workflow_id=$5 AND id=$6 AND version=$7`, string(status), task.Version, now, string(updated), workflowID, taskID, expectedVersion); err != nil {
		return Task{}, err
	}
	eventType := EventTaskCompleted
	if status == TaskFailed {
		eventType = EventTaskFailed
	}
	data, _ := json.Marshal(map[string]any{"status": status, "result": resultValue, "failure": failure, "version": task.Version})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, CausationID: causationID, PlanRevision: revision, OccurredAt: now, Data: data}); err != nil {
		return Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return Task{}, err
	}
	return task, nil
}

func (u *PostgresUnitOfWork) AppendTaskArtifact(ctx context.Context, workflowID, taskID string, expectedVersion int64, artifact Artifact, eventID, causationID string) (Task, error) {
	if artifact.URI == "" || eventID == "" {
		return Task{}, errors.New("workflow: artifact uri and event id are required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Task{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &revision); err != nil {
		return Task{}, err
	}
	var status string
	var version int64
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, workflowID, taskID).Scan(&status, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, err
	}
	if version != expectedVersion {
		return Task{}, ErrTaskVersionConflict
	}
	if TaskStatus(status) == TaskCancelled || TaskStatus(status) == TaskFailed {
		return Task{}, ErrInvalidStateTransition
	}
	var task Task
	if err := json.Unmarshal(payload, &task); err != nil {
		return Task{}, err
	}
	if task.Result == nil {
		task.Result = &TaskResult{}
	}
	for _, existing := range task.Result.Artifacts {
		if artifact.ID != "" && existing.ID == artifact.ID {
			return task, nil
		}
	}
	task.Result.Artifacts = append(task.Result.Artifacts, artifact)
	task.Version++
	task.UpdatedAt = time.Now().UTC()
	updated, err := json.Marshal(task)
	if err != nil {
		return Task{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_tasks SET version=$1,updated_at=$2,payload_json=$3::jsonb WHERE workflow_id=$4 AND id=$5 AND version=$6`, task.Version, task.UpdatedAt, string(updated), workflowID, taskID, expectedVersion); err != nil {
		return Task{}, err
	}
	data, _ := json.Marshal(map[string]any{"artifact": artifact, "version": task.Version})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: EventTaskArtifactAdded, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, CausationID: causationID, PlanRevision: revision, OccurredAt: task.UpdatedAt, Data: data}); err != nil {
		return Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return Task{}, err
	}
	return task, nil
}

var _ ExecutionOutcomeRepository = (*PostgresUnitOfWork)(nil)
var _ TaskOutcomeRepository = (*PostgresUnitOfWork)(nil)
var _ TaskArtifactRepository = (*PostgresUnitOfWork)(nil)
