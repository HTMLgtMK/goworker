package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func (u *PostgresUnitOfWork) AcknowledgeExecutionStart(ctx context.Context, workflowID, taskID, executionID string, expectedVersion int64, handle RuntimeHandle, eventID, causationID string) (Execution, error) {
	if eventID == "" {
		return Execution{}, errors.New("workflow: event id is required")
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
	var status string
	var version int64
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND id=$3 FOR UPDATE`, workflowID, taskID, executionID).Scan(&status, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, ErrExecutionNotFound
	}
	if err != nil {
		return Execution{}, err
	}
	if version != expectedVersion {
		return Execution{}, ErrExecutionVersionConflict
	}
	from := ExecutionStatus(status)
	if from != ExecutionStarting && from != ExecutionSuspended {
		return Execution{}, fmt.Errorf("%w: cannot acknowledge runtime start from %s", ErrInvalidStateTransition, from)
	}
	if err := ValidateExecutionTransition(from, ExecutionRunning); err != nil {
		return Execution{}, err
	}
	var execution Execution
	if err := json.Unmarshal(payload, &execution); err != nil {
		return Execution{}, err
	}
	if handle.ExecutionID != "" && handle.ExecutionID != executionID {
		return Execution{}, errors.New("workflow: runtime returned mismatched execution id")
	}
	handle.ExecutionID = executionID
	if handle.RuntimeID == "" {
		handle.RuntimeID = execution.RuntimeID
	}
	if handle.RuntimeID != execution.RuntimeID {
		return Execution{}, errors.New("workflow: runtime returned mismatched runtime id")
	}
	now := time.Now().UTC()
	execution.Status = ExecutionRunning
	execution.RuntimeHandle = handle
	execution.Version++
	if execution.StartedAt == nil {
		execution.StartedAt = &now
	}
	updated, err := json.Marshal(execution)
	if err != nil {
		return Execution{}, err
	}
	handleJSON, err := json.Marshal(handle)
	if err != nil {
		return Execution{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET status=$1,version=$2,runtime_handle_json=$3::jsonb,payload_json=$4::jsonb WHERE workflow_id=$5 AND task_id=$6 AND id=$7 AND version=$8`, string(ExecutionRunning), execution.Version, string(handleJSON), string(updated), workflowID, taskID, executionID, expectedVersion)
	if err != nil {
		return Execution{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Execution{}, err
	}
	if count != 1 {
		return Execution{}, ErrExecutionVersionConflict
	}
	data, _ := json.Marshal(map[string]any{"from": from, "to": ExecutionRunning, "version": execution.Version, "runtime_handle": handle})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: EventExecutionStarted, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, CausationID: causationID, PlanRevision: revision, OccurredAt: now, Data: data}); err != nil {
		return Execution{}, err
	}
	if err := tx.Commit(); err != nil {
		return Execution{}, fmt.Errorf("workflow: commit runtime acknowledgement: %w", err)
	}
	return execution, nil
}

var _ ExecutionStartRepository = (*PostgresUnitOfWork)(nil)
