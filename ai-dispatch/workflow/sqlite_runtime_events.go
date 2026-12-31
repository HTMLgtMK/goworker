package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ApplyRuntimeEvent deduplicates a Runtime callback and applies its Execution
// transition plus WorkflowEvent/Outbox append in one database transaction.
// duplicate=true means the callback was already committed and is safe to ack.
func (u *SQLiteUnitOfWork) ApplyRuntimeEvent(ctx context.Context, workflowID, taskID string, event RuntimeEvent) (Execution, bool, error) {
	if workflowID == "" || taskID == "" || event.ID == "" || event.ExecutionID == "" {
		return Execution{}, false, errors.New("workflow: runtime event requires workflow, task, execution and event ids")
	}
	if (event.WorkflowID != "" && event.WorkflowID != workflowID) || (event.TaskID != "" && event.TaskID != taskID) {
		return Execution{}, false, errors.New("workflow: runtime event scope does not match target execution")
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return Execution{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1`, workflowID).Scan(&featureID, &revision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Execution{}, false, ErrWorkflowNotFound
		}
		return Execution{}, false, err
	}
	var currentStatus string
	var version int64
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND id=$3`, workflowID, taskID, event.ExecutionID).Scan(&currentStatus, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, false, ErrExecutionNotFound
	}
	if err != nil {
		return Execution{}, false, err
	}
	insert, err := tx.ExecContext(ctx, `INSERT INTO workflow_runtime_event_receipts(workflow_id,execution_id,runtime_event_id,event_type,received_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(workflow_id,execution_id,runtime_event_id) DO NOTHING`, workflowID, event.ExecutionID, event.ID, event.Type, sqliteMillis(time.Now()))
	if err != nil {
		return Execution{}, false, err
	}
	inserted, err := insert.RowsAffected()
	if err != nil {
		return Execution{}, false, err
	}
	var execution Execution
	if err := json.Unmarshal(payload, &execution); err != nil {
		return Execution{}, false, err
	}
	if inserted == 0 {
		if err := tx.Commit(); err != nil {
			return Execution{}, false, err
		}
		return execution, true, nil
	}
	if event.Type == "failed" && event.Failure == nil {
		return Execution{}, false, errors.New("workflow: failed runtime event requires failure details")
	}
	from := ExecutionStatus(currentStatus)
	next := from
	switch event.Type {
	case "started":
		next = ExecutionRunning
	case "progress":
	case "completed":
		next = ExecutionSucceeded
	case "failed":
		next = ExecutionFailed
	case "cancelled":
		next = ExecutionCancelled
	case "suspended":
		next = ExecutionSuspended
	default:
		return Execution{}, false, fmt.Errorf("workflow: unsupported runtime event type %q", event.Type)
	}
	if next != from {
		if err := ValidateExecutionTransition(from, next); err != nil {
			return Execution{}, false, err
		}
	}
	now := runtimeEventTime(event.OccurredAt)
	// Progress is an append-only observation, not an Execution state
	// transition. Bumping the Execution version for every streamed update
	// invalidates orchestration snapshots and can starve decisions under a
	// high-volume runtime. Persist only the receipt and business event.
	if event.Type != "progress" {
		execution.Status = next
		execution.Version++
	}
	if event.Type != "progress" && event.Handle.ExecutionID != "" {
		if event.Handle.ExecutionID != execution.ID {
			return Execution{}, false, errors.New("workflow: runtime event handle execution mismatch")
		}
		execution.RuntimeHandle = event.Handle
	}
	if event.Type != "progress" && event.Result != nil {
		execution.Result = event.Result
	}
	if event.Type != "progress" && event.Failure != nil {
		execution.Failure = event.Failure
	}
	if event.Type != "progress" && next == ExecutionRunning && execution.StartedAt == nil {
		execution.StartedAt = &now
	}
	if event.Type != "progress" && (next == ExecutionSucceeded || next == ExecutionFailed || next == ExecutionCancelled) {
		execution.FinishedAt = &now
		if execution.Result != nil && execution.Result.FinishedAt == nil {
			execution.Result.FinishedAt = &now
		}
	}
	if event.Type != "progress" {
		updated, err := json.Marshal(execution)
		if err != nil {
			return Execution{}, false, err
		}
		handleJSON, err := json.Marshal(execution.RuntimeHandle)
		if err != nil {
			return Execution{}, false, err
		}
		var finishedAt any
		if execution.FinishedAt != nil {
			finishedAt = sqliteMillis(*execution.FinishedAt)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET status=$1,version=$2,runtime_handle_json=$3,finished_at=$4,payload_json=$5 WHERE workflow_id=$6 AND task_id=$7 AND id=$8 AND version=$9`, string(next), execution.Version, string(handleJSON), finishedAt, string(updated), workflowID, taskID, event.ExecutionID, version); err != nil {
			return Execution{}, false, err
		}
	}
	eventType := EventExecutionStatusChanged
	switch event.Type {
	case "started":
		eventType = EventExecutionStarted
	case "progress":
		eventType = EventTaskProgress
	case "completed":
		eventType = EventExecutionCompleted
	case "failed":
		eventType = EventExecutionFailed
	case "cancelled":
		eventType = EventExecutionCancelled
	}
	data, _ := json.Marshal(map[string]any{"runtime_event_id": event.ID, "runtime_event_type": event.Type, "payload": event.Payload, "result": event.Result, "failure": event.Failure, "from": from, "to": next, "version": execution.Version})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: "runtime:" + event.ExecutionID + ":" + event.ID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: event.ExecutionID, CausationID: event.ID, PlanRevision: revision, OccurredAt: now, Data: data}); err != nil {
		return Execution{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Execution{}, false, fmt.Errorf("workflow: commit runtime event: %w", err)
	}
	return execution, false, nil
}

var _ RuntimeEventRepository = (*SQLiteUnitOfWork)(nil)
