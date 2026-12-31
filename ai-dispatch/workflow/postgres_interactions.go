package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func (u *PostgresUnitOfWork) CreateInteraction(ctx context.Context, interaction Interaction, eventID, causationID string) (Interaction, error) {
	if interaction.ID == "" || interaction.WorkflowID == "" || eventID == "" || !validInteractionType(interaction.Type) {
		return Interaction{}, errors.New("workflow: interaction id, workflow id, event id and valid type are required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Interaction{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID, workflowStatus string
	var revision, workflowVersion int64
	var workflowPayload []byte
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision,status,version,payload_json FROM workflows WHERE id=$1 FOR UPDATE`, interaction.WorkflowID).Scan(&featureID, &revision, &workflowStatus, &workflowVersion, &workflowPayload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Interaction{}, ErrWorkflowNotFound
		}
		return Interaction{}, err
	}
	if interaction.IdempotencyKey != "" {
		var existingPayload []byte
		err := tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_interactions WHERE workflow_id=$1 AND idempotency_key=$2 FOR UPDATE`, interaction.WorkflowID, interaction.IdempotencyKey).Scan(&existingPayload)
		if err == nil {
			var existing Interaction
			if err := json.Unmarshal(existingPayload, &existing); err != nil {
				return Interaction{}, err
			}
			requested, _ := json.Marshal(interaction.Request)
			stored, _ := json.Marshal(existing.Request)
			sameTask := existing.TaskID == interaction.TaskID || (interaction.TaskID == "" && interaction.ExecutionID != "" && existing.ExecutionID == interaction.ExecutionID)
			if existing.Type != interaction.Type || !sameTask || existing.ExecutionID != interaction.ExecutionID || string(requested) != string(stored) {
				return Interaction{}, ErrInteractionIdempotencyConflict
			}
			if err := tx.Commit(); err != nil {
				return Interaction{}, err
			}
			return existing, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return Interaction{}, err
		}
	}
	if interaction.TaskID != "" {
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_tasks WHERE workflow_id=$1 AND id=$2)`, interaction.WorkflowID, interaction.TaskID).Scan(&exists); err != nil {
			return Interaction{}, err
		}
		if !exists {
			return Interaction{}, ErrTaskNotFound
		}
	}
	if interaction.ExecutionID != "" {
		var executionTaskID, executionStatus string
		err := tx.QueryRowContext(ctx, `SELECT task_id,status FROM workflow_executions WHERE workflow_id=$1 AND id=$2`, interaction.WorkflowID, interaction.ExecutionID).Scan(&executionTaskID, &executionStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return Interaction{}, ErrExecutionNotFound
		}
		if err != nil {
			return Interaction{}, err
		}
		if interaction.TaskID != "" && interaction.TaskID != executionTaskID {
			return Interaction{}, errors.New("workflow: interaction execution does not belong to task")
		}
		if interaction.TaskID == "" {
			interaction.TaskID = executionTaskID
		}
		if interaction.Type == InteractionReview && ExecutionStatus(executionStatus) != ExecutionSucceeded && ExecutionStatus(executionStatus) != ExecutionFailed {
			return Interaction{}, fmt.Errorf("%w: review requires a terminal execution, got %s", ErrInvalidStateTransition, executionStatus)
		}
	}
	if interaction.TaskID != "" {
		var taskStatus string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM workflow_tasks WHERE workflow_id=$1 AND id=$2`, interaction.WorkflowID, interaction.TaskID).Scan(&taskStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return Interaction{}, ErrTaskNotFound
			}
			return Interaction{}, err
		}
		if TaskStatus(taskStatus) != TaskPending && TaskStatus(taskStatus) != TaskInProgress {
			return Interaction{}, fmt.Errorf("%w: task is %s", ErrTaskNotActive, taskStatus)
		}
		if interaction.Type == InteractionReview && TaskStatus(taskStatus) != TaskInProgress {
			return Interaction{}, fmt.Errorf("%w: review requires an in-progress task, got %s", ErrInvalidStateTransition, taskStatus)
		}
	}
	if interaction.Type == InteractionReview && (interaction.TaskID == "" || interaction.ExecutionID == "") {
		return Interaction{}, errors.New("workflow: review interaction requires task and execution ids")
	}
	// Task-scoped interactions block only their Task. Validate that the
	// Workflow is still non-terminal, but reserve WorkflowWaiting for
	// workflow-wide gates so unrelated Tasks remain eligible for dispatch.
	if WorkflowStatus(workflowStatus) != WorkflowWaiting {
		if err := ValidateWorkflowTransition(WorkflowStatus(workflowStatus), WorkflowWaiting); err != nil {
			return Interaction{}, err
		}
	}
	if interaction.TaskID == "" && WorkflowStatus(workflowStatus) != WorkflowWaiting {
		var wf Workflow
		if err := json.Unmarshal(workflowPayload, &wf); err != nil {
			return Interaction{}, err
		}
		wf.Status = WorkflowWaiting
		wf.Version = workflowVersion + 1
		wf.UpdatedAt = time.Now().UTC()
		updatedWorkflow, err := json.Marshal(wf)
		if err != nil {
			return Interaction{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflows SET status=$1,version=$2,updated_at=$3,payload_json=$4::jsonb WHERE id=$5 AND version=$6`, string(WorkflowWaiting), wf.Version, wf.UpdatedAt, string(updatedWorkflow), interaction.WorkflowID, workflowVersion); err != nil {
			return Interaction{}, err
		}
		statusData, _ := json.Marshal(map[string]any{"from": workflowStatus, "to": WorkflowWaiting, "version": wf.Version})
		if err := appendWorkflowEventTx(ctx, tx, interaction.WorkflowID, WorkflowEvent{ID: "interaction-waiting:" + interaction.ID, Type: EventWorkflowStatusChanged, FeatureID: featureID, WorkflowID: interaction.WorkflowID, PlanRevision: revision, OccurredAt: wf.UpdatedAt, Data: statusData}); err != nil {
			return Interaction{}, err
		}
	} else {
		// Task-scoped interaction changes, and additional gates while the
		// Workflow is already Waiting, still invalidate orchestration snapshots.
		var wf Workflow
		if err := json.Unmarshal(workflowPayload, &wf); err != nil {
			return Interaction{}, err
		}
		wf.Version = workflowVersion + 1
		wf.UpdatedAt = time.Now().UTC()
		updatedWorkflow, err := json.Marshal(wf)
		if err != nil {
			return Interaction{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflows SET version=$1,updated_at=$2,payload_json=$3::jsonb WHERE id=$4 AND version=$5`, wf.Version, wf.UpdatedAt, string(updatedWorkflow), interaction.WorkflowID, workflowVersion); err != nil {
			return Interaction{}, err
		}
	}
	if interaction.Status == "" {
		interaction.Status = InteractionPending
	}
	if interaction.Status != InteractionPending {
		return Interaction{}, errors.New("workflow: new interaction must be pending")
	}
	if interaction.CreatedAt.IsZero() {
		interaction.CreatedAt = time.Now().UTC()
	}
	payload, err := json.Marshal(interaction)
	if err != nil {
		return Interaction{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_interactions(id,workflow_id,task_id,execution_id,type,status,payload_json,created_at,idempotency_key) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)`, interaction.ID, interaction.WorkflowID, nullIfEmpty(interaction.TaskID), nullIfEmpty(interaction.ExecutionID), string(interaction.Type), string(interaction.Status), string(payload), interaction.CreatedAt, nullIfEmpty(interaction.IdempotencyKey)); err != nil {
		return Interaction{}, err
	}
	data, _ := json.Marshal(map[string]any{"interaction_id": interaction.ID, "interaction_type": interaction.Type, "task_id": interaction.TaskID, "execution_id": interaction.ExecutionID})
	if err := appendWorkflowEventTx(ctx, tx, interaction.WorkflowID, WorkflowEvent{ID: eventID, Type: EventInteractionRequired, FeatureID: featureID, WorkflowID: interaction.WorkflowID, TaskID: interaction.TaskID, ExecutionID: interaction.ExecutionID, InteractionID: interaction.ID, CausationID: causationID, PlanRevision: revision, OccurredAt: interaction.CreatedAt, Data: data}); err != nil {
		return Interaction{}, err
	}
	if err := tx.Commit(); err != nil {
		return Interaction{}, fmt.Errorf("workflow: commit interaction: %w", err)
	}
	return interaction, nil
}

func (u *PostgresUnitOfWork) ResolveInteraction(ctx context.Context, workflowID, interactionID string, response map[string]any, eventID, causationID string) (Interaction, error) {
	if eventID == "" {
		return Interaction{}, errors.New("workflow: event id is required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Interaction{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID, workflowStatus string
	var revision, workflowVersion int64
	var workflowPayload []byte
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision,status,version,payload_json FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &revision, &workflowStatus, &workflowVersion, &workflowPayload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Interaction{}, ErrWorkflowNotFound
		}
		return Interaction{}, err
	}
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_interactions WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, workflowID, interactionID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Interaction{}, ErrInteractionNotFound
	}
	if err != nil {
		return Interaction{}, err
	}
	var interaction Interaction
	if err := json.Unmarshal(payload, &interaction); err != nil {
		return Interaction{}, err
	}
	if interaction.Status != InteractionPending {
		return Interaction{}, ErrInteractionAlreadyResolved
	}
	now := time.Now().UTC()
	interaction.Status = InteractionResolved
	interaction.Response = response
	interaction.ResolvedAt = &now
	updated, err := json.Marshal(interaction)
	if err != nil {
		return Interaction{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_interactions SET status=$1,payload_json=$2::jsonb,resolved_at=$3 WHERE workflow_id=$4 AND id=$5`, string(InteractionResolved), string(updated), now, workflowID, interactionID); err != nil {
		return Interaction{}, err
	}
	data, _ := json.Marshal(map[string]any{"interaction_id": interaction.ID, "interaction_type": interaction.Type, "response": response})
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: EventInteractionResolved, FeatureID: featureID, WorkflowID: workflowID, TaskID: interaction.TaskID, ExecutionID: interaction.ExecutionID, InteractionID: interaction.ID, CausationID: causationID, PlanRevision: revision, OccurredAt: now, Data: data}); err != nil {
		return Interaction{}, err
	}
	if interaction.Request["kind"] == "execution_recovery" {
		if err := applyRecoveryInteractionResolutionTx(ctx, tx, workflowID, interaction, response, featureID, revision, now); err != nil {
			return Interaction{}, err
		}
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_interactions WHERE workflow_id=$1 AND status='pending' AND task_id IS NULL)`, workflowID).Scan(&pending); err != nil {
		return Interaction{}, err
	}
	if !pending && WorkflowStatus(workflowStatus) == WorkflowWaiting {
		var wf Workflow
		if err := json.Unmarshal(workflowPayload, &wf); err != nil {
			return Interaction{}, err
		}
		wf.Status = WorkflowActive
		wf.Version = workflowVersion + 1
		wf.UpdatedAt = now
		updatedWorkflow, err := json.Marshal(wf)
		if err != nil {
			return Interaction{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflows SET status=$1,version=$2,updated_at=$3,payload_json=$4::jsonb WHERE id=$5 AND version=$6`, string(WorkflowActive), wf.Version, now, string(updatedWorkflow), workflowID, workflowVersion); err != nil {
			return Interaction{}, err
		}
		statusData, _ := json.Marshal(map[string]any{"from": WorkflowWaiting, "to": WorkflowActive, "version": wf.Version})
		if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: "interaction-resumed:" + interaction.ID, Type: EventWorkflowStatusChanged, FeatureID: featureID, WorkflowID: workflowID, PlanRevision: revision, OccurredAt: now, Data: statusData}); err != nil {
			return Interaction{}, err
		}
	} else {
		// Resolving one of several pending interactions still changes the input
		// observed by orchestration, so it must invalidate in-flight Turns.
		var wf Workflow
		if err := json.Unmarshal(workflowPayload, &wf); err != nil {
			return Interaction{}, err
		}
		wf.Version = workflowVersion + 1
		wf.UpdatedAt = now
		updatedWorkflow, err := json.Marshal(wf)
		if err != nil {
			return Interaction{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflows SET version=$1,updated_at=$2,payload_json=$3::jsonb WHERE id=$4 AND version=$5`, wf.Version, now, string(updatedWorkflow), workflowID, workflowVersion); err != nil {
			return Interaction{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Interaction{}, err
	}
	return interaction, nil
}

var _ InteractionCommandRepository = (*PostgresUnitOfWork)(nil)

// applyRecoveryInteractionResolutionTx turns an explicit HITL decision into a
// durable Execution outcome in the same transaction as resolving the gate.
// No automatic retry is performed: retry authorization becomes a retryable
// failure, which is then handled by the normal Workflow failure policy.
func applyRecoveryInteractionResolutionTx(ctx context.Context, tx *sql.Tx, workflowID string, interaction Interaction, response map[string]any, featureID string, revision int64, now time.Time) error {
	choice, _ := response["choice"].(string)
	var next ExecutionStatus
	var resultValue *ExecutionResult
	var failure *Failure
	switch choice {
	case "confirm_completed":
		next = ExecutionSucceeded
		resultValue = &ExecutionResult{Summary: "Completion manually confirmed during recovery", Output: map[string]any{"recovery_resolution": "human_confirmed"}}
	case "authorize_retry":
		next = ExecutionFailed
		failure = &Failure{Class: "recovery", Code: "retry_authorized", Message: "A human verified that the previous prompt did not execute and authorized retry", Retryable: true}
	default:
		return errors.New("workflow: recovery interaction requires choice confirm_completed or authorize_retry")
	}
	var current string
	var version int64
	var payload []byte
	err := tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND id=$3 FOR UPDATE`, workflowID, interaction.TaskID, interaction.ExecutionID).Scan(&current, &version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrExecutionNotFound
	}
	if err != nil {
		return err
	}
	if err := ValidateExecutionTransition(ExecutionStatus(current), next); err != nil {
		return fmt.Errorf("workflow: recovery decision cannot transition execution from %s to %s: %w", current, next, err)
	}
	var execution Execution
	if err := json.Unmarshal(payload, &execution); err != nil {
		return err
	}
	execution.Status = next
	execution.Version = version + 1
	execution.Result = resultValue
	execution.Failure = failure
	execution.RetryAuthorized = choice == "authorize_retry"
	execution.FinishedAt = &now
	if resultValue != nil {
		resultValue.FinishedAt = &now
	}
	updated, err := json.Marshal(execution)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET status=$1,version=$2,finished_at=$3,payload_json=$4::jsonb WHERE workflow_id=$5 AND task_id=$6 AND id=$7 AND version=$8`, string(next), execution.Version, now, string(updated), workflowID, interaction.TaskID, interaction.ExecutionID, version); err != nil {
		return err
	}
	eventType := EventExecutionCompleted
	if next == ExecutionFailed {
		eventType = EventExecutionFailed
	}
	data, _ := json.Marshal(map[string]any{"status": next, "result": resultValue, "failure": failure, "version": execution.Version, "recovery_interaction_id": interaction.ID})
	return appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: "recovery-outcome:" + interaction.ID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: interaction.TaskID, ExecutionID: interaction.ExecutionID, InteractionID: interaction.ID, CausationID: interaction.ID, PlanRevision: revision, OccurredAt: now, Data: data})
}
