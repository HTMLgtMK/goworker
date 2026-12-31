package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// TransitionWorkflowStatus persists a Workflow state transition, its Version
// increment, and its event/outbox record atomically. expectedVersion protects
// commands issued from stale REST/SSE snapshots across daemon processes.
func (u *PostgresUnitOfWork) TransitionWorkflowStatus(ctx context.Context, workflowID string, expectedVersion int64, next WorkflowStatus, eventID, causationID string) (Workflow, error) {
	return u.transitionWorkflowStatus(ctx, workflowID, expectedVersion, next, nil, eventID, causationID)
}

func (u *PostgresUnitOfWork) TransitionWorkflowStatusWithFailure(ctx context.Context, workflowID string, expectedVersion int64, next WorkflowStatus, failure *Failure, eventID, causationID string) (Workflow, error) {
	if next != WorkflowFailed {
		return Workflow{}, errors.New("workflow: failure details require failed status")
	}
	if failure == nil {
		return Workflow{}, errors.New("workflow: failure details are required")
	}
	return u.transitionWorkflowStatus(ctx, workflowID, expectedVersion, next, failure, eventID, causationID)
}

func (u *PostgresUnitOfWork) transitionWorkflowStatus(ctx context.Context, workflowID string, expectedVersion int64, next WorkflowStatus, failure *Failure, eventID, causationID string) (Workflow, error) {
	if eventID == "" {
		return Workflow{}, errors.New("workflow: event id is required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Workflow{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var current Workflow
	var payload []byte
	var featureID, currentStatus string
	var currentVersion, currentPlanRevision int64
	err = tx.QueryRowContext(ctx, `SELECT status,version,feature_id,current_plan_revision,payload_json FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&currentStatus, &currentVersion, &featureID, &currentPlanRevision, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Workflow{}, ErrWorkflowNotFound
	}
	if err != nil {
		return Workflow{}, err
	}
	if currentVersion != expectedVersion {
		return Workflow{}, ErrWorkflowVersionConflict
	}
	if err := ValidateWorkflowTransition(WorkflowStatus(currentStatus), next); err != nil {
		return Workflow{}, err
	}
	if err := json.Unmarshal(payload, &current); err != nil {
		return Workflow{}, err
	}
	if next == WorkflowCompleted || next == WorkflowFailed || next == WorkflowCancelled {
		if err := validateWorkflowTerminalTransitionTx(ctx, tx, workflowID, currentPlanRevision, next); err != nil {
			return Workflow{}, err
		}
	}
	current.Status = WorkflowStatus(currentStatus)
	current.Version = currentVersion
	current.CurrentPlanRevision = currentPlanRevision
	current.Status = next
	if next == WorkflowFailed {
		current.Failure = failure
	} else if next == WorkflowActive {
		current.Failure = nil
	}
	current.Version++
	current.UpdatedAt = time.Now().UTC()
	updatedJSON, err := json.Marshal(current)
	if err != nil {
		return Workflow{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflows SET status=$1,version=$2,updated_at=$3,payload_json=$4::jsonb WHERE id=$5 AND version=$6`, string(next), current.Version, current.UpdatedAt, string(updatedJSON), workflowID, expectedVersion)
	if err != nil {
		return Workflow{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Workflow{}, err
	}
	if count != 1 {
		return Workflow{}, ErrWorkflowVersionConflict
	}
	eventType := EventWorkflowStatusChanged
	switch next {
	case WorkflowCompleted:
		eventType = EventWorkflowCompleted
	case WorkflowFailed:
		eventType = EventWorkflowFailed
	case WorkflowCancelled:
		eventType = EventWorkflowCancelled
	case WorkflowActive:
		eventType = EventWorkflowStarted
	}
	eventData := map[string]any{"from": currentStatus, "to": string(next), "version": current.Version}
	if failure != nil {
		eventData["failure"] = failure
	}
	data, err := json.Marshal(eventData)
	if err != nil {
		return Workflow{}, err
	}
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, CorrelationID: current.Requester.CorrelationID, CausationID: causationID, PlanRevision: current.CurrentPlanRevision, OccurredAt: current.UpdatedAt, Data: data}); err != nil {
		return Workflow{}, err
	}
	if err := tx.Commit(); err != nil {
		return Workflow{}, fmt.Errorf("workflow: commit workflow transition: %w", err)
	}
	return current, nil
}

// validateWorkflowTerminalTransitionTx rechecks terminal-state invariants
// while holding the Workflow row lock. Every command that can create or mutate
// Tasks, Executions, or Interactions takes the same lock, so this closes the
// validation/transition race across daemon processes.
func validateWorkflowTerminalTransitionTx(ctx context.Context, tx *sql.Tx, workflowID string, planRevision int64, next WorkflowStatus) error {
	if next != WorkflowCompleted {
		rows, err := tx.QueryContext(ctx, `SELECT status FROM workflow_executions WHERE workflow_id=$1`, workflowID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var status string
			if err := rows.Scan(&status); err != nil {
				return err
			}
			if ExecutionStatus(status).Active() {
				return ErrWorkflowHasActiveExecutions
			}
		}
		return rows.Err()
	}
	var planJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT plan_json FROM workflow_plan_revisions WHERE workflow_id=$1 AND revision=$2`, workflowID, planRevision).Scan(&planJSON); err != nil {
		return err
	}
	var plan WorkflowPlan
	if err := json.Unmarshal(planJSON, &plan); err != nil {
		return err
	}
	taskStates := make(map[string]TaskStatus)
	taskRows, err := tx.QueryContext(ctx, `SELECT id,status FROM workflow_tasks WHERE workflow_id=$1`, workflowID)
	if err != nil {
		return err
	}
	for taskRows.Next() {
		var id, status string
		if err := taskRows.Scan(&id, &status); err != nil {
			taskRows.Close()
			return err
		}
		taskStates[id] = TaskStatus(status)
	}
	if err := taskRows.Err(); err != nil {
		taskRows.Close()
		return err
	}
	taskRows.Close()
	executionRows, err := tx.QueryContext(ctx, `SELECT status FROM workflow_executions WHERE workflow_id=$1`, workflowID)
	if err != nil {
		return err
	}
	var executionStates []ExecutionStatus
	for executionRows.Next() {
		var status string
		if err := executionRows.Scan(&status); err != nil {
			executionRows.Close()
			return err
		}
		executionStates = append(executionStates, ExecutionStatus(status))
	}
	if err := executionRows.Err(); err != nil {
		executionRows.Close()
		return err
	}
	executionRows.Close()
	interactionRows, err := tx.QueryContext(ctx, `SELECT COALESCE(task_id,''),status FROM workflow_interactions WHERE workflow_id=$1`, workflowID)
	if err != nil {
		return err
	}
	var interactions []Interaction
	for interactionRows.Next() {
		var taskID, status string
		if err := interactionRows.Scan(&taskID, &status); err != nil {
			interactionRows.Close()
			return err
		}
		interactions = append(interactions, Interaction{TaskID: taskID, Status: InteractionStatus(status)})
	}
	if err := interactionRows.Err(); err != nil {
		interactionRows.Close()
		return err
	}
	interactionRows.Close()
	return validateWorkflowTerminalState(next, plan, taskStates, executionStates, interactions)
}

func validateWorkflowTerminalState(next WorkflowStatus, plan WorkflowPlan, taskStates map[string]TaskStatus, executionStates []ExecutionStatus, interactions []Interaction) error {
	for _, status := range executionStates {
		if status.Active() {
			return ErrWorkflowHasActiveExecutions
		}
	}
	if next != WorkflowCompleted {
		return nil
	}
	required := requiredTaskIDs(plan)
	requiredSet := make(map[string]struct{}, len(required))
	for _, id := range required {
		requiredSet[id] = struct{}{}
		status, exists := taskStates[id]
		if !exists || (status != TaskCompleted && !(status == TaskFailed && plan.CompletionPolicy.AllowFailedTasks)) {
			return fmt.Errorf("%w: required task %q is %s", ErrWorkflowCompletionNotReady, id, status)
		}
	}
	for id, status := range taskStates {
		if status == TaskInProgress {
			return fmt.Errorf("%w: task %q is still in progress", ErrWorkflowCompletionNotReady, id)
		}
	}
	for _, interaction := range interactions {
		if interaction.Status != InteractionPending {
			continue
		}
		_, requiredTask := requiredSet[interaction.TaskID]
		if interaction.TaskID == "" || requiredTask {
			return fmt.Errorf("%w: interaction for task %q is pending", ErrWorkflowCompletionNotReady, interaction.TaskID)
		}
	}
	return nil
}

// TransitionTaskStatus changes only Task lifecycle state. Execution failure
// must not call this method with TaskFailed unless retry/failure policy has
// decided that the Task itself is terminal.
func (u *PostgresUnitOfWork) TransitionTaskStatus(ctx context.Context, workflowID, taskID string, expectedVersion int64, next TaskStatus, eventID, causationID string) (Task, error) {
	if eventID == "" {
		return Task{}, errors.New("workflow: event id is required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Task{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var currentRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &currentRevision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Task{}, ErrWorkflowNotFound
		}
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
	if err := ValidateTaskTransition(TaskStatus(status), next); err != nil {
		return Task{}, err
	}
	if next == TaskCompleted {
		var pendingInteraction bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_interactions WHERE workflow_id=$1 AND task_id=$2 AND status='pending')`, workflowID, taskID).Scan(&pendingInteraction); err != nil {
			return Task{}, err
		}
		if pendingInteraction {
			return Task{}, ErrTaskHasPendingInteraction
		}
	}
	if next == TaskCompleted || next == TaskFailed || next == TaskCancelled {
		var hasActiveExecution bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND status IN ('created','starting','start_unknown','running','suspended'))`, workflowID, taskID).Scan(&hasActiveExecution); err != nil {
			return Task{}, err
		}
		if hasActiveExecution {
			return Task{}, ErrTaskHasActiveExecution
		}
	}
	var task Task
	if err := json.Unmarshal(payload, &task); err != nil {
		return Task{}, err
	}
	task.Status = TaskStatus(status)
	task.Version = version
	task.Status = next
	task.Version++
	task.UpdatedAt = time.Now().UTC()
	updatedJSON, err := json.Marshal(task)
	if err != nil {
		return Task{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_tasks SET status=$1,version=$2,updated_at=$3,payload_json=$4::jsonb WHERE workflow_id=$5 AND id=$6 AND version=$7`, string(next), task.Version, task.UpdatedAt, string(updatedJSON), workflowID, taskID, expectedVersion)
	if err != nil {
		return Task{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Task{}, err
	}
	if count != 1 {
		return Task{}, ErrTaskVersionConflict
	}
	eventType := EventTaskStatusChanged
	switch next {
	case TaskInProgress:
		eventType = EventTaskStarted
	case TaskCompleted:
		eventType = EventTaskCompleted
	case TaskFailed:
		eventType = EventTaskFailed
	case TaskCancelled:
		eventType = EventTaskCancelled
	}
	data, err := statusEventData(status, string(next), task.Version)
	if err != nil {
		return Task{}, err
	}
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, CausationID: causationID, PlanRevision: currentRevision, OccurredAt: task.UpdatedAt, Data: data}); err != nil {
		return Task{}, err
	}
	if err := tx.Commit(); err != nil {
		return Task{}, fmt.Errorf("workflow: commit task transition: %w", err)
	}
	return task, nil
}

// TransitionExecutionStatus persists an Execution transition and its event in
// one transaction. It deliberately does not mutate Task status.
func (u *PostgresUnitOfWork) TransitionExecutionStatus(ctx context.Context, workflowID, taskID, executionID string, expectedVersion int64, next ExecutionStatus, eventID, causationID string) (Execution, error) {
	if eventID == "" {
		return Execution{}, errors.New("workflow: event id is required")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Execution{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var featureID string
	var currentRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &currentRevision); err != nil {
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
	if err := ValidateExecutionTransition(ExecutionStatus(status), next); err != nil {
		return Execution{}, err
	}
	var execution Execution
	if err := json.Unmarshal(payload, &execution); err != nil {
		return Execution{}, err
	}
	execution.Status = ExecutionStatus(status)
	execution.Version = version
	now := time.Now().UTC()
	execution.Status = next
	execution.Version++
	if next == ExecutionRunning && execution.StartedAt == nil {
		execution.StartedAt = &now
	}
	if next == ExecutionSucceeded || next == ExecutionFailed || next == ExecutionCancelled {
		execution.FinishedAt = &now
	}
	updatedJSON, err := json.Marshal(execution)
	if err != nil {
		return Execution{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET status=$1,version=$2,finished_at=$3,payload_json=$4::jsonb WHERE workflow_id=$5 AND task_id=$6 AND id=$7 AND version=$8`, string(next), execution.Version, execution.FinishedAt, string(updatedJSON), workflowID, taskID, executionID, expectedVersion)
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
	eventType := EventExecutionStatusChanged
	switch next {
	case ExecutionRunning:
		eventType = EventExecutionStarted
	case ExecutionSucceeded:
		eventType = EventExecutionCompleted
	case ExecutionFailed:
		eventType = EventExecutionFailed
	case ExecutionCancelled:
		eventType = EventExecutionCancelled
	}
	data, err := statusEventData(status, string(next), execution.Version)
	if err != nil {
		return Execution{}, err
	}
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: eventType, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, CausationID: causationID, PlanRevision: currentRevision, OccurredAt: now, Data: data}); err != nil {
		return Execution{}, err
	}
	if err := tx.Commit(); err != nil {
		return Execution{}, fmt.Errorf("workflow: commit execution transition: %w", err)
	}
	return execution, nil
}

// Migrate installs the Workflow schema. A PostgreSQL advisory transaction lock
// makes concurrent daemon startup safe: only one process applies a migration.

func (u *PostgresUnitOfWork) CreateWorkflow(ctx context.Context, feature Feature, workflow Workflow, initialPlan WorkflowPlan) error {
	if feature.ID == "" || workflow.ID == "" || workflow.FeatureID != feature.ID {
		return errors.New("workflow: feature and workflow ids are required and must match")
	}
	if workflow.CurrentPlanRevision != 1 {
		return errors.New("workflow: initial plan revision must be 1")
	}
	if len(initialPlan.CompletionPolicy.RequiredTaskIDs) == 0 && len(initialPlan.CompletionPolicy.OptionalTaskIDs) == 0 && !initialPlan.CompletionPolicy.AllowFailedTasks {
		initialPlan.CompletionPolicy = feature.CompletionPolicy
	}
	if err := ValidatePlan(initialPlan); err != nil {
		return err
	}
	feature.WorkflowIDs = appendUniqueString(feature.WorkflowIDs, workflow.ID)
	if feature.Status == "" {
		feature.Status = FeatureAccepted
	}
	if workflow.Status == "" {
		workflow.Status = WorkflowCreated
	}
	feature.CurrentWorkflowID = workflow.ID
	if feature.Version == 0 {
		feature.Version = 1
	}
	if workflow.Version == 0 {
		workflow.Version = 1
	}
	if feature.CreatedAt.IsZero() {
		feature.CreatedAt = time.Now().UTC()
	}
	if feature.UpdatedAt.IsZero() {
		feature.UpdatedAt = feature.CreatedAt
	}
	if workflow.CreatedAt.IsZero() {
		workflow.CreatedAt = feature.CreatedAt
	}
	if workflow.UpdatedAt.IsZero() {
		workflow.UpdatedAt = workflow.CreatedAt
	}
	featureJSON, err := json.Marshal(feature)
	if err != nil {
		return err
	}
	requesterJSON, err := json.Marshal(feature.Requester)
	if err != nil {
		return err
	}
	workflowJSON, err := json.Marshal(workflow)
	if err != nil {
		return err
	}
	planJSON, err := json.Marshal(initialPlan)
	if err != nil {
		return err
	}

	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("workflow: begin creation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_features (id, requester_json, status, version, payload_json, created_at, updated_at, idempotency_key, idempotency_hash) VALUES ($1, $2::jsonb, $3, $4, $5::jsonb, $6, $7, $8, $9)`, feature.ID, string(requesterJSON), string(feature.Status), feature.Version, string(featureJSON), feature.CreatedAt, feature.UpdatedAt, nullIfEmpty(feature.IdempotencyKey), nullIfEmpty(feature.IdempotencyHash))
	if err != nil {
		return fmt.Errorf("workflow: create feature: %w", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workflows (id, feature_id, status, current_plan_revision, next_event_sequence, version, payload_json, created_at, updated_at) VALUES ($1, $2, $3, 1, 1, $4, $5::jsonb, $6, $7)`, workflow.ID, feature.ID, string(workflow.Status), workflow.Version, string(workflowJSON), workflow.CreatedAt, workflow.UpdatedAt)
	if err != nil {
		return fmt.Errorf("workflow: create workflow: %w", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_plan_revisions (workflow_id, revision, parent_revision, plan_json, change_set_json, created_at) VALUES ($1, 1, 0, $2::jsonb, '{}'::jsonb, $3)`, workflow.ID, string(planJSON), workflow.CreatedAt)
	if err != nil {
		return fmt.Errorf("workflow: create initial plan revision: %w", err)
	}
	for _, spec := range initialPlan.Tasks {
		task := Task{ID: spec.ID, WorkflowID: workflow.ID, Title: spec.Title, Description: spec.Description, Status: TaskPending, Version: 1, CreatedAt: workflow.CreatedAt, UpdatedAt: workflow.CreatedAt}
		taskJSON, err := json.Marshal(task)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_tasks (id, workflow_id, status, version, payload_json, created_at, updated_at) VALUES ($1, $2, $3, 1, $4::jsonb, $5, $5)`, task.ID, workflow.ID, string(TaskPending), string(taskJSON), task.CreatedAt); err != nil {
			return fmt.Errorf("workflow: create task %q: %w", spec.ID, err)
		}
	}
	initialEvents := []WorkflowEvent{
		{ID: "feature-created:" + feature.ID, Type: EventFeatureCreated, FeatureID: feature.ID, WorkflowID: workflow.ID, OccurredAt: feature.CreatedAt},
		{ID: "workflow-created:" + workflow.ID, Type: EventWorkflowCreated, FeatureID: feature.ID, WorkflowID: workflow.ID, PlanRevision: 1, OccurredAt: workflow.CreatedAt},
	}
	for _, event := range initialEvents {
		var sequence int64
		if err := tx.QueryRowContext(ctx, `UPDATE workflows SET next_event_sequence=next_event_sequence+1 WHERE id=$1 RETURNING next_event_sequence-1`, workflow.ID).Scan(&sequence); err != nil {
			return err
		}
		event.Sequence = sequence
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_events (id, workflow_id, sequence, event_type, occurred_at, payload_json) VALUES ($1,$2,$3,$4,$5,$6::jsonb)`, event.ID, workflow.ID, sequence, string(event.Type), event.OccurredAt, string(payload)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_outbox (event_id, workflow_id, sequence, payload_json, status, created_at) VALUES ($1,$2,$3,$4::jsonb,'pending',$5)`, event.ID, workflow.ID, sequence, string(payload), event.OccurredAt); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("workflow: commit creation: %w", err)
	}
	return nil
}

func appendUniqueString(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

// LoadOrchestrationInput reads all orchestration context from one repeatable
// read snapshot. The trigger event is optional for initial/manual turns.

func statusEventData(from, to string, version int64) (json.RawMessage, error) {
	data, err := json.Marshal(map[string]any{"from": from, "to": to, "version": version})
	return json.RawMessage(data), err
}

// CreateExecution reserves a new execution attempt and links it to its Task in
// one transaction. It performs no Runtime side effect; the caller starts the
// Runtime only after this durable reservation commits.
func (u *PostgresUnitOfWork) CreateExecution(ctx context.Context, workflowID, taskID string, expectedTaskVersion int64, execution Execution, eventID, causationID string) (Execution, Task, error) {
	if execution.ID == "" || eventID == "" {
		return Execution{}, Task{}, errors.New("workflow: execution id and event id are required")
	}
	if execution.TaskID != "" && execution.TaskID != taskID {
		return Execution{}, Task{}, errors.New("workflow: execution task id mismatch")
	}
	if execution.RuntimeHandle.ExecutionID != "" && execution.RuntimeHandle.ExecutionID != execution.ID {
		return Execution{}, Task{}, errors.New("workflow: runtime handle execution id mismatch")
	}
	tx, err := u.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Execution{}, Task{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var featureID, workflowStatus string
	var planRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT feature_id,current_plan_revision,status FROM workflows WHERE id=$1 FOR UPDATE`, workflowID).Scan(&featureID, &planRevision, &workflowStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Execution{}, Task{}, ErrWorkflowNotFound
		}
		return Execution{}, Task{}, err
	}
	// The deterministic Execution ID makes Action retries idempotent. If a
	// previous attempt committed creation but crashed before acknowledging the
	// Action, return the existing Execution instead of creating another one.
	var existingPayload []byte
	existingErr := tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_executions WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, workflowID, execution.ID).Scan(&existingPayload)
	if existingErr == nil {
		var existing Execution
		if err := json.Unmarshal(existingPayload, &existing); err != nil {
			return Execution{}, Task{}, err
		}
		if existing.TaskID != taskID || existing.IdempotencyKey != execution.IdempotencyKey {
			return Execution{}, Task{}, ErrExecutionIdempotencyConflict
		}
		if execution.PlanRevision > 0 && (execution.PlanRevision != planRevision || (existing.PlanRevision > 0 && existing.PlanRevision != execution.PlanRevision)) {
			return Execution{}, Task{}, ErrPlanRevisionConflict
		}
		if existing.Status == ExecutionCreated {
			if WorkflowStatus(workflowStatus) != WorkflowActive {
				return Execution{}, Task{}, fmt.Errorf("%w: cannot resume dispatch while workflow is %s", ErrInvalidStateTransition, workflowStatus)
			}
			var hasPendingInteraction bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_interactions WHERE workflow_id=$1 AND task_id=$2 AND status='pending')`, workflowID, taskID).Scan(&hasPendingInteraction); err != nil {
				return Execution{}, Task{}, err
			}
			if hasPendingInteraction {
				return Execution{}, Task{}, ErrTaskHasPendingInteraction
			}
		}
		var taskPayload []byte
		if err := tx.QueryRowContext(ctx, `SELECT payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2`, workflowID, taskID).Scan(&taskPayload); err != nil {
			return Execution{}, Task{}, err
		}
		var task Task
		if err := json.Unmarshal(taskPayload, &task); err != nil {
			return Execution{}, Task{}, err
		}
		if err := tx.Commit(); err != nil {
			return Execution{}, Task{}, err
		}
		return existing, task, nil
	} else if !errors.Is(existingErr, sql.ErrNoRows) {
		return Execution{}, Task{}, existingErr
	}
	if WorkflowStatus(workflowStatus) != WorkflowActive {
		return Execution{}, Task{}, fmt.Errorf("%w: cannot dispatch while workflow is %s", ErrInvalidStateTransition, workflowStatus)
	}
	if execution.PlanRevision > 0 && execution.PlanRevision != planRevision {
		return Execution{}, Task{}, ErrPlanRevisionConflict
	}
	var taskInPlan bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_plan_revisions r CROSS JOIN LATERAL jsonb_array_elements(r.plan_json->'tasks') AS task(spec) WHERE r.workflow_id=$1 AND r.revision=$2 AND task.spec->>'id'=$3)`, workflowID, planRevision, taskID).Scan(&taskInPlan); err != nil {
		return Execution{}, Task{}, err
	}
	if !taskInPlan {
		return Execution{}, Task{}, ErrTaskNotInCurrentPlan
	}
	var dependenciesPending bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM workflow_plan_revisions r
			CROSS JOIN LATERAL jsonb_array_elements(COALESCE(r.plan_json->'dependencies','[]'::jsonb)) edge
			JOIN workflow_tasks prerequisite ON prerequisite.workflow_id=r.workflow_id AND prerequisite.id=edge->>'depends_on_task_id'
			WHERE r.workflow_id=$1 AND r.revision=$2 AND edge->>'task_id'=$3 AND prerequisite.status <> 'completed'
		)`, workflowID, planRevision, taskID).Scan(&dependenciesPending); err != nil {
		return Execution{}, Task{}, err
	}
	if dependenciesPending {
		return Execution{}, Task{}, ErrTaskDependenciesPending
	}
	var hasPendingInteraction bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_interactions WHERE workflow_id=$1 AND task_id=$2 AND status='pending')`, workflowID, taskID).Scan(&hasPendingInteraction); err != nil {
		return Execution{}, Task{}, err
	}
	if hasPendingInteraction {
		return Execution{}, Task{}, ErrTaskHasPendingInteraction
	}
	var taskStatus string
	var taskVersion int64
	var taskPayload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2 FOR UPDATE`, workflowID, taskID).Scan(&taskStatus, &taskVersion, &taskPayload)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Execution{}, Task{}, err
	}
	if taskVersion != expectedTaskVersion {
		return Execution{}, Task{}, ErrTaskVersionConflict
	}
	if TaskStatus(taskStatus) != TaskPending && TaskStatus(taskStatus) != TaskInProgress {
		return Execution{}, Task{}, fmt.Errorf("%w: cannot create an execution for task in %s", ErrInvalidStateTransition, taskStatus)
	}
	var hasActiveExecution bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2 AND status IN ('created','starting','start_unknown','running','suspended'))`, workflowID, taskID).Scan(&hasActiveExecution); err != nil {
		return Execution{}, Task{}, err
	}
	if hasActiveExecution {
		return Execution{}, Task{}, ErrActiveExecutionExists
	}
	var task Task
	if err := json.Unmarshal(taskPayload, &task); err != nil {
		return Execution{}, Task{}, err
	}
	var sequence int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence),0)+1 FROM workflow_executions WHERE workflow_id=$1 AND task_id=$2`, workflowID, taskID).Scan(&sequence); err != nil {
		return Execution{}, Task{}, err
	}
	now := time.Now().UTC()
	execution.TaskID = taskID
	execution.WorkflowID = workflowID
	execution.Sequence = sequence
	execution.PlanRevision = planRevision
	execution.Status = ExecutionCreated
	execution.Version = 1
	if execution.RuntimeHandle.ExecutionID == "" {
		execution.RuntimeHandle.ExecutionID = execution.ID
	}
	if execution.RuntimeHandle.RuntimeID == "" {
		execution.RuntimeHandle.RuntimeID = execution.RuntimeID
	}
	if execution.RuntimeID == "" {
		execution.RuntimeID = execution.RuntimeHandle.RuntimeID
	}
	if execution.CreatedAt.IsZero() {
		execution.CreatedAt = now
	}
	task.Status = TaskInProgress
	task.CurrentExecutionID = execution.ID
	task.Version = taskVersion + 1
	task.UpdatedAt = now
	executionJSON, err := json.Marshal(execution)
	if err != nil {
		return Execution{}, Task{}, err
	}
	taskJSON, err := json.Marshal(task)
	if err != nil {
		return Execution{}, Task{}, err
	}
	runtimeHandleJSON, err := json.Marshal(execution.RuntimeHandle)
	if err != nil {
		return Execution{}, Task{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_executions (id,workflow_id,task_id,sequence,status,runtime_id,runtime_handle_json,version,payload_json,created_at) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9::jsonb,$10)`, execution.ID, workflowID, taskID, sequence, string(ExecutionCreated), execution.RuntimeID, string(runtimeHandleJSON), execution.Version, string(executionJSON), execution.CreatedAt); err != nil {
		return Execution{}, Task{}, fmt.Errorf("workflow: create execution: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_tasks SET status=$1,current_execution_id=$2,version=$3,updated_at=$4,payload_json=$5::jsonb WHERE workflow_id=$6 AND id=$7 AND version=$8`, string(TaskInProgress), execution.ID, task.Version, now, string(taskJSON), workflowID, taskID, expectedTaskVersion)
	if err != nil {
		return Execution{}, Task{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Execution{}, Task{}, err
	}
	if count != 1 {
		return Execution{}, Task{}, ErrTaskVersionConflict
	}
	data, err := json.Marshal(map[string]any{"sequence": sequence, "status": ExecutionCreated})
	if err != nil {
		return Execution{}, Task{}, err
	}
	if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID, Type: EventExecutionCreated, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: execution.ID, CausationID: causationID, PlanRevision: planRevision, OccurredAt: now, Data: data}); err != nil {
		return Execution{}, Task{}, err
	}
	if TaskStatus(taskStatus) == TaskPending {
		taskData, err := statusEventData(string(TaskPending), string(TaskInProgress), task.Version)
		if err != nil {
			return Execution{}, Task{}, err
		}
		if err := appendWorkflowEventTx(ctx, tx, workflowID, WorkflowEvent{ID: eventID + ":task-started", Type: EventTaskStarted, FeatureID: featureID, WorkflowID: workflowID, TaskID: taskID, ExecutionID: execution.ID, CausationID: causationID, PlanRevision: planRevision, OccurredAt: now, Data: taskData}); err != nil {
			return Execution{}, Task{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return Execution{}, Task{}, fmt.Errorf("workflow: commit execution creation: %w", err)
	}
	return execution, task, nil
}
