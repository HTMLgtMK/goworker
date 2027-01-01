package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// CreateOrchestrationTurn records one pending decision turn. A Workflow may
// have at most one pending/running turn; stale observations must be rebuilt.
func (u *SQLiteUnitOfWork) CreateOrchestrationTurn(ctx context.Context, turn OrchestrationTurn) error {
	if turn.ID == "" || turn.WorkflowID == "" {
		return errors.New("workflow: orchestration turn id and workflow id are required")
	}
	if turn.Status != "" && turn.Status != OrchestrationTurnPending {
		return errors.New("workflow: new orchestration turn must be pending")
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var currentVersion, currentRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT version,current_plan_revision FROM workflows WHERE id=$1`, turn.WorkflowID).Scan(&currentVersion, &currentRevision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrWorkflowNotFound
		}
		return err
	}
	if turn.ObservedVersion != currentVersion || turn.ObservedPlanRevision != currentRevision {
		return ErrOrchestrationSnapshotStale
	}
	currentTasks, err := loadPlannedTaskVersionsTx(ctx, tx, turn.WorkflowID, currentRevision)
	if err != nil {
		return err
	}
	if !sameVersions(turn.ObservedTaskVersions, currentTasks) {
		return ErrOrchestrationSnapshotStale
	}
	currentExecutions, err := loadExecutionVersionsTx(ctx, tx, turn.WorkflowID)
	if err != nil {
		return err
	}
	if !sameVersions(turn.ObservedExecutionVersions, currentExecutions) {
		return ErrOrchestrationSnapshotStale
	}
	if turn.TriggerEventID != "" {
		var existingTurnID string
		err := tx.QueryRowContext(ctx, `SELECT id FROM workflow_orchestration_turns WHERE workflow_id=$1 AND trigger_event_id=$2`, turn.WorkflowID, turn.TriggerEventID).Scan(&existingTurnID)
		if err == nil {
			if commitErr := tx.Commit(); commitErr != nil {
				return commitErr
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_events WHERE workflow_id=$1 AND id=$2)`, turn.WorkflowID, turn.TriggerEventID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return ErrWorkflowEventNotFound
		}
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_orchestration_turns WHERE workflow_id=$1 AND status IN ('pending','running'))`, turn.WorkflowID).Scan(&active); err != nil {
		return err
	}
	if active {
		return ErrOrchestrationTurnActive
	}
	if turn.CreatedAt.IsZero() {
		turn.CreatedAt = time.Now().UTC()
	}
	turn.Status = OrchestrationTurnPending
	turn.StartedAt = nil
	turn.FinishedAt = nil
	turn.Decision = nil
	turn.Failure = nil
	payload, err := json.Marshal(turn)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_orchestration_turns (id,workflow_id,trigger_event_id,status,observed_version,observed_plan_revision,payload_json,created_at) VALUES ($1,$2,$3,'pending',$4,$5,$6,$7)`, turn.ID, turn.WorkflowID, nullIfEmpty(turn.TriggerEventID), turn.ObservedVersion, turn.ObservedPlanRevision, string(payload), sqliteMillis(turn.CreatedAt))
	if err != nil {
		return fmt.Errorf("workflow: create orchestration turn: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("workflow: commit orchestration turn: %w", err)
	}
	return nil
}

// ClaimOrchestrationTurns leases pending or abandoned turns across daemon
// workers. Expired running turns are reclaimed with the same durable Turn ID.
func (u *SQLiteUnitOfWork) ClaimOrchestrationTurns(ctx context.Context, workerID string, limit int, lease time.Duration) ([]OrchestrationTurn, error) {
	if workerID == "" {
		return nil, errors.New("workflow: orchestration worker id is required")
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC()
	rows, err := tx.QueryContext(ctx, `SELECT id,payload_json FROM workflow_orchestration_turns WHERE status='pending' OR (status='running' AND lease_until<$1) ORDER BY created_at ASC LIMIT $2`, sqliteMillis(now), limit)
	if err != nil {
		return nil, fmt.Errorf("workflow: claim orchestration turns: %w", err)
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
	turns := make([]OrchestrationTurn, 0, len(items))
	for _, item := range items {
		var turn OrchestrationTurn
		if err := json.Unmarshal(item.payload, &turn); err != nil {
			return nil, err
		}
		turn.Status = OrchestrationTurnRunning
		turn.StartedAt = &now
		payload, err := json.Marshal(turn)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_orchestration_turns SET status='running',started_at=$1,lease_owner=$2,lease_until=$3,attempts=attempts+1,payload_json=$4 WHERE id=$5`, sqliteMillis(now), workerID, leaseUntil, string(payload), item.id); err != nil {
			return nil, err
		}
		turns = append(turns, turn)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return turns, nil
}

// CompleteOrchestrationTurn records the decision (or failure) and releases the
// worker lease. A stale worker cannot complete a turn after another worker has
// reclaimed its expired lease.
func (u *SQLiteUnitOfWork) CompleteOrchestrationTurn(ctx context.Context, workerID, turnID string, decision *OrchestrationDecision, failure *Failure) (OrchestrationTurn, error) {
	if workerID == "" || turnID == "" {
		return OrchestrationTurn{}, errors.New("workflow: worker id and turn id are required")
	}
	if failure == nil && decision == nil {
		return OrchestrationTurn{}, errors.New("workflow: completed turn requires a decision")
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return OrchestrationTurn{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var workflowID string
	if err := tx.QueryRowContext(ctx, `SELECT workflow_id FROM workflow_orchestration_turns WHERE id=$1`, turnID).Scan(&workflowID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return OrchestrationTurn{}, ErrOrchestrationTurnNotFound
		}
		return OrchestrationTurn{}, err
	}
	var currentWorkflowVersion, currentPlanRevision int64
	if err := tx.QueryRowContext(ctx, `SELECT version,current_plan_revision FROM workflows WHERE id=$1`, workflowID).Scan(&currentWorkflowVersion, &currentPlanRevision); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return OrchestrationTurn{}, ErrWorkflowNotFound
		}
		return OrchestrationTurn{}, err
	}
	var status, leaseOwner string
	var payload []byte
	var leaseUntil sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT status,lease_owner,payload_json,lease_until FROM workflow_orchestration_turns WHERE id=$1 AND workflow_id=$2`, turnID, workflowID).Scan(&status, &leaseOwner, &payload, &leaseUntil)
	if err != nil {
		return OrchestrationTurn{}, err
	}
	now := time.Now().UTC()
	if status != string(OrchestrationTurnRunning) || leaseOwner != workerID || !leaseUntil.Valid || leaseUntil.Int64 <= sqliteMillis(now) {
		return OrchestrationTurn{}, ErrOrchestrationTurnLeaseLost
	}
	var turn OrchestrationTurn
	if err := json.Unmarshal(payload, &turn); err != nil {
		return OrchestrationTurn{}, err
	}
	currentTaskVersions, err := loadPlannedTaskVersionsTx(ctx, tx, workflowID, currentPlanRevision)
	if err != nil {
		return OrchestrationTurn{}, err
	}
	currentExecutionVersions, err := loadExecutionVersionsTx(ctx, tx, workflowID)
	if err != nil {
		return OrchestrationTurn{}, err
	}
	stale := turn.ObservedVersion != currentWorkflowVersion || turn.ObservedPlanRevision != currentPlanRevision || !sameVersions(turn.ObservedTaskVersions, currentTaskVersions) || !sameVersions(turn.ObservedExecutionVersions, currentExecutionVersions)
	if stale {
		turn.Status = OrchestrationTurnStale
		turn.Failure = &Failure{Class: "orchestration", Code: "stale_snapshot", Message: "workflow state changed while orchestration decision was running"}
		turn.FinishedAt = &now
		updated, marshalErr := json.Marshal(turn)
		if marshalErr != nil {
			return OrchestrationTurn{}, marshalErr
		}
		result, updateErr := tx.ExecContext(ctx, `UPDATE workflow_orchestration_turns SET status='stale',error=$1,payload_json=$2,finished_at=$3,lease_owner=NULL,lease_until=NULL WHERE id=$4 AND lease_owner=$5 AND lease_until>$6`, turn.Failure.Message, string(updated), sqliteMillis(now), turnID, workerID, sqliteMillis(now))
		if updateErr != nil {
			return OrchestrationTurn{}, updateErr
		}
		n, rowsErr := result.RowsAffected()
		if rowsErr != nil {
			return OrchestrationTurn{}, rowsErr
		}
		if n != 1 {
			return OrchestrationTurn{}, ErrOrchestrationTurnLeaseLost
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return OrchestrationTurn{}, commitErr
		}
		return turn, ErrOrchestrationSnapshotStale
	}
	if failure != nil {
		turn.Status = OrchestrationTurnFailed
		turn.Failure = failure
		turn.Decision = nil
	} else {
		turn.Status = OrchestrationTurnCompleted
		turn.Decision = decision
		turn.Failure = nil
	}
	turn.FinishedAt = &now
	updated, err := json.Marshal(turn)
	if err != nil {
		return OrchestrationTurn{}, err
	}
	decisionJSON := []byte("null")
	if decision != nil {
		decisionJSON, err = json.Marshal(decision)
		if err != nil {
			return OrchestrationTurn{}, err
		}
	}
	var failureMessage any
	if failure != nil {
		failureMessage = failure.Message
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_orchestration_turns SET status=$1,decision_json=$2,error=$3,payload_json=$4,finished_at=$5,lease_owner=NULL,lease_until=NULL WHERE id=$6 AND lease_owner=$7 AND lease_until>$8`, string(turn.Status), string(decisionJSON), failureMessage, string(updated), sqliteMillis(now), turnID, workerID, sqliteMillis(now))
	if err != nil {
		return OrchestrationTurn{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return OrchestrationTurn{}, err
	}
	if count != 1 {
		return OrchestrationTurn{}, ErrOrchestrationTurnLeaseLost
	}
	if decision != nil {
		for _, action := range decision.Actions {
			if action.Type == ActionWait {
				continue
			}
			actionJSON, err := json.Marshal(action)
			if err != nil {
				return OrchestrationTurn{}, err
			}
			queueID := turnID + ":" + action.ID
			if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_action_queue (action_id,workflow_id,turn_id,action_json,status,available_at,created_at) VALUES ($1,$2,$3,$4,'pending',$5,$5) ON CONFLICT(action_id) DO NOTHING`, queueID, workflowID, turnID, string(actionJSON), sqliteMillis(now)); err != nil {
				return OrchestrationTurn{}, fmt.Errorf("workflow: enqueue action %s: %w", action.ID, err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return OrchestrationTurn{}, err
	}
	return turn, nil
}

// loadPlannedTaskVersionsTx mirrors LoadOrchestrationInput, which exposes
// only Tasks in the current immutable plan. Removed Task rows remain in the
// database for history and must not make every new Turn appear stale.
func loadPlannedTaskVersionsTx(ctx context.Context, tx *sql.Tx, workflowID string, planRevision int64) (map[string]int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT task.id,task.version
		FROM workflow_tasks task
		JOIN workflow_plan_revisions revision
		  ON revision.workflow_id=task.workflow_id AND revision.revision=$2
		JOIN json_each(json_extract(revision.plan_json,'$.tasks')) planned
		  ON json_extract(planned.value,'$.id')=task.id
		WHERE task.workflow_id=$1
		ORDER BY task.id`, workflowID, planRevision)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := make(map[string]int64)
	for rows.Next() {
		var id string
		var version int64
		if err := rows.Scan(&id, &version); err != nil {
			return nil, err
		}
		versions[id] = version
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return versions, nil
}

func sameVersions(expected, actual map[string]int64) bool {
	if len(expected) != len(actual) {
		return false
	}
	for id, version := range expected {
		if actual[id] != version {
			return false
		}
	}
	return true
}

func nullIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

var _ WorkflowOrchestrationRepository = (*SQLiteUnitOfWork)(nil)

// ClaimWorkflowActions leases persisted actions so daemon workers can execute
// independent actions without double delivery.
func (u *SQLiteUnitOfWork) ClaimWorkflowActions(ctx context.Context, workerID string, limit int, lease time.Duration) ([]QueuedWorkflowAction, error) {
	if workerID == "" {
		return nil, errors.New("workflow: action worker id is required")
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now()
	rows, err := tx.QueryContext(ctx, `SELECT action_id,workflow_id,turn_id,action_json,attempts FROM workflow_action_queue WHERE (status='pending' AND available_at<=$1) OR (status='running' AND lease_until<$1) ORDER BY created_at ASC LIMIT $2`, sqliteMillis(now), limit)
	if err != nil {
		return nil, err
	}
	type row struct {
		id, workflow, turn string
		payload            []byte
		attempts           int
	}
	var found []row
	for rows.Next() {
		var v row
		if err := rows.Scan(&v.id, &v.workflow, &v.turn, &v.payload, &v.attempts); err != nil {
			rows.Close()
			return nil, err
		}
		found = append(found, v)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	leaseUntil := sqliteMillis(now.Add(lease))
	result := make([]QueuedWorkflowAction, 0, len(found))
	for _, v := range found {
		var action WorkflowAction
		if err := json.Unmarshal(v.payload, &action); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_action_queue SET status='running',lease_owner=$1,lease_until=$2,attempts=attempts+1 WHERE action_id=$3`, workerID, leaseUntil, v.id); err != nil {
			return nil, err
		}
		result = append(result, QueuedWorkflowAction{QueueID: v.id, WorkflowID: v.workflow, TurnID: v.turn, Action: action, Attempts: v.attempts + 1})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return result, nil
}

func (u *SQLiteUnitOfWork) RenewWorkflowActionLease(ctx context.Context, workerID, actionID string, lease time.Duration) error {
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_action_queue SET lease_until=$1 WHERE action_id=$2 AND status='running' AND lease_owner=$3 AND lease_until>$4`, sqliteMillis(now.Add(lease)), actionID, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrActionLeaseLost
	}
	return nil
}

func (u *SQLiteUnitOfWork) CompleteWorkflowAction(ctx context.Context, workerID, actionID string) error {
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_action_queue SET status='completed',completed_at=$1,lease_owner=NULL,lease_until=NULL WHERE action_id=$2 AND status='running' AND lease_owner=$3 AND lease_until>$4`, sqliteMillis(now), actionID, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrActionLeaseLost
	}
	return nil
}

func (u *SQLiteUnitOfWork) ReleaseWorkflowAction(ctx context.Context, workerID, actionID string, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_action_queue SET status=CASE WHEN attempts>=20 THEN 'failed' ELSE 'pending' END,last_error=CASE WHEN attempts>=20 THEN 'retry limit exceeded' ELSE last_error END,available_at=$1,lease_owner=NULL,lease_until=NULL WHERE action_id=$2 AND status='running' AND lease_owner=$3 AND lease_until>$4`, sqliteMillis(now.Add(delay)), actionID, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrActionLeaseLost
	}
	var attempts int
	if err := u.db.QueryRowContext(ctx, `SELECT attempts FROM workflow_action_queue WHERE action_id=$1`, actionID).Scan(&attempts); err != nil {
		return err
	}
	if attempts >= 20 {
		return ErrActionDeadLettered
	}
	return nil
}

var _ WorkflowActionQueueRepository = (*SQLiteUnitOfWork)(nil)

func (u *SQLiteUnitOfWork) RenewOrchestrationTurnLease(ctx context.Context, workerID, turnID string, lease time.Duration) error {
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_orchestration_turns SET lease_until=$1 WHERE id=$2 AND status='running' AND lease_owner=$3 AND lease_until>$4`, sqliteMillis(now.Add(lease)), turnID, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrOrchestrationTurnLeaseLost
	}
	return nil
}

func loadExecutionVersionsTx(ctx context.Context, tx *sql.Tx, workflowID string) (map[string]int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,version FROM workflow_executions WHERE workflow_id=$1 ORDER BY id`, workflowID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := make(map[string]int64)
	for rows.Next() {
		var id string
		var version int64
		if err := rows.Scan(&id, &version); err != nil {
			return nil, err
		}
		versions[id] = version
	}
	return versions, rows.Err()
}
