package workflow

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// SQLiteUnitOfWork implements the Workflow transaction boundary on SQLite.
// The single-instance daemon is the only writer (memory profile flock already
// enforces one daemon), so the store relies on one connection plus
// BEGIN IMMEDIATE instead of PostgreSQL row locks and serializable retries.
//
// Timestamps are INTEGER unix milliseconds; every lease/deadline comparison is
// plain integer arithmetic computed in Go — SQLite string time comparison is
// not trustworthy and clock_timestamp() does not exist here.

//go:embed migrations/sqlite/001_workflow.sql
var sqliteSchemaV1 string

const sqliteDriverName = "sqlite"

// OpenSQLite opens the workflow store database with the pragmas the engine
// relies on: WAL journaling, foreign keys, a busy timeout, and immediate
// transactions. synchronous(FULL) keeps the durable-execution promise: WAL+
// NORMAL can roll back committed transactions after an OS crash or power loss,
// which would silently erase an ExecutionStart acknowledged to a Runtime.
// The pool is capped at one connection so all reads and writes serialize on
// the single SQLite writer.
func OpenSQLite(path string) (*sql.DB, error) {
	if path == "" {
		return nil, errors.New("workflow: sqlite database path is required")
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("workflow: create database directory: %w", err)
		}
	}
	dsn := fmt.Sprintf("file:%s?%s", path, url.Values{
		"_txlock": []string{"immediate"},
		"_pragma": []string{"busy_timeout(5000)", "journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(1)"},
	}.Encode())
	db, err := sql.Open(sqliteDriverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("workflow: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

type SQLiteUnitOfWork struct {
	db *sql.DB
}

func NewSQLiteUnitOfWork(db *sql.DB) (*SQLiteUnitOfWork, error) {
	if db == nil {
		return nil, errors.New("workflow: sqlite database is required")
	}
	return &SQLiteUnitOfWork{db: db}, nil
}

func (u *SQLiteUnitOfWork) WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error {
	if workflowID == "" {
		return errors.New("workflow: workflow id is required")
	}
	if fn == nil {
		return errors.New("workflow: transaction callback is required")
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("workflow: begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var currentRevision int64
	var workflowStatus string
	if err = tx.QueryRowContext(ctx,
		`SELECT current_plan_revision,status FROM workflows WHERE id = $1`, workflowID,
	).Scan(&currentRevision, &workflowStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrWorkflowNotFound
		}
		return fmt.Errorf("workflow: load workflow: %w", err)
	}

	workflowTx := &sqliteWorkflowTx{tx: tx, workflowID: workflowID, currentRevision: currentRevision, workflowStatus: WorkflowStatus(workflowStatus)}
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

type sqliteWorkflowTx struct {
	tx               *sql.Tx
	workflowID       string
	currentRevision  int64
	workflowStatus   WorkflowStatus
	currentPlan      WorkflowPlan
	planLoaded       bool
	planRevisionDone bool
}

func (t *sqliteWorkflowTx) LoadPlanState(ctx context.Context) (PlanState, error) {
	var planJSON, changeJSON []byte
	var parentRevision int64
	var createdBy sql.NullString
	var createdAt sql.NullInt64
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
			ChangeSet: change, CreatedByTurnID: createdBy.String, CreatedAt: sqliteTime(createdAt.Int64),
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

func (t *sqliteWorkflowTx) FindPlanRevisionByCreator(ctx context.Context, creatorKey string) (PlanRevision, bool, error) {
	var revision PlanRevision
	var planJSON, changeJSON []byte
	var createdBy sql.NullString
	var createdAt int64
	err := t.tx.QueryRowContext(ctx, `
		SELECT revision, parent_revision, plan_json, change_set_json, created_by_turn_id, created_at
		FROM workflow_plan_revisions
		WHERE workflow_id=$1 AND created_by_turn_id=$2`, t.workflowID, creatorKey,
	).Scan(&revision.Revision, &revision.ParentRevision, &planJSON, &changeJSON, &createdBy, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return PlanRevision{}, false, nil
	}
	if err != nil {
		return PlanRevision{}, false, err
	}
	revision.WorkflowID = t.workflowID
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

func (t *sqliteWorkflowTx) CommitPlanRevision(ctx context.Context, expectedRevision int64, expectedTaskVersions map[string]int64, revision PlanRevision) error {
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
			WHERE workflow_id = $1 AND id = $2`, t.workflowID, taskID,
		).Scan(&actualVersion)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && actualVersion != expectedVersion) {
			return ErrTaskStateConflict
		}
		if err != nil {
			return fmt.Errorf("workflow: load task %q: %w", taskID, err)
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
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		t.workflowID, revision.Revision, expectedRevision, string(planJSON), string(changeJSON), revision.CreatedByTurnID, sqliteMillis(revision.CreatedAt))
	if err != nil {
		return fmt.Errorf("workflow: insert plan revision: %w", err)
	}
	updatedAt := time.Now().UTC()
	// The PostgreSQL store patched payload_json with jsonb_set; SQLite has no
	// jsonb_set, so read-modify-write the workflow row inside this immediate
	// transaction (the single connection makes the read/write pair atomic).
	var workflowPayload []byte
	if err := t.tx.QueryRowContext(ctx, `SELECT payload_json FROM workflows WHERE id=$1 AND current_plan_revision=$2`, t.workflowID, expectedRevision).Scan(&workflowPayload); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrPlanRevisionConflict
		}
		return fmt.Errorf("workflow: load workflow for plan revision: %w", err)
	}
	var wf Workflow
	if err := json.Unmarshal(workflowPayload, &wf); err != nil {
		return err
	}
	wf.CurrentPlanRevision = revision.Revision
	wf.Version++
	wf.UpdatedAt = updatedAt
	updatedJSON, err := json.Marshal(wf)
	if err != nil {
		return err
	}
	result, err := t.tx.ExecContext(ctx, `
		UPDATE workflows SET current_plan_revision = $1, version = version + 1, updated_at = $2, payload_json = $3
		WHERE id = $4 AND current_plan_revision = $5`, revision.Revision, sqliteMillis(updatedAt), string(updatedJSON), t.workflowID, expectedRevision)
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
		if err := t.tx.QueryRowContext(ctx, `SELECT status,version,payload_json FROM workflow_tasks WHERE workflow_id=$1 AND id=$2`, t.workflowID, spec.ID).Scan(&taskStatus, &taskVersion, &taskJSON); err != nil {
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
		if _, err := t.tx.ExecContext(ctx, `UPDATE workflow_tasks SET version=$1,updated_at=$2,payload_json=$3 WHERE workflow_id=$4 AND id=$5`, task.Version, sqliteMillis(task.UpdatedAt), string(updatedJSON), t.workflowID, spec.ID); err != nil {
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
		if _, err := t.tx.ExecContext(ctx, `INSERT INTO workflow_tasks (id,workflow_id,status,version,payload_json,created_at,updated_at) VALUES ($1,$2,$3,1,$4,$5,$5)`, task.ID, t.workflowID, string(TaskPending), string(taskJSON), sqliteMillis(task.CreatedAt)); err != nil {
			return fmt.Errorf("workflow: create task from plan %q: %w", spec.ID, err)
		}
	}
	t.currentRevision = revision.Revision
	t.planRevisionDone = true
	return nil
}

func (t *sqliteWorkflowTx) AppendWorkflowEvents(ctx context.Context, events ...WorkflowEvent) error {
	for _, event := range events {
		if err := appendWorkflowEventTx(ctx, t.tx, t.workflowID, event); err != nil {
			return err
		}
	}
	return nil
}

var _ WorkflowUnitOfWork = (*SQLiteUnitOfWork)(nil)
var _ WorkflowRepository = (*SQLiteUnitOfWork)(nil)
var _ WorkflowCommandRepository = (*SQLiteUnitOfWork)(nil)
var _ WorkflowOutboxRepository = (*SQLiteUnitOfWork)(nil)
var _ WorkflowOrchestrationRepository = (*SQLiteUnitOfWork)(nil)
var _ WorkflowActionIdempotencyRepository = (*SQLiteUnitOfWork)(nil)

// Migrate installs the Workflow schema. BEGIN IMMEDIATE plus the single
// connection pool serializes concurrent daemon startup.
func (u *SQLiteUnitOfWork) Migrate(ctx context.Context) error {
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("workflow: begin schema migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS workflow_schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)`); err != nil {
		return fmt.Errorf("workflow: create migration table: %w", err)
	}
	migrations := []struct {
		version int
		schema  string
	}{{1, sqliteSchemaV1}}
	for _, migration := range migrations {
		version, schema := migration.version, migration.schema
		var applied bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workflow_schema_migrations WHERE version = $1)`, version).Scan(&applied); err != nil {
			return fmt.Errorf("workflow: check schema version %d: %w", version, err)
		}
		if applied {
			continue
		}
		for _, statement := range strings.Split(schema, ";") {
			statement = stripSQLLineComments(statement)
			if statement == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("workflow: apply schema v%d: %w", version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_schema_migrations(version, applied_at) VALUES ($1, $2)`, version, sqliteMillis(time.Now())); err != nil {
			return fmt.Errorf("workflow: record schema v%d: %w", version, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("workflow: commit schema migration: %w", err)
	}
	return nil
}

func stripSQLLineComments(statement string) string {
	lines := strings.Split(statement, "\n")
	kept := lines[:0]
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimSpace(strings.Join(kept, "\n"))
}

// sqliteMillis encodes a timestamp as INTEGER unix milliseconds, the storage
// format of every time column in the SQLite schema.
func sqliteMillis(t time.Time) int64 { return t.UTC().UnixMilli() }

// sqliteTime decodes an INTEGER unix-millisecond timestamp column.
func sqliteTime(ms int64) time.Time { return time.UnixMilli(ms).UTC() }
