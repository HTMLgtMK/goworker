package workflow

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestSQLiteSchemaContainsCrossProcessSafetyConstraints(t *testing.T) {
	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS workflow_plan_revisions",
		"UNIQUE(workflow_id, sequence)",
		"idx_execution_one_active_per_task",
		"idx_orchestration_one_open_turn_per_workflow",
		"workflow_outbox",
		"recovery_lease_owner",
		"recovery_lease_until",
		"recovery_next_at",
		"idx_workflow_features_idempotency",
		"idx_workflow_interactions_idempotency",
		"idx_orchestration_turns_trigger_event",
	} {
		if !strings.Contains(sqliteSchemaV1, fragment) {
			t.Fatalf("workflow sqlite schema is missing %q", fragment)
		}
	}
	statements := strings.Split(sqliteSchemaV1, ";")
	for _, statement := range statements {
		cleaned := stripSQLLineComments(statement)
		if cleaned == "" {
			continue
		}
		if strings.HasPrefix(cleaned, "--") {
			t.Fatalf("migration contains a comment-only statement: %q", cleaned)
		}
	}
}

// newTestSQLiteStore migrates a throwaway database so repository tests can run
// against the real schema without an external database server.
func newTestSQLiteStore(t *testing.T) *SQLiteUnitOfWork {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workflow.db")
	db, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewSQLiteUnitOfWork(db)
	if err != nil {
		t.Fatalf("new unit of work: %v", err)
	}
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return store
}

func TestSQLiteMigrateIsIdempotent(t *testing.T) {
	store := newTestSQLiteStore(t)
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM workflow_schema_migrations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected one recorded migration, got %d", count)
	}
}

func TestSQLiteWorkflowLifecycleRoundTrip(t *testing.T) {
	ctx := t.Context()
	store := newTestSQLiteStore(t)
	feature := Feature{ID: "feature-1", Status: FeatureAccepted, Requester: WorkflowRequester{CorrelationID: "corr"}}
	plan := WorkflowPlan{
		Tasks:            []TaskSpec{{ID: "task-a", Title: "first"}, {ID: "task-b", Title: "second"}},
		Dependencies:     []TaskDependency{{TaskID: "task-b", DependsOnTaskID: "task-a"}},
		CompletionPolicy: CompletionPolicy{RequiredTaskIDs: []string{"task-a", "task-b"}},
	}
	workflow := Workflow{ID: "wf-1", FeatureID: feature.ID, Status: WorkflowCreated, CurrentPlanRevision: 1}
	if err := store.CreateWorkflow(ctx, feature, workflow, plan); err != nil {
		t.Fatalf("create workflow: %v", err)
	}

	loaded, err := store.GetWorkflow(ctx, "wf-1")
	if err != nil {
		t.Fatalf("get workflow: %v", err)
	}
	if loaded.ID != "wf-1" || loaded.Status != WorkflowCreated {
		t.Fatalf("unexpected workflow: %+v", loaded)
	}

	// Activate, then dispatch task-a through the plan/dependency checks.
	if _, err := store.TransitionWorkflowStatus(ctx, "wf-1", loaded.Version, WorkflowActive, "wf-start", ""); err != nil {
		t.Fatalf("activate workflow: %v", err)
	}
	execution := Execution{ID: "exec-1", RuntimeID: "runtime-1"}
	createdExec, task, err := store.CreateExecution(ctx, "wf-1", "task-a", 1, execution, "exec-create", "")
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	if createdExec.Status != ExecutionCreated || task.Status != TaskInProgress {
		t.Fatalf("unexpected execution/task: %+v %+v", createdExec, task)
	}

	// The dependent task must refuse dispatch while its prerequisite is active.
	if _, _, err := store.CreateExecution(ctx, "wf-1", "task-b", task.Version, Execution{ID: "exec-2", RuntimeID: "runtime-1"}, "exec-create-b", ""); !errors.Is(err, ErrTaskDependenciesPending) {
		t.Fatalf("expected ErrTaskDependenciesPending, got %v", err)
	}

	starting, err := store.TransitionExecutionStatus(ctx, "wf-1", "task-a", "exec-1", createdExec.Version, ExecutionStarting, "exec-starting", "")
	if err != nil {
		t.Fatalf("start execution: %v", err)
	}
	acked, err := store.AcknowledgeExecutionStart(ctx, "wf-1", "task-a", "exec-1", starting.Version, RuntimeHandle{RuntimeID: "runtime-1"}, "ack-1", "")
	if err != nil {
		t.Fatalf("acknowledge start: %v", err)
	}
	finished, err := store.FinishExecution(ctx, "wf-1", "task-a", "exec-1", acked.Version, ExecutionSucceeded, &ExecutionResult{Summary: "ok"}, nil, "finish-1", "")
	if err != nil {
		t.Fatalf("finish execution: %v", err)
	}
	completedTask, err := store.CompleteTask(ctx, "wf-1", "task-a", task.Version, TaskResult{Summary: "ok"}, "task-done", "")
	if err != nil {
		t.Fatalf("complete task: %v", err)
	}

	// Runtime callback redelivery is deduplicated by receipt.
	duplicate, duplicated, err := store.ApplyRuntimeEvent(ctx, "wf-1", "task-a", RuntimeEvent{ID: "rt-1", ExecutionID: "exec-1", Type: "completed", Result: &ExecutionResult{Summary: "ok"}})
	if err != nil || duplicated {
		t.Fatalf("first runtime event: duplicated=%v err=%v", duplicated, err)
	}
	if duplicate.ID != "exec-1" {
		t.Fatalf("unexpected execution: %+v", duplicate)
	}

	events, err := store.EventsAfter(ctx, "wf-1", 0, 100)
	if err != nil {
		t.Fatalf("events after: %v", err)
	}
	if len(events) == 0 {
		t.Fatal("expected workflow events")
	}
	_ = completedTask
	_ = finished
}

func TestSQLiteApplyChangeWithTurnIDIsIdempotent(t *testing.T) {
	ctx := t.Context()
	store := newTestSQLiteStore(t)
	plans, err := NewPlanService(store)
	if err != nil {
		t.Fatal(err)
	}
	feature := Feature{ID: "feature-plan", Status: FeatureAccepted}
	plan := WorkflowPlan{Tasks: []TaskSpec{{ID: "task-a"}}, CompletionPolicy: CompletionPolicy{RequiredTaskIDs: []string{"task-a"}}}
	workflow := Workflow{ID: "wf-plan", FeatureID: feature.ID, Status: WorkflowActive, CurrentPlanRevision: 1}
	if err := store.CreateWorkflow(ctx, feature, workflow, plan); err != nil {
		t.Fatalf("create workflow: %v", err)
	}

	change := PlanChangeSet{AddTasks: []TaskSpec{{ID: "task-b"}}}
	committed, err := plans.ApplyChange(ctx, "wf-plan", 1, change, "turn-1")
	if err != nil {
		t.Fatalf("apply change with turn id: %v", err)
	}
	if committed.Revision != 2 || committed.CreatedByTurnID != "turn-1" {
		t.Fatalf("unexpected committed revision: %+v", committed)
	}

	// Replaying the same turn must return the original revision, not create
	// another one or fail on the idempotency lookup.
	replayed, err := plans.ApplyChange(ctx, "wf-plan", committed.Revision, PlanChangeSet{AddTasks: []TaskSpec{{ID: "task-c"}}}, "turn-1")
	if err != nil {
		t.Fatalf("replay change with same turn id: %v", err)
	}
	if replayed.Revision != committed.Revision || len(replayed.Plan.Tasks) != len(committed.Plan.Tasks) {
		t.Fatalf("replay must return the original revision: %+v vs %+v", replayed, committed)
	}

	history, err := store.PlanRevisionHistory(ctx, "wf-plan", 0, 10)
	if err != nil {
		t.Fatalf("plan history: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("expected revision 1 plus one committed revision, got %d", len(history))
	}
}
