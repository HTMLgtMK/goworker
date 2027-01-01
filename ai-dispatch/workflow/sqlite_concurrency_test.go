package workflow

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// Cross-connection tests simulate two independent processes sharing one SQLite
// file: each pool is its own connection with its own BEGIN IMMEDIATE, so file
// locking must provide the exclusivity that PostgreSQL row locks used to.

func newSQLiteStoreAtPath(t *testing.T, path string) *SQLiteUnitOfWork {
	t.Helper()
	db, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewSQLiteUnitOfWork(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return store
}

func seedActiveExecutionWorkflow(t *testing.T, ctx context.Context, store *SQLiteUnitOfWork) {
	t.Helper()
	feature := Feature{ID: "feature-rec", Status: FeatureAccepted}
	plan := WorkflowPlan{Tasks: []TaskSpec{{ID: "task-a"}}, CompletionPolicy: CompletionPolicy{RequiredTaskIDs: []string{"task-a"}}}
	workflow := Workflow{ID: "wf-rec", FeatureID: feature.ID, Status: WorkflowCreated, CurrentPlanRevision: 1}
	if err := store.CreateWorkflow(ctx, feature, workflow, plan); err != nil {
		t.Fatalf("create workflow: %v", err)
	}
	wf, err := store.GetWorkflow(ctx, "wf-rec")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.TransitionWorkflowStatus(ctx, "wf-rec", wf.Version, WorkflowActive, "wf-start", ""); err != nil {
		t.Fatalf("activate workflow: %v", err)
	}
	created, _, err := store.CreateExecution(ctx, "wf-rec", "task-a", 1, Execution{ID: "exec-rec", RuntimeID: "runtime-1"}, "exec-create", "")
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	starting, err := store.TransitionExecutionStatus(ctx, "wf-rec", "task-a", "exec-rec", created.Version, ExecutionStarting, "exec-starting", "")
	if err != nil {
		t.Fatalf("starting execution: %v", err)
	}
	if _, err := store.TransitionExecutionStatus(ctx, "wf-rec", "task-a", "exec-rec", starting.Version, ExecutionRunning, "exec-start", ""); err != nil {
		t.Fatalf("start execution: %v", err)
	}
}

func TestSQLiteCrossConnectionOutboxClaimsAreExclusive(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	store := newSQLiteStoreAtPath(t, path)
	seedActiveExecutionWorkflow(t, ctx, store)
	second := newSQLiteStoreAtPath(t, path)

	var pending int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM workflow_outbox WHERE status='pending'`).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending == 0 {
		t.Fatal("seeded workflow must produce pending outbox records")
	}

	first, err := store.ClaimOutbox(ctx, "worker-1", 100, 30*time.Second)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	secondBatch, err := second.ClaimOutbox(ctx, "worker-2", 100, 30*time.Second)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(first)+len(secondBatch) != pending {
		t.Fatalf("expected every pending event to be claimed exactly once, got %d + %d of %d", len(first), len(secondBatch), pending)
	}
	for _, event := range first {
		for _, other := range secondBatch {
			if event.ID == other.ID {
				t.Fatalf("event %s claimed by both workers", event.ID)
			}
		}
	}
}

func TestSQLiteCrossConnectionRecoveryLeaseIsExclusive(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	store := newSQLiteStoreAtPath(t, path)
	seedActiveExecutionWorkflow(t, ctx, store)
	second := newSQLiteStoreAtPath(t, path)

	first, err := store.ClaimRecoverableExecutions(ctx, "worker-1", 10, time.Minute)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if len(first) != 1 {
		t.Fatalf("expected one recoverable execution, got %d", len(first))
	}
	secondBatch, err := second.ClaimRecoverableExecutions(ctx, "worker-2", 10, time.Minute)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(secondBatch) != 0 {
		t.Fatalf("held recovery lease must exclude the second worker, got %d", len(secondBatch))
	}
	if err := store.ReleaseRecoveryClaim(ctx, "worker-1", first[0].ID); err != nil {
		t.Fatalf("release claim: %v", err)
	}
	// Recovery fairness (schema v9): a claimed execution backs off before the
	// next inspection even after its lease is released, so fixed-size recovery
	// batches make progress instead of hammering one stuck execution.
	immediatelyAfter, err := second.ClaimRecoverableExecutions(ctx, "worker-2", 10, time.Minute)
	if err != nil {
		t.Fatalf("claim after release: %v", err)
	}
	if len(immediatelyAfter) != 0 {
		t.Fatalf("recovery backoff must delay the next claim, got %d", len(immediatelyAfter))
	}
	if _, err := store.db.ExecContext(ctx, `UPDATE workflow_executions SET recovery_next_at=NULL WHERE id='exec-rec'`); err != nil {
		t.Fatalf("clear recovery backoff: %v", err)
	}
	afterRelease, err := second.ClaimRecoverableExecutions(ctx, "worker-2", 10, time.Minute)
	if err != nil {
		t.Fatalf("claim after backoff: %v", err)
	}
	if len(afterRelease) != 1 {
		t.Fatalf("released execution must be claimable again, got %d", len(afterRelease))
	}
}

func TestSQLiteCrossConnectionWorkflowVersionConflict(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workflow.db")
	store := newSQLiteStoreAtPath(t, path)
	seedActiveExecutionWorkflow(t, ctx, store)
	second := newSQLiteStoreAtPath(t, path)

	wf, err := store.GetWorkflow(ctx, "wf-rec")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.TransitionWorkflowStatus(ctx, "wf-rec", wf.Version, WorkflowWaiting, "wf-wait-1", ""); err != nil {
		t.Fatalf("first transition: %v", err)
	}
	if _, err := second.TransitionWorkflowStatus(ctx, "wf-rec", wf.Version, WorkflowWaiting, "wf-wait-2", ""); !errors.Is(err, ErrWorkflowVersionConflict) {
		t.Fatalf("expected ErrWorkflowVersionConflict on stale version, got %v", err)
	}
}

func TestSQLiteTransactionRollbackDropsEventsAndOutbox(t *testing.T) {
	ctx := t.Context()
	store := newTestSQLiteStore(t)
	seedActiveExecutionWorkflow(t, ctx, store)

	eventsBefore, err := store.EventsAfter(ctx, "wf-rec", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	wfBefore, err := store.GetWorkflow(ctx, "wf-rec")
	if err != nil {
		t.Fatal(err)
	}

	// Append an event then fail the callback: the whole transaction must roll
	// back, including the event, its outbox record and the sequence bump.
	err = store.WithinWorkflowTransaction(ctx, "wf-rec", func(tx WorkflowTx) error {
		if err := tx.AppendWorkflowEvents(ctx, WorkflowEvent{ID: "rolled-back-event", Type: EventTaskProgress, WorkflowID: "wf-rec", Data: []byte("{}")}); err != nil {
			t.Fatalf("append inside transaction: %v", err)
		}
		return context.Canceled
	})
	if err == nil {
		t.Fatal("expected callback error to abort the transaction")
	}
	eventsAfter, err := store.EventsAfter(ctx, "wf-rec", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(eventsAfter) != len(eventsBefore) {
		t.Fatalf("rolled-back event must not persist: before=%d after=%d", len(eventsBefore), len(eventsAfter))
	}
	wfAfter, err := store.GetWorkflow(ctx, "wf-rec")
	if err != nil {
		t.Fatal(err)
	}
	if wfAfter.Version != wfBefore.Version {
		t.Fatalf("workflow version must be unchanged after rollback: %+v vs %+v", wfAfter, wfBefore)
	}
}
