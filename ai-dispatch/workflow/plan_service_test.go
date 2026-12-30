package workflow

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

type memoryWorkflowUnitOfWork struct {
	mu     sync.Mutex
	state  PlanState
	events []WorkflowEvent
}

func (u *memoryWorkflowUnitOfWork) WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	u.mu.Lock()
	base := clonePlanState(u.state)
	baseEvents := cloneWorkflowEvents(u.events)
	u.mu.Unlock()
	if base.Current.WorkflowID != workflowID {
		return ErrWorkflowNotFound
	}
	tx := &memoryWorkflowTx{state: clonePlanState(base), events: cloneWorkflowEvents(baseEvents)}
	if err := fn(tx); err != nil {
		return err
	}

	u.mu.Lock()
	defer u.mu.Unlock()
	if u.state.Current.Revision != base.Current.Revision {
		return ErrPlanRevisionConflict
	}
	for id, oldState := range base.TaskStates {
		if current, ok := u.state.TaskStates[id]; !ok || current.Version != oldState.Version {
			return ErrTaskStateConflict
		}
	}
	u.state = tx.state
	u.events = tx.events
	return nil
}

type memoryWorkflowTx struct {
	state  PlanState
	events []WorkflowEvent
}

func (tx *memoryWorkflowTx) FindPlanRevisionByCreator(_ context.Context, creatorKey string) (PlanRevision, bool, error) {
	if tx.state.Current.CreatedByTurnID == creatorKey {
		return tx.state.Current, true, nil
	}
	return PlanRevision{}, false, nil
}

func (tx *memoryWorkflowTx) LoadPlanState(context.Context) (PlanState, error) {
	return clonePlanState(tx.state), nil
}

func (tx *memoryWorkflowTx) CommitPlanRevision(_ context.Context, expectedRevision int64, expectedTaskVersions map[string]int64, revision PlanRevision) error {
	if tx.state.Current.Revision != expectedRevision {
		return ErrPlanRevisionConflict
	}
	for id, expected := range expectedTaskVersions {
		actual, ok := tx.state.TaskStates[id]
		if !ok || actual.Version != expected {
			return ErrTaskStateConflict
		}
	}
	tx.state.Current = revision
	return nil
}

func (tx *memoryWorkflowTx) AppendWorkflowEvents(_ context.Context, events ...WorkflowEvent) error {
	for _, event := range events {
		if event.ID == "" || event.WorkflowID != tx.state.Current.WorkflowID || event.Type == "" {
			return errors.New("invalid workflow event")
		}
		for _, existing := range tx.events {
			if existing.ID == event.ID {
				return errors.New("duplicate workflow event id")
			}
		}
		event.Sequence = int64(len(tx.events) + 1)
		tx.events = append(tx.events, event)
	}
	return nil
}

func cloneWorkflowEvents(events []WorkflowEvent) []WorkflowEvent {
	out := append([]WorkflowEvent(nil), events...)
	for i := range out {
		out[i].Data = append([]byte(nil), out[i].Data...)
	}
	return out
}

func clonePlanState(state PlanState) PlanState {
	out := PlanState{Current: state.Current, TaskStates: make(map[string]TaskStateSnapshot, len(state.TaskStates))}
	out.Current.Plan = clonePlan(state.Current.Plan)
	for id, taskState := range state.TaskStates {
		out.TaskStates[id] = taskState
	}
	return out
}

func TestPlanServiceApplyChangePersistsRevisionAndEventAtomically(t *testing.T) {
	repo := &memoryWorkflowUnitOfWork{state: PlanState{
		Current:    PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
		TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 7}},
	}}
	service, err := NewPlanService(repo)
	if err != nil {
		t.Fatal(err)
	}

	next, err := service.ApplyChange(context.Background(), "wf-1", 1, PlanChangeSet{AddTasks: []TaskSpec{{ID: "b"}}}, "turn-1")
	if err != nil {
		t.Fatalf("ApplyChange: %v", err)
	}
	if next.Revision != 2 || repo.state.Current.Revision != 2 {
		t.Fatalf("revision was not persisted: next=%d current=%d", next.Revision, repo.state.Current.Revision)
	}
	if len(repo.events) != 1 || repo.events[0].Type != EventPlanRevised || repo.events[0].Sequence != 1 {
		t.Fatalf("plan revision event was not persisted: %+v", repo.events)
	}
}

func TestPlanServiceRollsBackRevisionWhenEventAppendFails(t *testing.T) {
	repo := &failingEventUnitOfWork{memoryWorkflowUnitOfWork: &memoryWorkflowUnitOfWork{state: PlanState{
		Current:    PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
		TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 1}},
	}}}
	service, _ := NewPlanService(repo)
	_, err := service.ApplyChange(context.Background(), "wf-1", 1, PlanChangeSet{AddTasks: []TaskSpec{{ID: "b"}}}, "turn-1")
	if err == nil {
		t.Fatal("expected event append failure")
	}
	if repo.state.Current.Revision != 1 || len(repo.events) != 0 {
		t.Fatalf("transaction partially committed: revision=%d events=%d", repo.state.Current.Revision, len(repo.events))
	}
}

type failingEventUnitOfWork struct{ *memoryWorkflowUnitOfWork }

func (u *failingEventUnitOfWork) WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error {
	return u.memoryWorkflowUnitOfWork.WithinWorkflowTransaction(ctx, workflowID, func(tx WorkflowTx) error {
		return fn(failingEventTx{WorkflowTx: tx})
	})
}

type failingEventTx struct{ WorkflowTx }

func (tx failingEventTx) AppendWorkflowEvents(context.Context, ...WorkflowEvent) error {
	return errors.New("simulated event store failure")
}

func TestPlanServiceRejectsStartedDependentWhenRemovingPrerequisite(t *testing.T) {
	repo := &memoryWorkflowUnitOfWork{state: PlanState{
		Current: PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{
			Tasks:        []TaskSpec{{ID: "a"}, {ID: "b"}},
			Dependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}},
		}},
		TaskStates: map[string]TaskStateSnapshot{
			"a": {Status: TaskPending, Version: 1},
			"b": {Status: TaskInProgress, Version: 2},
		},
	}}
	service, _ := NewPlanService(repo)
	_, err := service.ApplyChange(context.Background(), "wf-1", 1, PlanChangeSet{RemoveTaskIDs: []string{"a"}}, "turn-1")
	if !errors.Is(err, ErrTaskAlreadyStarted) {
		t.Fatalf("expected started dependent guard, got %v", err)
	}
}

func TestPlanServiceUsesTaskVersionCAS(t *testing.T) {
	repo := &racingWorkflowUnitOfWork{memoryWorkflowUnitOfWork: &memoryWorkflowUnitOfWork{state: PlanState{
		Current:    PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
		TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 1}},
	}}}
	service, _ := NewPlanService(repo)
	_, err := service.ApplyChange(context.Background(), "wf-1", 1, PlanChangeSet{UpdateTasks: []TaskSpec{{ID: "a", Title: "updated"}}}, "turn-2")
	if !errors.Is(err, ErrTaskStateConflict) {
		t.Fatalf("expected task state CAS conflict, got %v", err)
	}
	if repo.state.Current.Revision != 1 {
		t.Fatal("plan revision changed despite failed task-state CAS")
	}
}

type racingWorkflowUnitOfWork struct{ *memoryWorkflowUnitOfWork }

func (u *racingWorkflowUnitOfWork) WithinWorkflowTransaction(ctx context.Context, workflowID string, fn func(WorkflowTx) error) error {
	return u.memoryWorkflowUnitOfWork.WithinWorkflowTransaction(ctx, workflowID, func(tx WorkflowTx) error {
		if err := fn(tx); err != nil {
			return err
		}
		u.mu.Lock()
		u.state.TaskStates["a"] = TaskStateSnapshot{Status: TaskInProgress, Version: 2}
		u.mu.Unlock()
		return nil
	})
}

func TestWorkflowUnitOfWorkSnapshotCloneIsIndependent(t *testing.T) {
	original := PlanState{Current: PlanRevision{WorkflowID: "wf", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}, TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 1}}}
	cloned := clonePlanState(original)
	cloned.Current.Plan.Tasks[0].ID = "changed"
	if reflect.DeepEqual(original.Current.Plan, cloned.Current.Plan) {
		t.Fatal("clone unexpectedly aliases plan tasks")
	}
}

func TestPlanServiceApplyChangeIsIdempotentByCreatorKey(t *testing.T) {
	repo := &memoryWorkflowUnitOfWork{state: PlanState{
		Current:    PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
		TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 1}},
	}}
	service, err := NewPlanService(repo)
	if err != nil {
		t.Fatal(err)
	}
	change := PlanChangeSet{AddTasks: []TaskSpec{{ID: "b", Title: "B"}}}
	first, err := service.ApplyChange(context.Background(), "wf-1", 1, change, "action-key-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.ApplyChange(context.Background(), "wf-1", 1, change, "action-key-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.Revision != second.Revision || first.Revision != 2 {
		t.Fatalf("expected same committed revision, got %d and %d", first.Revision, second.Revision)
	}
	if len(repo.events) != 1 {
		t.Fatalf("expected one plan event, got %d", len(repo.events))
	}
}
