package workflow

import (
	"context"
	"errors"
	"testing"
)

type memoryPlanRepository struct {
	state PlanState
}

func (r *memoryPlanRepository) LoadPlanState(_ context.Context, workflowID string) (PlanState, error) {
	if r.state.Current.WorkflowID != workflowID {
		return PlanState{}, ErrWorkflowNotFound
	}
	return clonePlanState(r.state), nil
}

func (r *memoryPlanRepository) CommitPlanRevision(
	_ context.Context,
	workflowID string,
	expectedRevision int64,
	expectedTaskVersions map[string]int64,
	revision PlanRevision,
) error {
	if r.state.Current.WorkflowID != workflowID {
		return ErrWorkflowNotFound
	}
	if r.state.Current.Revision != expectedRevision {
		return ErrPlanRevisionConflict
	}
	for id, expectedVersion := range expectedTaskVersions {
		actual, ok := r.state.TaskStates[id]
		if !ok || actual.Version != expectedVersion {
			return ErrTaskStateConflict
		}
	}
	r.state.Current = revision
	return nil
}

func clonePlanState(state PlanState) PlanState {
	out := PlanState{Current: state.Current, TaskStates: make(map[string]TaskStateSnapshot, len(state.TaskStates))}
	out.Current.Plan = clonePlan(state.Current.Plan)
	for id, taskState := range state.TaskStates {
		out.TaskStates[id] = taskState
	}
	return out
}

func TestPlanServiceApplyChangePersistsRevision(t *testing.T) {
	repo := &memoryPlanRepository{state: PlanState{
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
}

func TestPlanServiceRejectsStartedDependentWhenRemovingPrerequisite(t *testing.T) {
	repo := &memoryPlanRepository{state: PlanState{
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
	repo := &memoryPlanRepository{state: PlanState{
		Current:    PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
		TaskStates: map[string]TaskStateSnapshot{"a": {Status: TaskPending, Version: 1}},
	}}
	service, _ := NewPlanService(repo)

	// Simulate a task transition after the consistent read but before commit.
	original := repo.state
	staleRepo := &racingPlanRepository{memoryPlanRepository: repo, afterLoad: func() {
		repo.state.TaskStates["a"] = TaskStateSnapshot{Status: TaskInProgress, Version: 2}
	}}
	service, _ = NewPlanService(staleRepo)
	_, err := service.ApplyChange(context.Background(), "wf-1", 1, PlanChangeSet{UpdateTasks: []TaskSpec{{ID: "a", Title: "updated"}}}, "turn-2")
	if !errors.Is(err, ErrTaskStateConflict) {
		t.Fatalf("expected task state CAS conflict, got %v", err)
	}
	if repo.state.Current.Revision != original.Current.Revision {
		t.Fatal("plan revision changed despite failed task-state CAS")
	}
}

type racingPlanRepository struct {
	*memoryPlanRepository
	afterLoad func()
}

func (r *racingPlanRepository) LoadPlanState(ctx context.Context, workflowID string) (PlanState, error) {
	state, err := r.memoryPlanRepository.LoadPlanState(ctx, workflowID)
	if err == nil && r.afterLoad != nil {
		r.afterLoad()
	}
	return state, err
}
