package workflow

import (
	"errors"
	"testing"
)

func TestValidatePlanRejectsCycle(t *testing.T) {
	plan := WorkflowPlan{
		Tasks:        []TaskSpec{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		Dependencies: []TaskDependency{{TaskID: "a", DependsOnTaskID: "b"}, {TaskID: "b", DependsOnTaskID: "c"}, {TaskID: "c", DependsOnTaskID: "a"}},
	}
	if err := ValidatePlan(plan); !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("expected invalid plan, got %v", err)
	}
}

func TestApplyPlanChangeCreatesRevision(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 3, Plan: WorkflowPlan{
		Tasks:        []TaskSpec{{ID: "a"}, {ID: "b"}},
		Dependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}},
	}}
	_, err := ApplyPlanChange(current, 3, PlanChangeSet{
		AddDependencies: []TaskDependency{{TaskID: "a", DependsOnTaskID: "b"}},
	}, map[string]TaskStatus{"a": TaskPending, "b": TaskPending}, "turn-1")
	if err == nil {
		t.Fatal("expected invalid dependency to fail")
	}
}

func TestApplyPlanChangeAddsTaskAndDependency(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}
	next, err := ApplyPlanChange(current, 1, PlanChangeSet{
		AddTasks:        []TaskSpec{{ID: "b"}},
		AddDependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}},
	}, map[string]TaskStatus{"a": TaskPending}, "turn-2")
	if err != nil {
		t.Fatalf("ApplyPlanChange: %v", err)
	}
	if next.Revision != 2 || next.ParentRevision != 1 || next.CreatedByTurnID != "turn-2" {
		t.Fatalf("unexpected revision: %#v", next)
	}
	if err := ValidatePlan(next.Plan); err != nil {
		t.Fatalf("new plan invalid: %v", err)
	}
}

func TestApplyPlanChangeCannotRemoveStartedTask(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}
	_, err := ApplyPlanChange(current, 1, PlanChangeSet{RemoveTaskIDs: []string{"a"}}, map[string]TaskStatus{"a": TaskInProgress}, "turn-3")
	if !errors.Is(err, ErrTaskAlreadyStarted) {
		t.Fatalf("expected started task error, got %v", err)
	}
}

func TestApplyPlanChangeRequiresExpectedRevision(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 4}
	_, err := ApplyPlanChange(current, 3, PlanChangeSet{}, nil, "turn-4")
	if !errors.Is(err, ErrPlanRevisionConflict) {
		t.Fatalf("expected revision conflict, got %v", err)
	}
}

func TestApplyPlanChangeCannotModifyStartedTask(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a", Title: "old"}}}}
	_, err := ApplyPlanChange(current, 1, PlanChangeSet{UpdateTasks: []TaskSpec{{ID: "a", Title: "new"}}}, map[string]TaskStatus{"a": TaskInProgress}, "turn-5")
	if !errors.Is(err, ErrTaskAlreadyStarted) {
		t.Fatalf("expected started task error, got %v", err)
	}
}

func TestValidatePlanRejectsUnknownCompletionTask(t *testing.T) {
	err := ValidatePlan(WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}, CompletionPolicy: CompletionPolicy{RequiredTaskIDs: []string{"missing"}}})
	if !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("expected invalid plan, got %v", err)
	}
}

func TestApplyPlanChangeCanAddTaskWithDependencyInSameRevision(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}
	next, err := ApplyPlanChange(current, 1, PlanChangeSet{
		AddTasks:        []TaskSpec{{ID: "b"}},
		AddDependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}},
	}, map[string]TaskStatus{"a": TaskPending}, "turn-6")
	if err != nil {
		t.Fatalf("ApplyPlanChange: %v", err)
	}
	if len(next.Plan.Tasks) != 2 || len(next.Plan.Dependencies) != 1 {
		t.Fatalf("unexpected plan: %#v", next.Plan)
	}
}
