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

func TestApplyPlanChangeRequiresExplicitCompletionPolicyUpdateWhenRemovingPolicyTask(t *testing.T) {
	current := PlanRevision{WorkflowID: "wf-1", Revision: 1, Plan: WorkflowPlan{
		Tasks:            []TaskSpec{{ID: "required"}, {ID: "optional"}},
		CompletionPolicy: CompletionPolicy{RequiredTaskIDs: []string{"required"}, OptionalTaskIDs: []string{"optional"}},
	}}
	_, err := ApplyPlanChange(current, 1, PlanChangeSet{RemoveTaskIDs: []string{"required"}}, map[string]TaskStatus{"required": TaskPending, "optional": TaskPending}, "turn-1")
	if !errors.Is(err, ErrInvalidPlan) {
		t.Fatalf("expected explicit policy update to be required, got %v", err)
	}

	policy := CompletionPolicy{OptionalTaskIDs: []string{"optional"}}
	next, err := ApplyPlanChange(current, 1, PlanChangeSet{
		RemoveTaskIDs: []string{"required"}, CompletionPolicy: &policy,
	}, map[string]TaskStatus{"required": TaskPending, "optional": TaskPending}, "turn-2")
	if err != nil {
		t.Fatalf("ApplyPlanChange with explicit policy: %v", err)
	}
	if len(next.Plan.CompletionPolicy.RequiredTaskIDs) != 0 || len(next.Plan.CompletionPolicy.OptionalTaskIDs) != 1 || next.Plan.CompletionPolicy.OptionalTaskIDs[0] != "optional" {
		t.Fatalf("unexpected completion policy: %+v", next.Plan.CompletionPolicy)
	}
	// The immutable revision must not alias the caller's mutable policy slices.
	policy.OptionalTaskIDs[0] = "mutated"
	if next.Plan.CompletionPolicy.OptionalTaskIDs[0] != "optional" || next.ChangeSet.CompletionPolicy.OptionalTaskIDs[0] != "optional" {
		t.Fatal("completion policy was not deeply cloned")
	}
}
