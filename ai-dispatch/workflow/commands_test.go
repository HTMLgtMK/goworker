package workflow

import (
	"errors"
	"testing"
)

func TestValidateWorkflowTerminalStateRejectsActiveExecution(t *testing.T) {
	err := validateWorkflowTerminalState(WorkflowFailed, WorkflowPlan{}, nil, []ExecutionStatus{ExecutionRunning}, nil)
	if !errors.Is(err, ErrWorkflowHasActiveExecutions) {
		t.Fatalf("expected active execution guard, got %v", err)
	}
}

func TestValidateWorkflowTerminalStateHonorsOptionalTasks(t *testing.T) {
	plan := WorkflowPlan{
		Tasks:            []TaskSpec{{ID: "required"}, {ID: "optional"}},
		CompletionPolicy: CompletionPolicy{OptionalTaskIDs: []string{"optional"}},
	}
	taskStates := map[string]TaskStatus{"required": TaskCompleted, "optional": TaskPending}
	interactions := []Interaction{{TaskID: "optional", Status: InteractionPending}}
	if err := validateWorkflowTerminalState(WorkflowCompleted, plan, taskStates, nil, interactions); err != nil {
		t.Fatalf("optional pending task should not block completion: %v", err)
	}
}

func TestValidateWorkflowTerminalStateRejectsPendingRequiredInteraction(t *testing.T) {
	plan := WorkflowPlan{Tasks: []TaskSpec{{ID: "required"}}}
	taskStates := map[string]TaskStatus{"required": TaskCompleted}
	err := validateWorkflowTerminalState(WorkflowCompleted, plan, taskStates, nil, []Interaction{{TaskID: "required", Status: InteractionPending}})
	if !errors.Is(err, ErrWorkflowCompletionNotReady) {
		t.Fatalf("expected pending interaction guard, got %v", err)
	}
}
