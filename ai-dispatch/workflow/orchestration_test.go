package workflow

import (
	"errors"
	"testing"
)

func TestValidateDecisionAcceptsParallelDispatches(t *testing.T) {
	decision := OrchestrationDecision{Actions: []WorkflowAction{
		{ID: "a1", IdempotencyKey: "dispatch-a", Type: ActionDispatchTask, TaskID: "task-a"},
		{ID: "a2", IdempotencyKey: "dispatch-b", Type: ActionDispatchTask, TaskID: "task-b"},
	}}
	if err := ValidateDecision(decision); err != nil {
		t.Fatalf("ValidateDecision: %v", err)
	}
}

func TestValidateDecisionRejectsDuplicateIdempotencyKey(t *testing.T) {
	decision := OrchestrationDecision{Actions: []WorkflowAction{
		{ID: "a1", IdempotencyKey: "same", Type: ActionDispatchTask, TaskID: "task-a"},
		{ID: "a2", IdempotencyKey: "same", Type: ActionDispatchTask, TaskID: "task-b"},
	}}
	if err := ValidateDecision(decision); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("expected invalid decision, got %v", err)
	}
}

func TestValidateDecisionRequiresTypedPayload(t *testing.T) {
	decision := OrchestrationDecision{Actions: []WorkflowAction{{
		ID: "a1", IdempotencyKey: "complete-task", Type: ActionCompleteTask, TaskID: "task-a",
	}}}
	if err := ValidateDecision(decision); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("expected invalid decision, got %v", err)
	}
}
