package workflow

import (
	"errors"
	"testing"
)

func TestValidateDecisionAcceptsParallelDispatches(t *testing.T) {
	decision := OrchestrationDecision{Actions: []WorkflowAction{
		{ID: "a1", IdempotencyKey: "dispatch-a", Type: ActionDispatchTask, TaskID: "task-a", ExpectedPlanRevision: 1},
		{ID: "a2", IdempotencyKey: "dispatch-b", Type: ActionDispatchTask, TaskID: "task-b", ExpectedPlanRevision: 1},
	}}
	if err := ValidateDecision(decision); err != nil {
		t.Fatalf("ValidateDecision: %v", err)
	}
}

func TestValidateDecisionRejectsDuplicateIdempotencyKey(t *testing.T) {
	decision := OrchestrationDecision{Actions: []WorkflowAction{
		{ID: "a1", IdempotencyKey: "same", Type: ActionDispatchTask, TaskID: "task-a", ExpectedPlanRevision: 1},
		{ID: "a2", IdempotencyKey: "same", Type: ActionDispatchTask, TaskID: "task-b", ExpectedPlanRevision: 1},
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

func TestValidateDecisionRejectsEmptyActions(t *testing.T) {
	if err := ValidateDecision(OrchestrationDecision{}); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("expected empty decision to be invalid, got %v", err)
	}
}

func TestValidateDecisionRequiresExecutionForReviewInteraction(t *testing.T) {
	err := ValidateDecision(OrchestrationDecision{Actions: []WorkflowAction{{
		ID: "review", IdempotencyKey: "review-key", Type: ActionRequestInteraction,
		TaskID: "task-a", Interaction: &InteractionRequest{Type: InteractionReview},
	}}})
	if !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("review without an execution binding should be invalid, got %v", err)
	}
}
