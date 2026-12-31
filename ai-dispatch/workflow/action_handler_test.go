package workflow

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type actionPayloadStubStore struct {
	ActionStore
}

func TestActionHandlerRejectsMissingTypedPayloads(t *testing.T) {
	handler := &DefaultWorkflowActionHandler{
		Store: &actionPayloadStubStore{},
		NewID: func() (string, error) { return "id", nil },
	}
	cases := []struct {
		name   string
		action WorkflowAction
	}{
		{name: "change plan", action: WorkflowAction{ID: "a", Type: ActionChangePlan}},
		{name: "complete task", action: WorkflowAction{ID: "a", Type: ActionCompleteTask, TaskID: "t"}},
		{name: "fail task", action: WorkflowAction{ID: "a", Type: ActionFailTask, TaskID: "t"}},
		{name: "request interaction", action: WorkflowAction{ID: "a", Type: ActionRequestInteraction, TaskID: "t"}},
		{name: "deliver artifact", action: WorkflowAction{ID: "a", Type: ActionDeliverArtifact, TaskID: "t"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := handler.Execute(context.Background(), "wf", tc.action); err == nil || !strings.Contains(err.Error(), "payload") {
				t.Fatalf("expected missing payload error, got %v", err)
			}
		})
	}
}

type stalePlanActionStore struct {
	ActionStore
	workflow Workflow
}

func (s stalePlanActionStore) GetWorkflow(context.Context, string) (Workflow, error) {
	return s.workflow, nil
}

func TestActionHandlerSkipsDispatchFromStalePlanRevision(t *testing.T) {
	store := stalePlanActionStore{workflow: Workflow{ID: "wf", CurrentPlanRevision: 2, Status: WorkflowActive}}
	handler := &DefaultWorkflowActionHandler{
		Store:      store,
		Executions: &ExecutionCoordinator{},
		NewID:      func() (string, error) { return "id", nil },
	}
	_, err := handler.Execute(context.Background(), "wf", WorkflowAction{
		ID: "dispatch", Type: ActionDispatchTask, TaskID: "task-a", ExpectedPlanRevision: 1,
	})
	if !errors.Is(err, ErrActionNotApplied) {
		t.Fatalf("stale dispatch should be a retryable safe no-op, got %v", err)
	}
}

func TestStaleDispatchErrorsAreSafeNoOps(t *testing.T) {
	for _, err := range []error{
		ErrPlanRevisionConflict,
		ErrTaskHasPendingInteraction,
		ErrTaskDependenciesPending,
		ErrTaskNotInCurrentPlan,
		ErrTaskVersionConflict,
		ErrActiveExecutionExists,
		ErrInvalidStateTransition,
	} {
		if !isStaleDispatchError(err) {
			t.Errorf("%v should be treated as a stale dispatch no-op", err)
		}
	}
	if isStaleDispatchError(errors.New("runtime process failed")) {
		t.Fatal("runtime failure must remain retryable")
	}
}
