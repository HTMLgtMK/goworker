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

type workflowFailureActionStore struct {
	ActionStore
	workflow Workflow
	failure  *Failure
}

func (s *workflowFailureActionStore) GetWorkflow(context.Context, string) (Workflow, error) {
	return s.workflow, nil
}
func (s *workflowFailureActionStore) Executions(context.Context, string) ([]Execution, error) {
	return nil, nil
}
func (s *workflowFailureActionStore) TransitionWorkflowStatusWithFailure(_ context.Context, _ string, _ int64, status WorkflowStatus, failure *Failure, _, _ string) (Workflow, error) {
	s.failure = failure
	s.workflow.Status = status
	s.workflow.Failure = failure
	return s.workflow, nil
}

func TestActionFailWorkflowPersistsFailureDetails(t *testing.T) {
	failure := &Failure{Class: "execution", Code: "agent_failed", Message: "agent process exited", Retryable: false}
	store := &workflowFailureActionStore{workflow: Workflow{ID: "wf", Status: WorkflowActive, Version: 3}}
	handler := &DefaultWorkflowActionHandler{Store: store, NewID: func() (string, error) { return "event", nil }}
	got, err := handler.Execute(context.Background(), "wf", WorkflowAction{ID: "fail", Type: ActionFailWorkflow, Failure: failure})
	if err != nil {
		t.Fatal(err)
	}
	workflow, ok := got.(Workflow)
	if !ok || workflow.Status != WorkflowFailed || workflow.Failure != failure || store.failure != failure {
		t.Fatalf("workflow failure details were not persisted: result=%#v stored=%+v", got, store.failure)
	}
}

func TestActionChangePlanRejectsStaleExpectedRevision(t *testing.T) {
	store := stalePlanActionStore{workflow: Workflow{ID: "wf", CurrentPlanRevision: 2, Status: WorkflowActive}}
	handler := &DefaultWorkflowActionHandler{Store: store, Plans: &PlanService{}, NewID: func() (string, error) { return "event", nil }}
	_, err := handler.Execute(context.Background(), "wf", WorkflowAction{
		ID: "change", Type: ActionChangePlan, ExpectedPlanRevision: 1,
		PlanChange: &PlanChangeSet{}, IdempotencyKey: "change-key",
	})
	if !errors.Is(err, ErrActionNotApplied) {
		t.Fatalf("stale plan change should be safely skipped for a fresh orchestration turn, got %v", err)
	}
}
