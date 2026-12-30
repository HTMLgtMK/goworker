package workflow

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

type coordinatorStubStore struct {
	WorkflowCommandRepository
	transitions  []ExecutionStatus
	lastCtxErr   error
	failIfCancel bool
}

func (s *coordinatorStubStore) CreateExecution(_ context.Context, _, taskID string, _ int64, execution Execution, _, _ string) (Execution, Task, error) {
	if execution.ID == "" {
		execution.ID = "exec-1"
	}
	execution.Status = ExecutionCreated
	execution.Version = 1
	return execution, Task{ID: taskID, Status: TaskPending, Version: 1}, nil
}

func (s *coordinatorStubStore) TransitionExecutionStatus(ctx context.Context, _, _, executionID string, expectedVersion int64, next ExecutionStatus, _, _ string) (Execution, error) {
	if s.failIfCancel && ctx.Err() != nil {
		return Execution{}, ctx.Err()
	}
	s.transitions = append(s.transitions, next)
	s.lastCtxErr = ctx.Err()
	return Execution{ID: executionID, Status: next, Version: expectedVersion + 1}, nil
}

type coordinatorStartStore struct {
	ExecutionStartRepository
}

type coordinatorCancelingRuntime struct {
	testRuntime
	cancel context.CancelFunc
}

func (r coordinatorCancelingRuntime) Start(ctx context.Context, _ RuntimeStartRequest) (RuntimeStartResult, error) {
	r.cancel()
	return RuntimeStartResult{}, ctx.Err()
}

func TestExecutionCoordinatorMarksStartUnknownWhenContextIsCanceled(t *testing.T) {
	store := &coordinatorStubStore{failIfCancel: true}
	ctx, cancel := context.WithCancel(context.Background())
	runtime := coordinatorCancelingRuntime{testRuntime: testRuntime{id: "runtime-a"}, cancel: cancel}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	counter := 0
	coordinator := &ExecutionCoordinator{
		Commands:   store,
		StartStore: &coordinatorStartStore{},
		Runtimes:   registry,
		NewID: func() (string, error) {
			counter++
			return "id-" + strconv.Itoa(counter), nil
		},
	}
	_, err := coordinator.Dispatch(ctx, "wf", TaskSpec{ID: "task-a"}, Task{ID: "task-a", Status: TaskPending, Version: 1}, Execution{IdempotencyKey: "key"}, "prompt", map[string]string{"cwd": "/tmp"}, DispatchConstraints{}, "cause")
	if !errors.Is(err, ErrRuntimeStartUnknown) {
		t.Fatalf("expected ErrRuntimeStartUnknown, got %v", err)
	}
	if len(store.transitions) != 2 || store.transitions[0] != ExecutionStarting || store.transitions[1] != ExecutionStartUnknown {
		t.Fatalf("expected starting -> start_unknown, got %+v", store.transitions)
	}
	if store.lastCtxErr != nil {
		t.Fatalf("expected canceled persisted transition to ignore cancellation, got %v", store.lastCtxErr)
	}
}

type inspectedRuntime struct {
	testRuntime
	inspection RuntimeInspection
}

func (r inspectedRuntime) Inspect(context.Context, Execution, RuntimeHandle) (RuntimeInspection, error) {
	return r.inspection, nil
}

func TestInspectExecutionsPersistsKnownTerminalOutcomeBeforeUnknownFlag(t *testing.T) {
	registry := NewRuntimeRegistry()
	if err := registry.Register(inspectedRuntime{
		testRuntime: testRuntime{id: "runtime-a"},
		inspection:  RuntimeInspection{Known: true, OutcomeUnknown: true, Result: &ExecutionResult{Summary: "done"}},
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := &ExecutionCoordinator{Runtimes: registry}
	candidates, err := coordinator.InspectExecutions(context.Background(), []Execution{{ID: "exec-1", RuntimeID: "runtime-a", Status: ExecutionRunning}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Recommendation != "persist_runtime_result" {
		t.Fatalf("known terminal result must win over OutcomeUnknown: %+v", candidates)
	}
}

func TestInspectExecutionsSurfacesAmbiguousPromptForManualReview(t *testing.T) {
	registry := NewRuntimeRegistry()
	if err := registry.Register(inspectedRuntime{
		testRuntime: testRuntime{id: "runtime-a"},
		inspection:  RuntimeInspection{Known: true, OutcomeUnknown: true, ManualReviewRequired: true, Reason: "idle session"},
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := &ExecutionCoordinator{Runtimes: registry}
	candidates, err := coordinator.InspectExecutions(context.Background(), []Execution{{ID: "exec-1", RuntimeID: "runtime-a", Status: ExecutionRunning}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Recommendation != "manual_review_outcome_unknown" {
		t.Fatalf("ambiguous prompt must require manual review: %+v", candidates)
	}
}

type coordinatorOutcomeStub struct {
	ExecutionOutcomeRepository
	status  ExecutionStatus
	result  *ExecutionResult
	failure *Failure
}

func (s *coordinatorOutcomeStub) FinishExecution(_ context.Context, workflowID, taskID, executionID string, expectedVersion int64, status ExecutionStatus, result *ExecutionResult, failure *Failure, eventID, causationID string) (Execution, error) {
	s.status, s.result, s.failure = status, result, failure
	return Execution{ID: executionID, WorkflowID: workflowID, TaskID: taskID, Status: status, Version: expectedVersion + 1}, nil
}

func TestApplyInspectedOutcomePersistsTerminalResult(t *testing.T) {
	outcomes := &coordinatorOutcomeStub{}
	coordinator := &ExecutionCoordinator{
		Outcomes: outcomes,
		NewID:    func() (string, error) { return "recovery-event", nil },
	}
	result := &ExecutionResult{Summary: "runtime completed"}
	got, err := coordinator.ApplyInspectedOutcome(context.Background(), RecoveryCandidate{
		Execution: Execution{ID: "exec-1", WorkflowID: "wf", TaskID: "task-1", Version: 7},
		Runtime:   RuntimeInspection{Result: result},
	})
	if err != nil {
		t.Fatal(err)
	}
	if outcomes.status != ExecutionSucceeded || outcomes.result != result || outcomes.failure != nil {
		t.Fatalf("unexpected persisted outcome: status=%s result=%+v failure=%+v", outcomes.status, outcomes.result, outcomes.failure)
	}
	if got.Status != ExecutionSucceeded || got.Version != 8 {
		t.Fatalf("unexpected returned execution: %+v", got)
	}
}

func TestApplyInspectedOutcomePersistsFailure(t *testing.T) {
	outcomes := &coordinatorOutcomeStub{}
	coordinator := &ExecutionCoordinator{
		Outcomes: outcomes,
		NewID:    func() (string, error) { return "recovery-event", nil },
	}
	failure := &Failure{Class: "runtime", Code: "failed", Retryable: true}
	_, err := coordinator.ApplyInspectedOutcome(context.Background(), RecoveryCandidate{
		Execution: Execution{ID: "exec-1", WorkflowID: "wf", TaskID: "task-1", Version: 7},
		Runtime:   RuntimeInspection{Failure: failure, OutcomeUnknown: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if outcomes.status != ExecutionFailed || outcomes.failure != failure || outcomes.result != nil {
		t.Fatalf("unexpected persisted failure: status=%s result=%+v failure=%+v", outcomes.status, outcomes.result, outcomes.failure)
	}
}
