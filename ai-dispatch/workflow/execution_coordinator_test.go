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

type coordinatorExistingStore struct {
	WorkflowCommandRepository
	WorkflowExecutionLookup
	execution Execution
}

func (s *coordinatorExistingStore) GetExecutionByID(context.Context, string, string) (Execution, error) {
	return s.execution, nil
}

type coordinatorAcknowledgerRuntime struct {
	testRuntime
	ackCalls   int
	startCalls int
	ackErr     error
}

func (r *coordinatorAcknowledgerRuntime) Start(context.Context, RuntimeStartRequest) (RuntimeStartResult, error) {
	r.startCalls++
	return RuntimeStartResult{}, nil
}
func (r *coordinatorAcknowledgerRuntime) StartAcknowledged(context.Context, Execution, RuntimeHandle) error {
	r.ackCalls++
	return r.ackErr
}

func TestDispatchRetriesAcknowledgementForExistingRunningExecution(t *testing.T) {
	runtime := &coordinatorAcknowledgerRuntime{
		testRuntime: testRuntime{id: "runtime-a"},
		ackErr:      errors.New("temporary attach failure"),
	}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	store := &coordinatorExistingStore{execution: Execution{
		ID: "exec-1", WorkflowID: "wf", TaskID: "task-a", IdempotencyKey: "key",
		RuntimeID: "runtime-a", Status: ExecutionRunning, Version: 3,
		RuntimeHandle: RuntimeHandle{ExecutionID: "exec-1", RuntimeID: "runtime-a", ExternalSessionID: "session-1"},
	}}
	coordinator := &ExecutionCoordinator{
		Commands: store, StartStore: &coordinatorStartStore{}, Runtimes: registry,
		NewID: func() (string, error) { return "unused", nil },
	}
	dispatch := func() (Execution, error) {
		return coordinator.Dispatch(context.Background(), "wf", TaskSpec{ID: "task-a"}, Task{ID: "task-a", Status: TaskInProgress, Version: 2}, Execution{ID: "exec-1", IdempotencyKey: "key"}, "prompt", nil, DispatchConstraints{}, "cause")
	}
	if _, err := dispatch(); err == nil {
		t.Fatal("expected first acknowledgement attempt to fail")
	}
	runtime.ackErr = nil
	got, err := dispatch()
	if err != nil {
		t.Fatalf("second acknowledgement attempt: %v", err)
	}
	if got.Status != ExecutionRunning || runtime.ackCalls != 2 || runtime.startCalls != 0 {
		t.Fatalf("unexpected retry behavior: execution=%+v ackCalls=%d startCalls=%d", got, runtime.ackCalls, runtime.startCalls)
	}
}

type coordinatorResumeRuntime struct {
	testRuntime
	resumeCalls int
	ackCalls    int
}

func (r *coordinatorResumeRuntime) Resume(context.Context, Execution, RuntimeHandle) (RuntimeStartResult, error) {
	r.resumeCalls++
	return RuntimeStartResult{Handle: RuntimeHandle{ExternalSessionID: "session-1"}}, nil
}
func (r *coordinatorResumeRuntime) StartAcknowledged(context.Context, Execution, RuntimeHandle) error {
	r.ackCalls++
	return nil
}

func TestResumeInspectedDoesNotReplayAmbiguousPrompt(t *testing.T) {
	runtime := &coordinatorResumeRuntime{testRuntime: testRuntime{id: "runtime-a"}}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	coordinator := &ExecutionCoordinator{
		Commands: &coordinatorStubStore{}, StartStore: &coordinatorStartStore{}, Runtimes: registry,
		NewID: func() (string, error) { return "event", nil },
	}
	execution := Execution{ID: "exec-1", WorkflowID: "wf", TaskID: "task-a", RuntimeID: "runtime-a", Status: ExecutionSuspended, Version: 2}
	_, err := coordinator.ResumeInspected(context.Background(), "wf", execution, RuntimeInspection{Known: true, OutcomeUnknown: true, ManualReviewRequired: true})
	if !errors.Is(err, ErrRuntimeStartUnknown) {
		t.Fatalf("expected ambiguous outcome fence, got %v", err)
	}
	if runtime.resumeCalls != 0 || runtime.ackCalls != 0 {
		t.Fatalf("ambiguous prompt was resumed: resume=%d acknowledge=%d", runtime.resumeCalls, runtime.ackCalls)
	}
}

func TestResumeInspectedPersistsKnownTerminalResult(t *testing.T) {
	runtime := &coordinatorResumeRuntime{testRuntime: testRuntime{id: "runtime-a"}}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	outcomes := &coordinatorOutcomeStub{}
	coordinator := &ExecutionCoordinator{
		Commands: &coordinatorStubStore{}, StartStore: &coordinatorStartStore{}, Runtimes: registry,
		Outcomes: outcomes, NewID: func() (string, error) { return "event", nil },
	}
	result := &ExecutionResult{Summary: "already completed"}
	got, err := coordinator.ResumeInspected(context.Background(), "wf", Execution{
		ID: "exec-1", TaskID: "task-a", RuntimeID: "runtime-a", Status: ExecutionSuspended, Version: 2,
	}, RuntimeInspection{Known: true, Result: result})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != ExecutionSucceeded || outcomes.status != ExecutionSucceeded || runtime.resumeCalls != 0 {
		t.Fatalf("terminal outcome was not persisted safely: got=%+v outcome=%s resumeCalls=%d", got, outcomes.status, runtime.resumeCalls)
	}
}

func TestInspectExecutionsRequiresManualReviewForUnknownOutcome(t *testing.T) {
	registry := NewRuntimeRegistry()
	if err := registry.Register(inspectedRuntime{testRuntime: testRuntime{id: "runtime-a"}, inspection: RuntimeInspection{Known: false, OutcomeUnknown: true}}); err != nil {
		t.Fatal(err)
	}
	coordinator := &ExecutionCoordinator{Runtimes: registry}
	candidates, err := coordinator.InspectExecutions(context.Background(), []Execution{{ID: "exec-1", RuntimeID: "runtime-a", Status: ExecutionStartUnknown}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Recommendation != "manual_review_outcome_unknown" {
		t.Fatalf("unknown start outcome must create a recovery review: %+v", candidates)
	}
}

func TestInspectExecutionsRequiresManualReviewWhenRuntimeIsMissing(t *testing.T) {
	coordinator := &ExecutionCoordinator{Runtimes: NewRuntimeRegistry()}
	candidates, err := coordinator.InspectExecutions(context.Background(), []Execution{{ID: "exec-1", RuntimeID: "missing-runtime", Status: ExecutionStartUnknown}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Recommendation != "manual_review_runtime_missing" {
		t.Fatalf("missing runtime must be surfaced for recovery review: %+v", candidates)
	}
}

type coordinatorStartingAckStore struct {
	ExecutionStartRepository
	acknowledged Execution
}

func (s *coordinatorStartingAckStore) AcknowledgeExecutionStart(_ context.Context, _, _, executionID string, version int64, handle RuntimeHandle, _, _ string) (Execution, error) {
	s.acknowledged = Execution{ID: executionID, Status: ExecutionRunning, Version: version + 1, RuntimeHandle: handle}
	return s.acknowledged, nil
}

type coordinatorStartingRuntime struct {
	coordinatorAcknowledgerRuntime
	inspection RuntimeInspection
}

func (r *coordinatorStartingRuntime) Inspect(context.Context, Execution, RuntimeHandle) (RuntimeInspection, error) {
	return r.inspection, nil
}

func TestDispatchReconcilesExistingStartingExecutionWithoutCallingStart(t *testing.T) {
	runtime := &coordinatorStartingRuntime{
		coordinatorAcknowledgerRuntime: coordinatorAcknowledgerRuntime{testRuntime: testRuntime{id: "runtime-a"}},
		inspection:                     RuntimeInspection{Known: true, Handle: RuntimeHandle{ExecutionID: "exec-1", RuntimeID: "runtime-a", ExternalSessionID: "session-1"}},
	}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	store := &coordinatorExistingStore{execution: Execution{ID: "exec-1", WorkflowID: "wf", TaskID: "task-a", IdempotencyKey: "key", RuntimeID: "runtime-a", Status: ExecutionStarting, Version: 4}}
	startStore := &coordinatorStartingAckStore{}
	coordinator := &ExecutionCoordinator{Commands: store, StartStore: startStore, Runtimes: registry, NewID: func() (string, error) { return "ack-event", nil }}
	got, err := coordinator.Dispatch(context.Background(), "wf", TaskSpec{ID: "task-a"}, Task{ID: "task-a", Status: TaskInProgress, Version: 2}, Execution{ID: "exec-1", IdempotencyKey: "key"}, "prompt", nil, DispatchConstraints{}, "cause")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != ExecutionRunning || startStore.acknowledged.RuntimeHandle.ExternalSessionID != "session-1" {
		t.Fatalf("starting execution was not reconciled with the inspected handle: %+v", got)
	}
	if runtime.startCalls != 0 || runtime.ackCalls != 1 {
		t.Fatalf("must acknowledge the existing session without starting another: starts=%d acknowledgements=%d", runtime.startCalls, runtime.ackCalls)
	}
}

func TestInspectExecutionsRecommendsAcknowledgingKnownStartingSession(t *testing.T) {
	runtime := &coordinatorStartingRuntime{
		coordinatorAcknowledgerRuntime: coordinatorAcknowledgerRuntime{testRuntime: testRuntime{id: "runtime-a"}},
		inspection:                     RuntimeInspection{Known: true, Handle: RuntimeHandle{ExternalSessionID: "session-1"}},
	}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	coordinator := &ExecutionCoordinator{Commands: &coordinatorStubStore{}, Runtimes: registry}
	candidates, err := coordinator.InspectExecutions(context.Background(), []Execution{{ID: "exec-1", RuntimeID: "runtime-a", Status: ExecutionStarting}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Recommendation != "acknowledge_start" {
		t.Fatalf("expected acknowledgement recovery recommendation, got %+v", candidates)
	}
}

func TestResumeInspectedAcknowledgesKnownStartingSession(t *testing.T) {
	runtime := &coordinatorStartingRuntime{
		coordinatorAcknowledgerRuntime: coordinatorAcknowledgerRuntime{testRuntime: testRuntime{id: "runtime-a"}},
		inspection:                     RuntimeInspection{Known: true, Handle: RuntimeHandle{ExternalSessionID: "session-1"}},
	}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	startStore := &coordinatorStartingAckStore{}
	coordinator := &ExecutionCoordinator{
		Commands: &coordinatorStubStore{}, StartStore: startStore, Runtimes: registry,
		NewID: func() (string, error) { return "ack-event", nil },
	}
	got, err := coordinator.ResumeInspected(context.Background(), "wf", Execution{
		ID: "exec-1", WorkflowID: "wf", TaskID: "task-a", RuntimeID: "runtime-a", Status: ExecutionStarting, Version: 4,
	}, runtime.inspection)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != ExecutionRunning || got.RuntimeHandle.ExternalSessionID != "session-1" || runtime.ackCalls != 1 || runtime.startCalls != 0 {
		t.Fatalf("starting execution was not safely acknowledged: execution=%+v starts=%d acknowledgements=%d", got, runtime.startCalls, runtime.ackCalls)
	}
}
