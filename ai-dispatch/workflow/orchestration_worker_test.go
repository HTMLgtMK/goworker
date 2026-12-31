package workflow

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type workerInputRepository struct {
	loadErr error
	input   OrchestrationInput
}

func (r workerInputRepository) PlanRevision(context.Context, string, int64) (PlanRevision, error) {
	return r.input.Plan, nil
}
func (r workerInputRepository) PlanRevisionHistory(context.Context, string, int64, int) ([]PlanRevision, error) {
	return nil, nil
}
func (r workerInputRepository) LoadOrchestrationInput(context.Context, string, string) (OrchestrationInput, error) {
	return r.input, r.loadErr
}
func (r workerInputRepository) EventsAfter(context.Context, string, int64, int) ([]WorkflowEvent, error) {
	return nil, nil
}
func (r workerInputRepository) RecoverableExecutions(context.Context, int) ([]Execution, error) {
	return nil, nil
}

type workerTurnRepository struct {
	completed int
	failure   *Failure
	err       error
}

func (*workerTurnRepository) CreateOrchestrationTurn(context.Context, OrchestrationTurn) error {
	return nil
}
func (*workerTurnRepository) ClaimOrchestrationTurns(context.Context, string, int, time.Duration) ([]OrchestrationTurn, error) {
	return nil, nil
}
func (*workerTurnRepository) RenewOrchestrationTurnLease(context.Context, string, string, time.Duration) error {
	return nil
}
func (r *workerTurnRepository) CompleteOrchestrationTurn(_ context.Context, _, _ string, _ *OrchestrationDecision, failure *Failure) (OrchestrationTurn, error) {
	r.completed++
	r.failure = failure
	return OrchestrationTurn{}, r.err
}

type workerDecisionEngine struct {
	decision OrchestrationDecision
	err      error
}

func (e workerDecisionEngine) Decide(context.Context, OrchestrationInput) (OrchestrationDecision, error) {
	return e.decision, e.err
}

func TestOrchestrationWorkerKeepsTurnRetryableOnTransientInputError(t *testing.T) {
	transient := errors.New("database temporarily unavailable")
	turns := &workerTurnRepository{}
	worker := &OrchestrationWorker{
		Repository: workerInputRepository{loadErr: transient},
		Turns:      turns,
		WorkerID:   "worker-1",
		Lease:      time.Hour,
	}

	if err := worker.process(context.Background(), OrchestrationTurn{ID: "turn-1", WorkflowID: "wf"}); !errors.Is(err, transient) {
		t.Fatalf("process error = %v, want %v", err, transient)
	}
	if turns.completed != 0 {
		t.Fatalf("transient input error terminally completed the turn: %d completions", turns.completed)
	}
}

func TestOrchestrationWorkerKeepsTurnRetryableOnDecisionError(t *testing.T) {
	decisionErr := errors.New("model provider unavailable")
	turns := &workerTurnRepository{}
	worker := &OrchestrationWorker{
		Repository: workerInputRepository{},
		Turns:      turns,
		Engine:     workerDecisionEngine{err: decisionErr},
		WorkerID:   "worker-1",
		Lease:      time.Hour,
	}

	if err := worker.process(context.Background(), OrchestrationTurn{ID: "turn-1", WorkflowID: "wf"}); !errors.Is(err, decisionErr) {
		t.Fatalf("process error = %v, want %v", err, decisionErr)
	}
	if turns.completed != 0 {
		t.Fatalf("decision error terminally completed the turn: %d completions", turns.completed)
	}
}

func TestOrchestrationWorkerPermanentlyFailsInvalidDecision(t *testing.T) {
	turns := &workerTurnRepository{}
	worker := &OrchestrationWorker{
		Repository: workerInputRepository{},
		Turns:      turns,
		Engine: workerDecisionEngine{decision: OrchestrationDecision{Actions: []WorkflowAction{{
			ID: "invalid", Type: ActionDispatchTask, IdempotencyKey: "dispatch",
		}}}},
		WorkerID: "worker-1",
		Lease:    time.Hour,
	}

	if err := worker.process(context.Background(), OrchestrationTurn{ID: "turn-1", WorkflowID: "wf"}); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("process error = %v, want ErrInvalidDecision", err)
	}
	if turns.completed != 1 || turns.failure == nil || turns.failure.Retryable {
		t.Fatalf("invalid decision was not terminally recorded: completions=%d failure=%+v", turns.completed, turns.failure)
	}
}

type actionIdempotencyStub struct {
	renewed   atomic.Int32
	completed atomic.Int32
	released  atomic.Int32
}

func (s *actionIdempotencyStub) BeginAction(_ context.Context, scope, key, hash, worker string, _ time.Duration) (ActionIdempotencyRecord, bool, error) {
	return ActionIdempotencyRecord{Scope: scope, Key: key, RequestHash: hash, Status: "running"}, true, nil
}
func (s *actionIdempotencyStub) RenewActionLease(context.Context, string, string, string, time.Duration) error {
	s.renewed.Add(1)
	return nil
}
func (s *actionIdempotencyStub) CompleteAction(context.Context, string, string, string, []byte) error {
	s.completed.Add(1)
	return nil
}
func (s *actionIdempotencyStub) ReleaseAction(context.Context, string, string, string) error {
	s.released.Add(1)
	return nil
}

type actionHandlerFunc func(context.Context, string, WorkflowAction) (any, error)

func (f actionHandlerFunc) Execute(ctx context.Context, workflowID string, action WorkflowAction) (any, error) {
	return f(ctx, workflowID, action)
}

func TestWorkflowActionExecutorRenewsIdempotencyLeaseDuringLongAction(t *testing.T) {
	store := &actionIdempotencyStub{}
	executor := WorkflowActionExecutor{
		Idempotency: store,
		WorkerID:    "worker-1",
		Lease:       60 * time.Millisecond,
		Handler: actionHandlerFunc(func(context.Context, string, WorkflowAction) (any, error) {
			time.Sleep(150 * time.Millisecond)
			return map[string]any{"ok": true}, nil
		}),
	}
	action := WorkflowAction{ID: "a", IdempotencyKey: "key", Type: ActionWait}
	if err := executor.Execute(context.Background(), "wf", action); err != nil {
		t.Fatal(err)
	}
	if store.renewed.Load() == 0 {
		t.Fatal("long-running action did not renew its idempotency lease")
	}
	if store.completed.Load() != 1 || store.released.Load() != 0 {
		t.Fatalf("unexpected action finalization: completed=%d released=%d", store.completed.Load(), store.released.Load())
	}
}

func TestWorkflowActionExecutorReleasesIdempotencyForSafeNoOp(t *testing.T) {
	store := &actionIdempotencyStub{}
	executor := WorkflowActionExecutor{
		Idempotency: store,
		WorkerID:    "worker-1",
		Lease:       time.Hour,
		Handler: actionHandlerFunc(func(context.Context, string, WorkflowAction) (any, error) {
			return nil, ErrActionNotApplied
		}),
	}
	if err := executor.Execute(context.Background(), "wf", WorkflowAction{ID: "wait", Type: ActionWait, IdempotencyKey: "logical-action"}); err != nil {
		t.Fatal(err)
	}
	if store.completed.Load() != 0 || store.released.Load() != 1 {
		t.Fatalf("safe no-op must release, not complete, idempotency: completed=%d released=%d", store.completed.Load(), store.released.Load())
	}
}

type blockingRenewActionStore struct {
	*actionIdempotencyStub
	renewStarted chan struct{}
}

func (s *blockingRenewActionStore) RenewActionLease(ctx context.Context, _, _, _ string, _ time.Duration) error {
	select {
	case <-s.renewStarted:
	default:
		close(s.renewStarted)
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestWorkflowActionExecutorIgnoresItsOwnRenewalCancellationAfterSuccess(t *testing.T) {
	store := &blockingRenewActionStore{
		actionIdempotencyStub: &actionIdempotencyStub{},
		renewStarted:          make(chan struct{}),
	}
	executor := WorkflowActionExecutor{
		Idempotency: store,
		WorkerID:    "worker-1",
		Lease:       30 * time.Millisecond,
		Handler: actionHandlerFunc(func(context.Context, string, WorkflowAction) (any, error) {
			<-store.renewStarted
			return map[string]any{"ok": true}, nil
		}),
	}
	if err := executor.Execute(context.Background(), "wf", WorkflowAction{ID: "long", Type: ActionWait, IdempotencyKey: "long-action"}); err != nil {
		t.Fatal(err)
	}
	if store.completed.Load() != 1 || store.released.Load() != 0 {
		t.Fatalf("successful action was not committed after stopping renewal: completed=%d released=%d", store.completed.Load(), store.released.Load())
	}
}
