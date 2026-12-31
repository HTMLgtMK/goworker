package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// DecisionEngine is pluggable: deterministic rules, LLM, or hybrid policies
// all consume the same immutable orchestration snapshot.
type DecisionEngine interface {
	Decide(context.Context, OrchestrationInput) (OrchestrationDecision, error)
}

// WorkflowActionHandler executes one already-validated domain action.
// Implementations call Application/Domain services, never write Store directly.
type WorkflowActionHandler interface {
	Execute(context.Context, string, WorkflowAction) (any, error)
}

type WorkflowActionExecutor struct {
	Idempotency WorkflowActionIdempotencyRepository
	Handler     WorkflowActionHandler
	WorkerID    string
	Lease       time.Duration
}

func (e *WorkflowActionExecutor) Execute(ctx context.Context, workflowID string, action WorkflowAction) error {
	if e.Idempotency == nil || e.Handler == nil || e.WorkerID == "" {
		return errors.New("workflow: action executor is not configured")
	}
	if err := ValidateDecision(OrchestrationDecision{Actions: []WorkflowAction{action}}); err != nil {
		return err
	}
	request, err := json.Marshal(action)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(request)
	hash := hex.EncodeToString(sum[:])
	record, execute, err := e.Idempotency.BeginAction(ctx, workflowID, action.IdempotencyKey, hash, e.WorkerID, e.Lease)
	if err != nil {
		return err
	}
	if !execute {
		if record.Status == "completed" {
			return nil
		}
		return ErrActionInProgress
	}
	lease := e.Lease
	if lease <= 0 {
		lease = 30 * time.Second
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	renewDone := make(chan struct{})
	renewErr := make(chan error, 1)
	interval := lease / 3
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-workCtx.Done():
				return
			case <-ticker.C:
				if err := e.Idempotency.RenewActionLease(workCtx, workflowID, action.IdempotencyKey, e.WorkerID, lease); err != nil {
					select {
					case renewErr <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	}()
	result, handlerErr := e.Handler.Execute(workCtx, workflowID, action)
	cancel()
	close(stop)
	<-renewDone
	select {
	case leaseErr := <-renewErr:
		if leaseErr != nil && !errors.Is(leaseErr, context.Canceled) {
			return leaseErr
		}
	default:
	}
	if errors.Is(handlerErr, ErrActionNotApplied) {
		// The queue item is consumed, but the idempotency reservation remains
		// pending so a later Turn can retry the same logical action after its
		// preconditions change.
		return e.Idempotency.ReleaseAction(ctx, workflowID, action.IdempotencyKey, e.WorkerID)
	}
	if handlerErr != nil {
		_ = e.Idempotency.ReleaseAction(ctx, workflowID, action.IdempotencyKey, e.WorkerID)
		return handlerErr
	}
	response, err := json.Marshal(result)
	if err != nil {
		_ = e.Idempotency.ReleaseAction(ctx, workflowID, action.IdempotencyKey, e.WorkerID)
		return err
	}
	return e.Idempotency.CompleteAction(ctx, workflowID, action.IdempotencyKey, e.WorkerID, response)
}

// OrchestrationWorker owns the Observe -> Decide -> Act loop. Turns are
// leased durably; decisions are persisted before any action is attempted.
type OrchestrationWorker struct {
	Repository   WorkflowRepository
	Turns        WorkflowOrchestrationRepository
	ActionQueue  WorkflowActionQueueRepository
	Engine       DecisionEngine
	Actions      *WorkflowActionExecutor
	WorkerID     string
	BatchSize    int
	Lease        time.Duration
	PollInterval time.Duration
	OnError      func(error)
}

func (w *OrchestrationWorker) Run(ctx context.Context) error {
	if w.Repository == nil || w.Turns == nil || w.ActionQueue == nil || w.Engine == nil || w.Actions == nil || w.WorkerID == "" {
		return errors.New("workflow: orchestration worker is not configured")
	}
	batch := w.BatchSize
	if batch <= 0 {
		batch = 8
	}
	lease := w.Lease
	if lease <= 0 {
		lease = 45 * time.Second
	}
	poll := w.PollInterval
	if poll <= 0 {
		poll = time.Second
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		turns, err := w.Turns.ClaimOrchestrationTurns(ctx, w.WorkerID, batch, lease)
		if err != nil {
			w.report(err)
			if waitContext(ctx, poll) != nil {
				return ctx.Err()
			}
			continue
		}
		for _, turn := range turns {
			if err := w.process(ctx, turn); err != nil {
				w.report(err)
			}
		}
		if err := w.dispatchQueuedActions(ctx, batch, lease); err != nil {
			w.report(err)
		}
		if len(turns) == 0 {
			if err := waitContext(ctx, poll); err != nil {
				return err
			}
		}
	}
}
func (w *OrchestrationWorker) process(ctx context.Context, turn OrchestrationTurn) error {
	input, err := w.Repository.LoadOrchestrationInput(ctx, turn.WorkflowID, turn.TriggerEventID)
	if err != nil {
		// Missing durable inputs are terminal. Other read failures are treated as
		// transient: leave the lease in place so another worker can reclaim the
		// same Turn after expiry instead of losing the triggering event.
		if errors.Is(err, ErrWorkflowNotFound) || errors.Is(err, ErrWorkflowEventNotFound) {
			failure := &Failure{Class: "orchestration", Code: "input_not_found", Message: err.Error(), Retryable: false}
			_, completeErr := w.Turns.CompleteOrchestrationTurn(ctx, w.WorkerID, turn.ID, nil, failure)
			if completeErr != nil {
				return completeErr
			}
		}
		return err
	}
	decision, err := w.decideWithLease(ctx, turn, input)
	if err != nil {
		// Engine/network/model failures are retryable. Do not terminally fail the
		// Turn; its durable lease expiry is the recovery mechanism.
		return err
	}
	if err := ValidateDecision(decision); err != nil {
		failure := &Failure{Class: "orchestration", Code: "invalid_decision", Message: err.Error(), Retryable: false}
		_, completeErr := w.Turns.CompleteOrchestrationTurn(ctx, w.WorkerID, turn.ID, nil, failure)
		if completeErr != nil {
			return completeErr
		}
		return err
	}
	if _, err = w.Turns.CompleteOrchestrationTurn(ctx, w.WorkerID, turn.ID, &decision, nil); err != nil {
		return err
	}
	return nil
}
func (w *OrchestrationWorker) dispatchQueuedActions(ctx context.Context, batch int, lease time.Duration) error {
	queued, err := w.ActionQueue.ClaimWorkflowActions(ctx, w.WorkerID, batch, lease)
	if err != nil {
		return err
	}
	for _, item := range queued {
		if err := w.executeActionWithLease(ctx, item); err != nil {
			releaseErr := w.ActionQueue.ReleaseWorkflowAction(ctx, w.WorkerID, item.QueueID, 2*time.Second)
			w.report(fmt.Errorf("workflow: execute queued action %s: %w", item.Action.ID, err))
			if releaseErr != nil {
				w.report(releaseErr)
			}
			continue
		}
		if err := w.ActionQueue.CompleteWorkflowAction(ctx, w.WorkerID, item.QueueID); err != nil {
			w.report(err)
		}
	}
	return nil
}

func (w *OrchestrationWorker) decideWithLease(ctx context.Context, turn OrchestrationTurn, input OrchestrationInput) (OrchestrationDecision, error) {
	lease := w.Lease
	if lease <= 0 {
		lease = 45 * time.Second
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	renewDone := make(chan struct{})
	renewErr := make(chan error, 1)
	interval := lease / 3
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-workCtx.Done():
				return
			case <-ticker.C:
				if err := w.Turns.RenewOrchestrationTurnLease(workCtx, w.WorkerID, turn.ID, lease); err != nil {
					select {
					case renewErr <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	}()
	decision, err := w.Engine.Decide(workCtx, input)
	cancel()
	close(stop)
	<-renewDone
	select {
	case leaseErr := <-renewErr:
		if leaseErr != nil && !errors.Is(leaseErr, context.Canceled) {
			return OrchestrationDecision{}, leaseErr
		}
	default:
	}
	return decision, err
}

func (w *OrchestrationWorker) executeActionWithLease(ctx context.Context, item QueuedWorkflowAction) error {
	lease := w.Lease
	if lease <= 0 {
		lease = 45 * time.Second
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	renewDone := make(chan struct{})
	renewErr := make(chan error, 1)
	interval := lease / 3
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-workCtx.Done():
				return
			case <-ticker.C:
				if err := w.ActionQueue.RenewWorkflowActionLease(workCtx, w.WorkerID, item.QueueID, lease); err != nil {
					select {
					case renewErr <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	}()
	err := w.Actions.Execute(workCtx, item.WorkflowID, item.Action)
	cancel()
	close(stop)
	<-renewDone
	select {
	case leaseErr := <-renewErr:
		if leaseErr != nil && !errors.Is(leaseErr, context.Canceled) {
			return leaseErr
		}
	default:
	}
	return err
}

func (w *OrchestrationWorker) report(err error) {
	if err != nil && w.OnError != nil {
		w.OnError(err)
	}
}

// RuleDecisionEngine is a safe default: it never invents work. It waits for
// events until an application supplies a concrete policy.
type RuleDecisionEngine struct {
	DecideFunc func(context.Context, OrchestrationInput) (OrchestrationDecision, error)
}

func (e RuleDecisionEngine) Decide(ctx context.Context, input OrchestrationInput) (OrchestrationDecision, error) {
	if e.DecideFunc == nil {
		return OrchestrationDecision{Actions: []WorkflowAction{{ID: "wait-" + input.Workflow.ID, Type: ActionWait, IdempotencyKey: "wait-" + input.Workflow.ID}}}, nil
	}
	return e.DecideFunc(ctx, input)
}
