package workflow

import (
	"context"
	"errors"
	"testing"
	"time"
)

type routerRepo struct{ input OrchestrationInput }

func (r routerRepo) PlanRevision(context.Context, string, int64) (PlanRevision, error) {
	return r.input.Plan, nil
}
func (r routerRepo) PlanRevisionHistory(context.Context, string, int64, int) ([]PlanRevision, error) {
	return nil, nil
}
func (r routerRepo) LoadOrchestrationInput(context.Context, string, string) (OrchestrationInput, error) {
	return r.input, nil
}
func (r routerRepo) EventsAfter(context.Context, string, int64, int) ([]WorkflowEvent, error) {
	return nil, nil
}
func (r routerRepo) RecoverableExecutions(context.Context, int) ([]Execution, error) { return nil, nil }

type routerTurns struct {
	turn OrchestrationTurn
	err  error
}

func (r *routerTurns) CreateOrchestrationTurn(_ context.Context, turn OrchestrationTurn) error {
	r.turn = turn
	return r.err
}
func (r *routerTurns) ClaimOrchestrationTurns(context.Context, string, int, time.Duration) ([]OrchestrationTurn, error) {
	return nil, nil
}
func (r *routerTurns) RenewOrchestrationTurnLease(context.Context, string, string, time.Duration) error {
	return nil
}
func (r *routerTurns) CompleteOrchestrationTurn(context.Context, string, string, *OrchestrationDecision, *Failure) (OrchestrationTurn, error) {
	return OrchestrationTurn{}, nil
}

func TestOrchestrationEventRouterCreatesTurnFromConsistentSnapshot(t *testing.T) {
	turns := &routerTurns{}
	repo := routerRepo{input: OrchestrationInput{
		Workflow:   Workflow{ID: "wf", Version: 7, CurrentPlanRevision: 3},
		Tasks:      []Task{{ID: "task-1", Version: 4}},
		Executions: []Execution{{ID: "exec-1", Version: 9}, {ID: "exec-2", Version: 2}},
	}}
	router := OrchestrationEventRouter{Repository: repo, Turns: turns, NewID: func() (string, error) { return "turn-1", nil }}
	err := router.PublishWorkflowEvent(context.Background(), WorkflowEvent{ID: "evt-1", WorkflowID: "wf", Type: EventExecutionCompleted})
	if err != nil {
		t.Fatal(err)
	}
	if turns.turn.ObservedVersion != 7 || turns.turn.ObservedPlanRevision != 3 || turns.turn.TriggerEventID != "evt-1" {
		t.Fatalf("unexpected turn: %+v", turns.turn)
	}
	if turns.turn.ObservedTaskVersions["task-1"] != 4 || turns.turn.ObservedExecutionVersions["exec-1"] != 9 || turns.turn.ObservedExecutionVersions["exec-2"] != 2 {
		t.Fatalf("turn did not capture task/execution versions: %+v", turns.turn)
	}
}
func TestOrchestrationEventRouterKeepsEventRetryableWhenTurnActive(t *testing.T) {
	turns := &routerTurns{err: ErrOrchestrationTurnActive}
	router := OrchestrationEventRouter{Repository: routerRepo{}, Turns: turns, NewID: func() (string, error) { return "turn", nil }}
	err := router.PublishWorkflowEvent(context.Background(), WorkflowEvent{ID: "evt", WorkflowID: "wf", Type: EventTaskCompleted})
	if !errors.Is(err, ErrOrchestrationTurnActive) {
		t.Fatalf("got %v", err)
	}
}
func TestOrchestrationEventRouterIgnoresNonDecisionEvents(t *testing.T) {
	turns := &routerTurns{}
	router := OrchestrationEventRouter{Turns: turns}
	if err := router.PublishWorkflowEvent(context.Background(), WorkflowEvent{ID: "evt", WorkflowID: "wf", Type: EventTaskProgress}); err != nil {
		t.Fatal(err)
	}
	if turns.turn.ID != "" {
		t.Fatal("unexpected turn for progress event")
	}
}

func TestOrchestrationEventRouterCreatesTurnForInteractionRequired(t *testing.T) {
	turns := &routerTurns{}
	router := OrchestrationEventRouter{
		Repository: routerRepo{input: OrchestrationInput{Workflow: Workflow{ID: "wf", Version: 3, CurrentPlanRevision: 1}}},
		Turns:      turns,
		NewID:      func() (string, error) { return "turn-interaction", nil },
	}
	if err := router.PublishWorkflowEvent(context.Background(), WorkflowEvent{ID: "interaction-event", WorkflowID: "wf", Type: EventInteractionRequired}); err != nil {
		t.Fatal(err)
	}
	if turns.turn.ID != "turn-interaction" {
		t.Fatalf("interaction-required event did not create an orchestration turn: %+v", turns.turn)
	}
}
