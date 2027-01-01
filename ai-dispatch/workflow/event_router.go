package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// OrchestrationEventRouter converts committed business events into durable
// OrchestrationTurns. Returning ErrOrchestrationTurnActive keeps the Outbox
// message retryable; the event is not silently discarded while a turn runs.
type OrchestrationEventRouter struct {
	Repository WorkflowRepository
	Turns      WorkflowOrchestrationRepository
	NewID      WorkflowIDGenerator
}

func (r *OrchestrationEventRouter) PublishWorkflowEvent(ctx context.Context, event WorkflowEvent) error {
	if !requiresOrchestration(event.Type) {
		return nil
	}
	if r.Repository == nil || r.Turns == nil || r.NewID == nil {
		return errors.New("workflow: orchestration event router is not configured")
	}
	input, err := r.Repository.LoadOrchestrationInput(ctx, event.WorkflowID, event.ID)
	if err != nil {
		return fmt.Errorf("workflow: load event observation: %w", err)
	}
	id, err := r.NewID()
	if err != nil {
		return err
	}
	taskVersions := make(map[string]int64, len(input.Tasks))
	for _, task := range input.Tasks {
		taskVersions[task.ID] = task.Version
	}
	executionVersions := make(map[string]int64, len(input.Executions))
	for _, execution := range input.Executions {
		executionVersions[execution.ID] = execution.Version
	}
	turn := OrchestrationTurn{ID: id, WorkflowID: event.WorkflowID, TriggerEventID: event.ID, ObservedVersion: input.Workflow.Version, ObservedPlanRevision: input.Workflow.CurrentPlanRevision, ObservedTaskVersions: taskVersions, ObservedExecutionVersions: executionVersions, Status: OrchestrationTurnPending, CreatedAt: time.Now().UTC()}
	if err := r.Turns.CreateOrchestrationTurn(ctx, turn); err != nil {
		return err
	}
	return nil
}
func requiresOrchestration(t WorkflowEventType) bool {
	switch t {
	case EventWorkflowCreated, EventWorkflowStarted, EventTaskStarted, EventTaskStatusChanged, EventTaskCompleted, EventTaskFailed, EventTaskCancelled, EventTaskArtifactAdded, EventExecutionStatusChanged, EventExecutionCompleted, EventExecutionFailed, EventExecutionCancelled, EventInteractionRequired, EventInteractionResolved, EventPlanRevised:
		return true
	default:
		return false
	}
}

var _ WorkflowEventSink = (*OrchestrationEventRouter)(nil)
