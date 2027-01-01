package workflow

import (
	"context"
	"time"
)

// QueuedWorkflowAction is a durable decision action awaiting execution.
type QueuedWorkflowAction struct {
	QueueID    string
	WorkflowID string
	TurnID     string
	Action     WorkflowAction
	Attempts   int
}

// WorkflowActionQueueRepository guarantees cross-process claiming with leases.
type WorkflowActionQueueRepository interface {
	ClaimWorkflowActions(context.Context, string, int, time.Duration) ([]QueuedWorkflowAction, error)
	RenewWorkflowActionLease(context.Context, string, string, time.Duration) error
	CompleteWorkflowAction(context.Context, string, string) error
	ReleaseWorkflowAction(context.Context, string, string, time.Duration) error
}
