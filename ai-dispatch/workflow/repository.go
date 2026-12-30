package workflow

import (
	"context"
	"errors"
	"time"
)

var (
	ErrWorkflowNotFound           = errors.New("workflow: workflow not found")
	ErrPlanNotFound               = errors.New("workflow: plan not found")
	ErrTaskStateConflict          = errors.New("workflow: task state changed while applying plan revision")
	ErrWorkflowVersionConflict    = errors.New("workflow: workflow version conflict")
	ErrTaskVersionConflict        = errors.New("workflow: task version conflict")
	ErrExecutionVersionConflict   = errors.New("workflow: execution version conflict")
	ErrTaskNotFound               = errors.New("workflow: task not found")
	ErrExecutionNotFound          = errors.New("workflow: execution not found")
	ErrActiveExecutionExists      = errors.New("workflow: task already has an active execution")
	ErrTaskIDAlreadyUsed          = errors.New("workflow: task id was already used in this workflow")
	ErrTaskNotInCurrentPlan       = errors.New("workflow: task is not in the current plan")
	ErrTaskHasActiveExecution     = errors.New("workflow: task still has an active execution")
	ErrOrchestrationTurnActive    = errors.New("workflow: orchestration turn already active")
	ErrOrchestrationTurnNotFound  = errors.New("workflow: orchestration turn not found")
	ErrOrchestrationTurnLeaseLost = errors.New("workflow: orchestration turn lease lost")
	ErrOrchestrationSnapshotStale = errors.New("workflow: orchestration snapshot is stale")
	ErrWorkflowEventNotFound      = errors.New("workflow: trigger event not found")
	ErrActionIdempotencyConflict  = errors.New("workflow: action idempotency key reused with a different request")
	ErrActionInProgress           = errors.New("workflow: action is already in progress")
	ErrActionLeaseLost            = errors.New("workflow: action idempotency lease lost")
)

// TaskStateSnapshot is the part of Task state that plan mutation must observe.
// Version must change whenever Status changes.
type TaskStateSnapshot struct {
	Status  TaskStatus
	Version int64
}

// PlanState is a consistent read of the current plan and the task states that
// belong to it. Implementations must not return a plan and task states from
// different transactional snapshots.
type PlanState struct {
	Current    PlanRevision
	TaskStates map[string]TaskStateSnapshot
}

// WorkflowRepository contains durable read operations used by Application and
// Orchestration services. It returns consistent snapshots, not mutable handles.
type WorkflowRepository interface {
	PlanRevision(context.Context, string, int64) (PlanRevision, error)
	PlanRevisionHistory(context.Context, string, int64, int) ([]PlanRevision, error)
	LoadOrchestrationInput(context.Context, string, string) (OrchestrationInput, error)
	EventsAfter(context.Context, string, int64, int) ([]WorkflowEvent, error)
	RecoverableExecutions(context.Context, int) ([]Execution, error)
}

// WorkflowCommandRepository owns durable commands and the Workflow UoW.
// Runtime side effects must happen after these methods commit.
type WorkflowCommandRepository interface {
	WorkflowUnitOfWork
	CreateWorkflow(context.Context, Feature, Workflow, WorkflowPlan) error
	TransitionWorkflowStatus(context.Context, string, int64, WorkflowStatus, string, string) (Workflow, error)
	TransitionTaskStatus(context.Context, string, string, int64, TaskStatus, string, string) (Task, error)
	CreateExecution(context.Context, string, string, int64, Execution, string, string) (Execution, Task, error)
	TransitionExecutionStatus(context.Context, string, string, string, int64, ExecutionStatus, string, string) (Execution, error)
}

// WorkflowOutboxRepository provides cross-process event leasing and acking.
type WorkflowOutboxRepository interface {
	ClaimOutbox(context.Context, string, int, time.Duration) ([]WorkflowEvent, error)
	MarkOutboxPublished(context.Context, string, string) error
	ReleaseOutbox(context.Context, string, string) error
	ReleaseOutboxAfter(context.Context, string, string, time.Duration) error
}

// WorkflowOrchestrationRepository persists OrchestrationTurn work so multiple
// daemon workers can claim and recover turns after lease expiry.
type WorkflowOrchestrationRepository interface {
	CreateOrchestrationTurn(context.Context, OrchestrationTurn) error
	ClaimOrchestrationTurns(context.Context, string, int, time.Duration) ([]OrchestrationTurn, error)
	CompleteOrchestrationTurn(context.Context, string, string, *OrchestrationDecision, *Failure) (OrchestrationTurn, error)
}

// ActionIdempotencyRecord is the durable outcome/lease for one WorkflowAction.
type ActionIdempotencyRecord struct {
	Scope       string
	Key         string
	RequestHash string
	Status      string
	Response    []byte
	Attempts    int
}

// WorkflowActionIdempotencyRepository prevents repeated side effects when an
// OrchestrationTurn is retried or reclaimed after a process crash.
type WorkflowActionIdempotencyRepository interface {
	BeginAction(context.Context, string, string, string, string, time.Duration) (ActionIdempotencyRecord, bool, error)
	CompleteAction(context.Context, string, string, string, []byte) error
	ReleaseAction(context.Context, string, string, string) error
}
