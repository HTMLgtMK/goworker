package workflow

import (
	"context"
	"errors"
	"time"
)

var (
	ErrWorkflowNotFound            = errors.New("workflow: workflow not found")
	ErrPlanNotFound                = errors.New("workflow: plan not found")
	ErrTaskStateConflict           = errors.New("workflow: task state changed while applying plan revision")
	ErrWorkflowVersionConflict     = errors.New("workflow: workflow version conflict")
	ErrTaskVersionConflict         = errors.New("workflow: task version conflict")
	ErrExecutionVersionConflict    = errors.New("workflow: execution version conflict")
	ErrTaskNotFound                = errors.New("workflow: task not found")
	ErrExecutionNotFound           = errors.New("workflow: execution not found")
	ErrActiveExecutionExists       = errors.New("workflow: task already has an active execution")
	ErrTaskIDAlreadyUsed           = errors.New("workflow: task id was already used in this workflow")
	ErrTaskNotInCurrentPlan        = errors.New("workflow: task is not in the current plan")
	ErrTaskHasActiveExecution      = errors.New("workflow: task still has an active execution")
	ErrTaskHasPendingInteraction   = errors.New("workflow: task has a pending interaction")
	ErrTaskNotActive               = errors.New("workflow: task is not active for this operation")
	ErrOrchestrationTurnActive     = errors.New("workflow: orchestration turn already active")
	ErrOrchestrationTurnNotFound   = errors.New("workflow: orchestration turn not found")
	ErrOrchestrationTurnLeaseLost  = errors.New("workflow: orchestration turn lease lost")
	ErrOrchestrationSnapshotStale  = errors.New("workflow: orchestration snapshot is stale")
	ErrWorkflowEventNotFound       = errors.New("workflow: trigger event not found")
	ErrActionIdempotencyConflict   = errors.New("workflow: action idempotency key reused with a different request")
	ErrActionNotApplied            = errors.New("workflow: action was safely skipped because its preconditions are no longer met")
	ErrActionInProgress            = errors.New("workflow: action is already in progress")
	ErrActionLeaseLost             = errors.New("workflow: action idempotency lease lost")
	ErrActionDeadLettered          = errors.New("workflow: action exceeded retry limit and was dead-lettered")
	ErrWorkflowHasActiveExecutions = errors.New("workflow: workflow still has active executions")
	ErrWorkflowCompletionNotReady  = errors.New("workflow: workflow completion conditions are not satisfied")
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

// WorkflowRecoveryRepository provides database-backed cross-process leases for
// execution reconciliation. A process must hold the lease before inspecting or
// resuming an external runtime execution.
type WorkflowRecoveryRepository interface {
	ClaimRecoverableExecutions(context.Context, string, int, time.Duration) ([]Execution, error)
	RenewRecoveryClaim(context.Context, string, string, time.Duration) error
	ReleaseRecoveryClaim(context.Context, string, string) error
}

// WorkflowCommandRepository owns durable commands and the Workflow UoW.
// Runtime side effects must happen after these methods commit.
type WorkflowCommandRepository interface {
	WorkflowUnitOfWork
	CreateWorkflow(context.Context, Feature, Workflow, WorkflowPlan) error
	TransitionWorkflowStatus(context.Context, string, int64, WorkflowStatus, string, string) (Workflow, error)
	TransitionWorkflowStatusWithFailure(context.Context, string, int64, WorkflowStatus, *Failure, string, string) (Workflow, error)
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
	RenewOrchestrationTurnLease(context.Context, string, string, time.Duration) error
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
	RenewActionLease(context.Context, string, string, string, time.Duration) error
	CompleteAction(context.Context, string, string, string, []byte) error
	ReleaseAction(context.Context, string, string, string) error
}

// ExecutionStartRepository persists the runtime acknowledgement and handle
// before the execution is considered running.
type ExecutionStartRepository interface {
	AcknowledgeExecutionStart(context.Context, string, string, string, int64, RuntimeHandle, string, string) (Execution, error)
}

// InteractionCommandRepository persists HITL interactions independently from
// Task and Execution lifecycle states.
type InteractionCommandRepository interface {
	CreateInteraction(context.Context, Interaction, string, string) (Interaction, error)
	ResolveInteraction(context.Context, string, string, map[string]any, string, string) (Interaction, error)
}

var (
	ErrInteractionNotFound            = errors.New("workflow: interaction not found")
	ErrInteractionAlreadyResolved     = errors.New("workflow: interaction is not pending")
	ErrInteractionIdempotencyConflict = errors.New("workflow: interaction idempotency key conflicts with existing interaction")
)

var ErrFeatureNotFound = errors.New("workflow: feature not found")

type WorkflowReadRepository interface {
	GetFeature(context.Context, string) (Feature, error)
	GetWorkflow(context.Context, string) (Workflow, error)
	Tasks(context.Context, string) ([]Task, error)
	Interactions(context.Context, string) ([]Interaction, error)
}

type ExecutionOutcomeRepository interface {
	FinishExecution(context.Context, string, string, string, int64, ExecutionStatus, *ExecutionResult, *Failure, string, string) (Execution, error)
}
type TaskOutcomeRepository interface {
	CompleteTask(context.Context, string, string, int64, TaskResult, string, string) (Task, error)
	FailTask(context.Context, string, string, int64, Failure, string, string) (Task, error)
}
type TaskArtifactRepository interface {
	AppendTaskArtifact(context.Context, string, string, int64, Artifact, string, string) (Task, error)
}
type WorkflowEntityQueryRepository interface {
	GetTask(context.Context, string, string) (Task, error)
	GetExecution(context.Context, string, string, string) (Execution, error)
	Executions(context.Context, string) ([]Execution, error)
	GetInteraction(context.Context, string, string) (Interaction, error)
}

type WorkflowExecutionLookup interface {
	GetExecutionByID(context.Context, string, string) (Execution, error)
}

var ErrTaskDependenciesPending = errors.New("workflow: task dependencies are not complete")
var ErrExecutionIdempotencyConflict = errors.New("workflow: execution idempotency key conflicts with existing execution")

type RuntimeEventRepository interface {
	ApplyRuntimeEvent(context.Context, string, string, RuntimeEvent) (Execution, bool, error)
}

type PlanRevisionIdempotencyRepository interface {
	FindPlanRevisionByCreator(context.Context, string, string) (PlanRevision, bool, error)
}

type FeatureIdempotencyRepository interface {
	GetFeatureByIdempotencyKey(context.Context, string) (Feature, error)
}
