package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type OrchestrationTurnStatus string

const (
	OrchestrationTurnPending   OrchestrationTurnStatus = "pending"
	OrchestrationTurnRunning   OrchestrationTurnStatus = "running"
	OrchestrationTurnCompleted OrchestrationTurnStatus = "completed"
	OrchestrationTurnFailed    OrchestrationTurnStatus = "failed"
	OrchestrationTurnStale     OrchestrationTurnStatus = "stale"
)

type WorkflowActionType string

const (
	ActionStartWorkflow      WorkflowActionType = "start_workflow"
	ActionChangePlan         WorkflowActionType = "change_plan"
	ActionDispatchTask       WorkflowActionType = "dispatch_task"
	ActionRetryExecution     WorkflowActionType = "retry_execution"
	ActionResumeExecution    WorkflowActionType = "resume_execution"
	ActionCompleteTask       WorkflowActionType = "complete_task"
	ActionFailTask           WorkflowActionType = "fail_task"
	ActionRequestInteraction WorkflowActionType = "request_interaction"
	ActionDeliverArtifact    WorkflowActionType = "deliver_artifact"
	ActionCompleteWorkflow   WorkflowActionType = "complete_workflow"
	ActionFailWorkflow       WorkflowActionType = "fail_workflow"
	ActionWait               WorkflowActionType = "wait"
)

type OrchestrationTurn struct {
	ID                        string                  `json:"id"`
	WorkflowID                string                  `json:"workflow_id"`
	TriggerEventID            string                  `json:"trigger_event_id"`
	ObservedVersion           int64                   `json:"observed_version"`
	ObservedPlanRevision      int64                   `json:"observed_plan_revision"`
	ObservedTaskVersions      map[string]int64        `json:"observed_task_versions,omitempty"`
	ObservedExecutionVersions map[string]int64        `json:"observed_execution_versions,omitempty"`
	Status                    OrchestrationTurnStatus `json:"status"`
	Decision                  *OrchestrationDecision  `json:"decision,omitempty"`
	Failure                   *Failure                `json:"failure,omitempty"`
	StartedAt                 *time.Time              `json:"started_at,omitempty"`
	FinishedAt                *time.Time              `json:"finished_at,omitempty"`
	CreatedAt                 time.Time               `json:"created_at"`
}

type OrchestrationDecision struct {
	Actions       []WorkflowAction `json:"actions"`
	Reason        string           `json:"reason,omitempty"`
	PolicyVersion string           `json:"policy_version,omitempty"`
}

// WorkflowAction is a discriminated command envelope. Only fields relevant to
// Type should be populated; the application-layer validator enforces that
// contract before dispatching an action to its owning domain service.
type WorkflowAction struct {
	ID                   string              `json:"id"`
	Type                 WorkflowActionType  `json:"type"`
	IdempotencyKey       string              `json:"idempotency_key"`
	TaskID               string              `json:"task_id,omitempty"`
	ExecutionID          string              `json:"execution_id,omitempty"`
	PlanChange           *PlanChangeSet      `json:"plan_change,omitempty"`
	TaskSpec             *TaskSpec           `json:"task_spec,omitempty"`
	TaskResult           *TaskResult         `json:"task_result,omitempty"`
	Failure              *Failure            `json:"failure,omitempty"`
	Interaction          *InteractionRequest `json:"interaction,omitempty"`
	Artifact             *Artifact           `json:"artifact,omitempty"`
	Reason               string              `json:"reason,omitempty"`
	DispatchConstraints  DispatchConstraints `json:"dispatch_constraints,omitempty"`
	ExpectedPlanRevision int64               `json:"expected_plan_revision,omitempty"`
}

type InteractionRequest struct {
	Type    InteractionType `json:"type"`
	Request map[string]any  `json:"request,omitempty"`
}

type WorkflowEventType string

const (
	EventFeatureCreated         WorkflowEventType = "feature.created"
	EventWorkflowCreated        WorkflowEventType = "workflow.created"
	EventWorkflowStarted        WorkflowEventType = "workflow.started"
	EventWorkflowStatusChanged  WorkflowEventType = "workflow.status_changed"
	EventTaskStarted            WorkflowEventType = "task.started"
	EventTaskStatusChanged      WorkflowEventType = "task.status_changed"
	EventTaskProgress           WorkflowEventType = "task.progress"
	EventTaskArtifactAdded      WorkflowEventType = "task.artifact_added"
	EventTaskCompleted          WorkflowEventType = "task.completed"
	EventTaskFailed             WorkflowEventType = "task.failed"
	EventTaskCancelled          WorkflowEventType = "task.cancelled"
	EventExecutionCreated       WorkflowEventType = "execution.created"
	EventExecutionStarted       WorkflowEventType = "execution.started"
	EventExecutionStatusChanged WorkflowEventType = "execution.status_changed"
	EventExecutionCompleted     WorkflowEventType = "execution.completed"
	EventExecutionFailed        WorkflowEventType = "execution.failed"
	EventExecutionCancelled     WorkflowEventType = "execution.cancelled"
	EventInteractionRequired    WorkflowEventType = "interaction.required"
	EventInteractionResolved    WorkflowEventType = "interaction.resolved"
	EventPlanRevised            WorkflowEventType = "workflow.plan_revised"
	EventWorkflowCompleted      WorkflowEventType = "workflow.completed"
	EventWorkflowFailed         WorkflowEventType = "workflow.failed"
	EventWorkflowCancelled      WorkflowEventType = "workflow.cancelled"
)

// WorkflowEvent is a stable business-level event. Runtime protocol events are
// translated before they enter this contract and are never exposed directly.
type WorkflowEvent struct {
	ID            string            `json:"id"`
	Sequence      int64             `json:"sequence"`
	Type          WorkflowEventType `json:"type"`
	FeatureID     string            `json:"feature_id,omitempty"`
	WorkflowID    string            `json:"workflow_id"`
	TaskID        string            `json:"task_id,omitempty"`
	ExecutionID   string            `json:"execution_id,omitempty"`
	InteractionID string            `json:"interaction_id,omitempty"`
	CorrelationID string            `json:"correlation_id,omitempty"`
	CausationID   string            `json:"causation_id,omitempty"`
	PlanRevision  int64             `json:"plan_revision,omitempty"`
	OccurredAt    time.Time         `json:"occurred_at"`
	Data          json.RawMessage   `json:"data,omitempty"`
}

// OrchestrationInput is a consistent read model supplied to an Orchestrator.
type OrchestrationInput struct {
	Feature      Feature
	Workflow     Workflow
	Plan         PlanRevision
	Tasks        []Task
	Executions   []Execution
	Interactions []Interaction
	Trigger      WorkflowEvent
}

var ErrInvalidDecision = errors.New("workflow: invalid orchestration decision")

// ValidateDecision checks the action envelope before any side effect is
// executed. Domain-specific authorization and state-transition checks remain
// the responsibility of the command handlers.
func ValidateDecision(decision OrchestrationDecision) error {
	if len(decision.Actions) == 0 {
		return fmt.Errorf("%w: at least one action is required; use ActionWait for an explicit no-op", ErrInvalidDecision)
	}
	seenIDs := make(map[string]struct{}, len(decision.Actions))
	seenKeys := make(map[string]struct{}, len(decision.Actions))
	for index, action := range decision.Actions {
		if action.ID == "" || action.IdempotencyKey == "" {
			return fmt.Errorf("%w: action %d requires id and idempotency key", ErrInvalidDecision, index)
		}
		if _, exists := seenIDs[action.ID]; exists {
			return fmt.Errorf("%w: duplicate action id %q", ErrInvalidDecision, action.ID)
		}
		if _, exists := seenKeys[action.IdempotencyKey]; exists {
			return fmt.Errorf("%w: duplicate idempotency key %q", ErrInvalidDecision, action.IdempotencyKey)
		}
		seenIDs[action.ID] = struct{}{}
		seenKeys[action.IdempotencyKey] = struct{}{}

		valid := false
		switch action.Type {
		case ActionStartWorkflow:
			valid = true
		case ActionChangePlan:
			valid = action.PlanChange != nil
		case ActionDispatchTask, ActionRetryExecution:
			valid = action.TaskID != "" && action.ExpectedPlanRevision > 0
		case ActionResumeExecution:
			valid = action.ExecutionID != ""
		case ActionCompleteTask:
			valid = action.TaskID != "" && action.TaskResult != nil
		case ActionFailTask:
			valid = action.TaskID != "" && action.Failure != nil
		case ActionRequestInteraction:
			valid = action.TaskID != "" && action.Interaction != nil && validInteractionType(action.Interaction.Type) && (action.Interaction.Type != InteractionReview || action.ExecutionID != "")
		case ActionDeliverArtifact:
			valid = action.TaskID != "" && action.Artifact != nil && action.Artifact.URI != ""
		case ActionCompleteWorkflow:
			valid = true
		case ActionFailWorkflow:
			valid = action.Failure != nil
		case ActionWait:
			valid = true
		default:
			return fmt.Errorf("%w: unknown action type %q", ErrInvalidDecision, action.Type)
		}
		if !valid {
			return fmt.Errorf("%w: missing or invalid payload for action %q", ErrInvalidDecision, action.Type)
		}
	}
	return nil
}

func validInteractionType(value InteractionType) bool {
	switch value {
	case InteractionApproval, InteractionReview, InteractionUserInput, InteractionSelection:
		return true
	default:
		return false
	}
}
