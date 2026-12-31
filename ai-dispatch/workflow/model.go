// Package workflow defines the durable, protocol-independent Workflow domain.
// It intentionally contains no ACP, HTTP, daemon, or persistence dependencies.
package workflow

import "time"

type FeatureStatus string

const (
	FeatureAccepted  FeatureStatus = "accepted"
	FeatureActive    FeatureStatus = "active"
	FeatureCompleted FeatureStatus = "completed"
	FeatureFailed    FeatureStatus = "failed"
	FeatureCancelled FeatureStatus = "cancelled"
)

type WorkflowStatus string

const (
	WorkflowCreated   WorkflowStatus = "created"
	WorkflowActive    WorkflowStatus = "active"
	WorkflowWaiting   WorkflowStatus = "waiting"
	WorkflowCompleted WorkflowStatus = "completed"
	WorkflowFailed    WorkflowStatus = "failed"
	WorkflowCancelled WorkflowStatus = "cancelled"
)

type TaskStatus string

const (
	TaskPending    TaskStatus = "pending"
	TaskInProgress TaskStatus = "in_progress"
	TaskCompleted  TaskStatus = "completed"
	TaskFailed     TaskStatus = "failed"
	TaskCancelled  TaskStatus = "cancelled"
)

type ExecutionStatus string

const (
	ExecutionCreated      ExecutionStatus = "created"
	ExecutionStarting     ExecutionStatus = "starting"
	ExecutionStartUnknown ExecutionStatus = "start_unknown"
	ExecutionRunning      ExecutionStatus = "running"
	ExecutionSuspended    ExecutionStatus = "suspended"
	ExecutionSucceeded    ExecutionStatus = "succeeded"
	ExecutionFailed       ExecutionStatus = "failed"
	ExecutionCancelled    ExecutionStatus = "cancelled"
)

func (s ExecutionStatus) Active() bool {
	return s == ExecutionCreated || s == ExecutionStarting || s == ExecutionStartUnknown || s == ExecutionRunning || s == ExecutionSuspended
}

type InteractionType string

const (
	InteractionApproval  InteractionType = "approval"
	InteractionReview    InteractionType = "review"
	InteractionUserInput InteractionType = "user_input"
	InteractionSelection InteractionType = "selection"
)

type InteractionStatus string

const (
	InteractionPending   InteractionStatus = "pending"
	InteractionResolved  InteractionStatus = "resolved"
	InteractionExpired   InteractionStatus = "expired"
	InteractionCancelled InteractionStatus = "cancelled"
)

type Feature struct {
	ID                string            `json:"id"`
	Title             string            `json:"title"`
	IdempotencyKey    string            `json:"idempotency_key,omitempty"`
	IdempotencyHash   string            `json:"idempotency_hash,omitempty"`
	Description       string            `json:"description,omitempty"`
	Requester         WorkflowRequester `json:"requester"`
	WorkflowIDs       []string          `json:"workflow_ids,omitempty"`
	CurrentWorkflowID string            `json:"current_workflow_id,omitempty"`
	Status            FeatureStatus     `json:"status"`
	CompletionPolicy  CompletionPolicy  `json:"completion_policy,omitempty"`
	Version           int64             `json:"version"`
	CreatedAt         time.Time         `json:"created_at"`
	UpdatedAt         time.Time         `json:"updated_at"`
}

type Workflow struct {
	ID                  string             `json:"id"`
	FeatureID           string             `json:"feature_id"`
	Status              WorkflowStatus     `json:"status"`
	Failure             *Failure           `json:"failure,omitempty"`
	CurrentPlanRevision int64              `json:"current_plan_revision"`
	Orchestrator        OrchestratorConfig `json:"orchestrator"`
	Requester           WorkflowRequester  `json:"requester"`
	Version             int64              `json:"version"`
	CreatedAt           time.Time          `json:"created_at"`
	UpdatedAt           time.Time          `json:"updated_at"`
}

type WorkflowRequester struct {
	PrincipalID   string `json:"principal_id,omitempty"`
	PrincipalType string `json:"principal_type,omitempty"` // agent, user, api_client, cli, system
	CorrelationID string `json:"correlation_id,omitempty"`
	EventMode     string `json:"event_mode,omitempty"` // async, wait, callback
	CallbackRef   string `json:"callback_ref,omitempty"`
}

type OrchestratorConfig struct {
	Strategy       string `json:"strategy,omitempty"` // rule, llm, hybrid
	MaxIterations  int    `json:"max_iterations,omitempty"`
	MaxConcurrency int    `json:"max_concurrency,omitempty"`
	DecisionPolicy string `json:"decision_policy,omitempty"`
}

type CompletionPolicy struct {
	RequiredTaskIDs  []string `json:"required_task_ids,omitempty"`
	OptionalTaskIDs  []string `json:"optional_task_ids,omitempty"`
	AllowFailedTasks bool     `json:"allow_failed_tasks,omitempty"`
}

type FailurePolicy struct {
	MaxRetries  int    `json:"max_retries,omitempty"`
	RetryMode   string `json:"retry_mode,omitempty"`   // same_agent, another_agent, another_runtime
	OnExhausted string `json:"on_exhausted,omitempty"` // fail, wait, require_human
}

type WorkflowPlan struct {
	Tasks            []TaskSpec       `json:"tasks"`
	Dependencies     []TaskDependency `json:"dependencies,omitempty"`
	CompletionPolicy CompletionPolicy `json:"completion_policy,omitempty"`
	FailurePolicy    FailurePolicy    `json:"failure_policy,omitempty"`
}

type TaskSpec struct {
	ID                   string   `json:"id"`
	Title                string   `json:"title"`
	Description          string   `json:"description,omitempty"`
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	PreferredAgents      []string `json:"preferred_agents,omitempty"`
	PreferredRuntimes    []string `json:"preferred_runtimes,omitempty"`
	WorkingDirectory     string   `json:"working_directory,omitempty"`
}

type TaskDependency struct {
	TaskID          string `json:"task_id"`
	DependsOnTaskID string `json:"depends_on_task_id"`
}

type PlanRevision struct {
	WorkflowID      string        `json:"workflow_id"`
	Revision        int64         `json:"revision"`
	ParentRevision  int64         `json:"parent_revision,omitempty"`
	Plan            WorkflowPlan  `json:"plan"`
	ChangeSet       PlanChangeSet `json:"change_set,omitempty"`
	CreatedByTurnID string        `json:"created_by_turn_id,omitempty"`
	CreatedAt       time.Time     `json:"created_at"`
}

type Task struct {
	ID                 string      `json:"id"`
	WorkflowID         string      `json:"workflow_id"`
	Title              string      `json:"title"`
	Description        string      `json:"description,omitempty"`
	Status             TaskStatus  `json:"status"`
	CurrentExecutionID string      `json:"current_execution_id,omitempty"`
	Result             *TaskResult `json:"result,omitempty"`
	Failure            *Failure    `json:"failure,omitempty"`
	Version            int64       `json:"version"`
	CreatedAt          time.Time   `json:"created_at"`
	UpdatedAt          time.Time   `json:"updated_at"`
}

type Execution struct {
	ID              string           `json:"id"`
	TaskID          string           `json:"task_id"`
	WorkflowID      string           `json:"workflow_id,omitempty"`
	IdempotencyKey  string           `json:"idempotency_key,omitempty"`
	Sequence        int64            `json:"sequence"`
	PlanRevision    int64            `json:"plan_revision,omitempty"`
	RetryAuthorized bool             `json:"retry_authorized,omitempty"`
	Status          ExecutionStatus  `json:"status"`
	AgentID         string           `json:"agent_id,omitempty"`
	RuntimeID       string           `json:"runtime_id,omitempty"`
	AgentSnapshot   map[string]any   `json:"agent_snapshot,omitempty"`
	RuntimeSnapshot map[string]any   `json:"runtime_snapshot,omitempty"`
	RuntimeHandle   RuntimeHandle    `json:"runtime_handle,omitempty"`
	Result          *ExecutionResult `json:"result,omitempty"`
	Failure         *Failure         `json:"failure,omitempty"`
	Version         int64            `json:"version"`
	CreatedAt       time.Time        `json:"created_at"`
	StartedAt       *time.Time       `json:"started_at,omitempty"`
	FinishedAt      *time.Time       `json:"finished_at,omitempty"`
}

type RuntimeHandle struct {
	ExecutionID       string `json:"execution_id"`
	RuntimeID         string `json:"runtime_id"`
	ExternalID        string `json:"external_id,omitempty"`
	ExternalSessionID string `json:"external_session_id,omitempty"`
}

type Interaction struct {
	ID             string            `json:"id"`
	WorkflowID     string            `json:"workflow_id"`
	TaskID         string            `json:"task_id,omitempty"`
	ExecutionID    string            `json:"execution_id,omitempty"`
	Type           InteractionType   `json:"type"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Status         InteractionStatus `json:"status"`
	Request        map[string]any    `json:"request,omitempty"`
	Response       map[string]any    `json:"response,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	ResolvedAt     *time.Time        `json:"resolved_at,omitempty"`
}

type ExecutionResult struct {
	Summary    string          `json:"summary,omitempty"`
	Output     map[string]any  `json:"output,omitempty"`
	Artifacts  []Artifact      `json:"artifacts,omitempty"`
	Usage      *ExecutionUsage `json:"usage,omitempty"`
	StartedAt  *time.Time      `json:"started_at,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

type TaskResult struct {
	Summary          string     `json:"summary,omitempty"`
	Artifacts        []Artifact `json:"artifacts,omitempty"`
	AcceptanceStatus string     `json:"acceptance_status,omitempty"`
}

type WorkflowResult struct {
	WorkflowID  string           `json:"workflow_id"`
	Status      WorkflowStatus   `json:"status"`
	Summary     string           `json:"summary,omitempty"`
	TaskResults []TaskResultItem `json:"task_results,omitempty"`
	Artifacts   []Artifact       `json:"artifacts,omitempty"`
	Failure     *Failure         `json:"failure,omitempty"`
}

type FeatureResult struct {
	FeatureID string           `json:"feature_id"`
	Status    FeatureStatus    `json:"status"`
	Summary   string           `json:"summary,omitempty"`
	Workflows []WorkflowResult `json:"workflows,omitempty"`
}

type TaskResultItem struct {
	TaskID  string      `json:"task_id"`
	Result  *TaskResult `json:"result,omitempty"`
	Failure *Failure    `json:"failure,omitempty"`
}

type Artifact struct {
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	URI       string `json:"uri"`
	MediaType string `json:"media_type,omitempty"`
	Digest    string `json:"digest,omitempty"`
}

type ExecutionUsage struct {
	InputTokens  int64 `json:"input_tokens,omitempty"`
	OutputTokens int64 `json:"output_tokens,omitempty"`
	CostMicros   int64 `json:"cost_micros,omitempty"`
}

type Failure struct {
	Class     string `json:"class"` // dispatch, execution, delivery, acceptance
	Code      string `json:"code,omitempty"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable,omitempty"`
}
