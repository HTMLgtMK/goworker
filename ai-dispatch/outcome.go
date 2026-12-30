package dispatch

import (
	"context"
	"encoding/json"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// InteractionRequest is the runtime's request to suspend an execution and wait
// for external participation. Dispatcher turns it into a persisted Interaction.
type InteractionRequest struct {
	Type        task.InteractionType `json:"type"`
	RequestedBy string               `json:"requested_by,omitempty"`
	Assignee    string               `json:"assignee,omitempty"`
	Payload     json.RawMessage      `json:"payload,omitempty"`
}

// ExecutionResult is the collected result of a completed execution.
type ExecutionResult struct {
	StopReason string   `json:"stop_reason,omitempty"`
	Commits    []string `json:"commits,omitempty"`
	DiffStat   string   `json:"diff_stat,omitempty"`
}

// ExecutionError is the structured failure of an execution.
type ExecutionError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

// DispatchOutcome is the sealed union of runtime execution outcomes.
type DispatchOutcome interface {
	dispatchOutcome()
}

// ContinueOutcome: the execution continues running.
type ContinueOutcome struct {
	ExecutionID string
}

// SuspendOutcome: the runtime waits for external participation.
type SuspendOutcome struct {
	ExecutionID string
	Request     InteractionRequest
}

// CompleteOutcome: the execution finished its work.
type CompleteOutcome struct {
	ExecutionID string
	Result      ExecutionResult
}

// FailOutcome: the execution failed.
type FailOutcome struct {
	ExecutionID string
	Error       ExecutionError
}

func (ContinueOutcome) dispatchOutcome() {}
func (SuspendOutcome) dispatchOutcome()  {}
func (CompleteOutcome) dispatchOutcome() {}
func (FailOutcome) dispatchOutcome()     {}

// OutcomeKind returns a stable label for an outcome (events/logging/tests).
func OutcomeKind(outcome DispatchOutcome) string {
	switch outcome.(type) {
	case ContinueOutcome:
		return "continue"
	case SuspendOutcome:
		return "suspend"
	case CompleteOutcome:
		return "complete"
	case FailOutcome:
		return "fail"
	default:
		return ""
	}
}

// ExecutionRequest starts a new execution for a task on an AgentRuntime.
type ExecutionRequest struct {
	TaskID      string
	ExecutionID string
	Worker      WorkerSpec
	Prompt      string
	Workdir     string
	SessionID   string
}

// ExecutionResumeRequest resumes a suspended execution (same execution ID).
type ExecutionResumeRequest struct {
	TaskID        string
	ExecutionID   string
	InteractionID string
	Response      json.RawMessage
	Worker        WorkerSpec
	Prompt        string
	Workdir       string
	SessionID     string
}

// AgentRuntime abstracts the execution backend. ACP is one adapter; other
// runtimes implement the same three-method contract.
type AgentRuntime interface {
	Start(ctx context.Context, request ExecutionRequest) (DispatchOutcome, error)
	Resume(ctx context.Context, request ExecutionResumeRequest) (DispatchOutcome, error)
	Cancel(ctx context.Context, executionID string) error
}
