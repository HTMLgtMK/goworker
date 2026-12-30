package task

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// ExecutionStatus 一次执行过程的运行状态。
type ExecutionStatus string

const (
	ExecutionCreated   ExecutionStatus = "created"
	ExecutionRunning   ExecutionStatus = "running"
	ExecutionSuspended ExecutionStatus = "suspended"
	ExecutionCompleted ExecutionStatus = "completed"
	ExecutionFailed    ExecutionStatus = "failed"
	ExecutionCancelled ExecutionStatus = "cancelled"
)

// Terminal 终态不再迁移。
func (s ExecutionStatus) Terminal() bool {
	return s == ExecutionCompleted || s == ExecutionFailed || s == ExecutionCancelled
}

var executionTransitions = map[ExecutionStatus][]ExecutionStatus{
	ExecutionCreated:   {ExecutionRunning, ExecutionFailed, ExecutionCancelled},
	ExecutionRunning:   {ExecutionSuspended, ExecutionCompleted, ExecutionFailed, ExecutionCancelled},
	ExecutionSuspended: {ExecutionRunning, ExecutionCompleted, ExecutionFailed, ExecutionCancelled},
}

// ErrInvalidExecutionTransition 非法 Execution 状态迁移。
var ErrInvalidExecutionTransition = errors.New("execution: invalid status transition")

// ErrExecutionTerminal Execution 已结束，不能再处理其 Interaction。
var ErrExecutionTerminal = errors.New("execution: terminal")

// CanTransitionExecution 报告 Execution 状态迁移是否合法。
func CanTransitionExecution(from, to ExecutionStatus) bool {
	for _, next := range executionTransitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// Execution 是一次 Agent 执行过程的快照。一个 Task 可有多个 Execution；
// 恢复沿用原 ID，重试创建新的 Execution。
type Execution struct {
	ID               string          `json:"id"`
	TaskID           string          `json:"task_id"`
	Sequence         int             `json:"sequence"`
	Status           ExecutionStatus `json:"status"`
	RuntimeType      string          `json:"runtime_type,omitempty"`
	RuntimeSessionID string          `json:"runtime_session_id,omitempty"`
	ContextID        string          `json:"context_id,omitempty"`
	StartedAt        time.Time       `json:"started_at,omitempty"`
	CompletedAt      time.Time       `json:"completed_at,omitempty"`
	Error            string          `json:"error,omitempty"`
	ErrorCode        string          `json:"error_code,omitempty"`
	Version          int             `json:"version,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

// NewExecutionID 生成 exec_<16hex>。
func NewExecutionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("execution: rand: " + err.Error())
	}
	return "exec_" + hex.EncodeToString(b[:])
}

// NewExecution 创建一次新的未启动 Execution。
func NewExecution(taskID string, sequence int, runtimeType string) Execution {
	now := time.Now()
	return Execution{
		ID:          NewExecutionID(),
		TaskID:      taskID,
		Sequence:    sequence,
		Status:      ExecutionCreated,
		RuntimeType: runtimeType,
		CreatedAt:   now,
		UpdatedAt:   now,
		Version:     1,
	}
}

// NewRetryExecution 为重试创建新 Execution（不复用已终止的 Execution）。
func NewRetryExecution(previous Execution) Execution {
	return NewExecution(previous.TaskID, previous.Sequence+1, previous.RuntimeType)
}

// NextExecutionSequence 返回某个任务下一个可用的 Execution 序号。
func NextExecutionSequence(existing []Execution) int {
	max := 0
	for _, exec := range existing {
		if exec.Sequence > max {
			max = exec.Sequence
		}
	}
	return max + 1
}

// Transition 迁移 Execution 状态并刷新时间与版本。
func (e *Execution) Transition(to ExecutionStatus) error {
	if e.Status.Terminal() {
		return fmt.Errorf("%w: %s is terminal", ErrInvalidExecutionTransition, e.Status)
	}
	if !CanTransitionExecution(e.Status, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidExecutionTransition, e.Status, to)
	}
	e.Status = to
	e.UpdatedAt = time.Now()
	if e.Version == 0 {
		e.Version = 1
	}
	e.Version++
	if to == ExecutionRunning && e.StartedAt.IsZero() {
		e.StartedAt = e.UpdatedAt
	}
	if to.Terminal() {
		e.CompletedAt = e.UpdatedAt
	}
	return nil
}

// AcceptsInteractionResponse 校验该 Execution 是否还能处理 Interaction 响应。
func (e Execution) AcceptsInteractionResponse() error {
	if e.Status.Terminal() {
		return fmt.Errorf("%w: %s", ErrExecutionTerminal, e.Status)
	}
	return nil
}

// SetRuntimeSession 记录 Runtime 侧会话 ID，供恢复沿用（版本前进以通过 store CAS）。
func (e *Execution) SetRuntimeSession(sessionID string) error {
	if e.Status.Terminal() {
		return fmt.Errorf("%w: %s", ErrExecutionTerminal, e.Status)
	}
	e.RuntimeSessionID = sessionID
	e.UpdatedAt = time.Now()
	if e.Version == 0 {
		e.Version = 1
	}
	e.Version++
	return nil
}

// FailWithCode 迁移到 failed 并记录错误；终态已失败时只补记错误。
func (e *Execution) FailWithCode(code, reason string) error {
	if !e.Status.Terminal() {
		if err := e.Transition(ExecutionFailed); err != nil {
			return err
		}
	}
	if e.Status == ExecutionFailed {
		e.ErrorCode = code
		e.Error = reason
	}
	e.UpdatedAt = time.Now()
	return nil
}

// CancelPendingInteractions 在 Execution 结束时取消其未完成的 Interaction。
// 返回错误时保证不修改入参。
func CancelPendingInteractions(exec Execution, pending []*Interaction) error {
	if err := exec.AcceptsInteractionResponse(); err == nil {
		return fmt.Errorf("execution %s is still %s; cannot cancel its interactions", exec.ID, exec.Status)
	}
	for _, item := range pending {
		if item == nil || item.Status != InteractionPending {
			continue
		}
		if item.ExecutionID != exec.ID {
			return fmt.Errorf("interaction %s belongs to execution %s, not %s", item.ID, item.ExecutionID, exec.ID)
		}
		if _, err := item.Settle(InteractionCancelled, nil, ""); err != nil {
			return err
		}
	}
	return nil
}
