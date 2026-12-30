// Package task 定义 dispatcher 的任务模型与状态机。
package task

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// Kind 任务类型：隔离要求与产物形态由它决定。
type Kind string

const (
	// KindCode 代码任务：必须在 git 仓库中派发，worktree 硬性隔离，
	// 产物为 BaseCommit..HEAD 的 commit 清单。
	KindCode Kind = "code"
	// KindGeneral 非代码任务（文档/调研/分析）：免 git、免 worktree，
	// 产物为 worker 自述/产出文件。
	KindGeneral Kind = "general"
)

func ValidKind(k Kind) bool { return k == KindCode || k == KindGeneral }

// Status 任务生命周期状态。Task 表达工作是否完成，不表达 Agent 是否正在运行。
type Status string

const (
	StatusCreated   Status = "created"
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
)

// Terminal 终态不再迁移。
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCancelled
}

// transitions 合法的状态迁移表。
var transitions = map[Status][]Status{
	StatusCreated: {StatusQueued},
	StatusQueued:  {StatusRunning, StatusFailed, StatusCancelled},
	StatusRunning: {StatusCompleted, StatusFailed, StatusCancelled},
}

// legacyStatuses 旧模型状态到新枚举的只读兼容映射（T038 迁移期使用，不重写旧记录）。
var legacyStatuses = map[Status]Status{
	"dispatching":     StatusRunning,
	"working":         StatusRunning,
	"awaiting_review": StatusRunning,
	"merging":         StatusRunning,
	"done":            StatusCompleted,
	"rejected":        StatusFailed,
}

// ErrInvalidTransition 非法状态迁移。
var ErrInvalidTransition = errors.New("task: invalid status transition")

// ErrTaskTerminal 终态任务不得再开启新的 Execution。
var ErrTaskTerminal = errors.New("task: terminal")

// CanTransition 报告 from → to 是否合法。
func CanTransition(from, to Status) bool {
	for _, next := range transitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// Task 是一次委派执行的全量快照。
type Task struct {
	ID                 string    `json:"id"`
	Source             string    `json:"source"` // "repl" | "acp:<client>"
	FeatureID          string    `json:"feature_id,omitempty"`
	Key                string    `json:"key,omitempty"`            // feature 内任务键（T001…），散任务为空
	DependsOn          []string  `json:"depends_on,omitempty"`     // 同 feature 内依赖的 key
	BlockedReason      string    `json:"blocked_reason,omitempty"` // 仅 queued 且依赖未满足时有值
	DiffStat           string    `json:"diff_stat,omitempty"`      // code 任务合并前的 diff 摘要
	Kind               Kind      `json:"kind"`
	Prompt             string    `json:"prompt"`
	Repo               string    `json:"repo"`          // code 任务必须；general 任务可选（workdir）
	Cwd                []string  `json:"cwd,omitempty"` // 授权工作目录列表；Repo 是首个目录
	Worker             string    `json:"worker"`
	Status             Status    `json:"status"`
	BaseCommit         string    `json:"base_commit,omitempty"`    // 仅 code 任务
	Worktree           string    `json:"worktree,omitempty"`       // 仅 code 任务
	Branch             string    `json:"branch,omitempty"`         // 仅 code 任务
	WorkerSession      string    `json:"worker_session,omitempty"` // worker 侧 ACP 会话 ID（崩溃恢复用）
	Commits            []string  `json:"commits,omitempty"`        // 仅 code 任务
	Error              string    `json:"error,omitempty"`
	ErrorCode          string    `json:"error_code,omitempty"`
	CurrentExecutionID string    `json:"current_execution_id,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
	CompletedAt        time.Time `json:"completed_at,omitempty"`
	ExpiresAt          time.Time `json:"expires_at,omitempty"` // 预留：审批/提问超时策略落地前无人赋值（暂无超时，决策 2026-09-19）
}

// NewID 生成 task_<16hex>。
func NewID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("task: rand: " + err.Error())
	}
	return "task_" + hex.EncodeToString(b[:])
}

// Transition 迁移状态并刷新 UpdatedAt；终态与非法迁移报错。
func (t *Task) Transition(to Status) error {
	if t.Status.Terminal() {
		return fmt.Errorf("%w: %s is terminal", ErrTaskTerminal, t.Status)
	}
	if !CanTransition(t.Status, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, t.Status, to)
	}
	t.Status = to
	t.UpdatedAt = time.Now()
	if to.Terminal() && t.CompletedAt.IsZero() {
		t.CompletedAt = t.UpdatedAt
	}
	return nil
}

// Queue 把新建任务推进到待调度队列。
func (t *Task) Queue() error { return t.Transition(StatusQueued) }

// CanStartExecution 校验任务是否还能开启新的 Execution。
func (t *Task) CanStartExecution() error {
	if t.Status.Terminal() {
		return fmt.Errorf("%w: %s", ErrTaskTerminal, t.Status)
	}
	return nil
}

// StartExecution 启动第一次执行：QUEUED → RUNNING 并记录当前 Execution 引用。
func (t *Task) StartExecution(executionID string) error {
	if executionID == "" {
		return errors.New("task: execution id is required")
	}
	if err := t.CanStartExecution(); err != nil {
		return err
	}
	if t.Status != StatusQueued {
		return fmt.Errorf("%w: start execution requires queued task, got %s", ErrInvalidTransition, t.Status)
	}
	if err := t.Transition(StatusRunning); err != nil {
		return err
	}
	t.CurrentExecutionID = executionID
	return nil
}

// SwitchExecution 在保持 RUNNING 的前提下切换当前 Execution（重试新建 Execution 时使用）。
func (t *Task) SwitchExecution(executionID string) error {
	if executionID == "" {
		return errors.New("task: execution id is required")
	}
	if err := t.CanStartExecution(); err != nil {
		return err
	}
	if t.Status != StatusRunning {
		return fmt.Errorf("%w: switch execution requires running task, got %s", ErrInvalidTransition, t.Status)
	}
	t.CurrentExecutionID = executionID
	t.UpdatedAt = time.Now()
	return nil
}

// Complete RUNNING → COMPLETED。
func (t *Task) Complete() error {
	if err := t.Transition(StatusCompleted); err != nil {
		return err
	}
	return nil
}

// FailWithCode 把任务落 failed 并记录结构化错误码与原因。
func (t *Task) FailWithCode(code, reason string) error {
	if err := t.Transition(StatusFailed); err != nil {
		return err
	}
	t.ErrorCode = code
	t.Error = reason
	t.UpdatedAt = time.Now()
	return nil
}

// Cancel 把任务落 cancelled。
func (t *Task) Cancel() error { return t.Transition(StatusCancelled) }

// FailInto 迁移到 failed 并记录原因；已在 failed 终态时只补记错误，便于崩溃恢复路径复用。
func (t *Task) FailInto(reason string) error {
	if !t.Status.Terminal() {
		if err := t.FailWithCode("", reason); err != nil {
			return err
		}
	}
	t.Error = reason
	t.UpdatedAt = time.Now()
	return nil
}
