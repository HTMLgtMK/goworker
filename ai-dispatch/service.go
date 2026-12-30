package dispatch

import (
	"fmt"
	"sync"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// TaskService 是 Task 生命周期的统一写路径：所有状态迁移经它在锁内完成并落盘，
// 避免插件、调度器、编排器各自为政写出第二条路径。
type TaskService struct {
	mu           sync.Mutex
	store        *task.Store
	executions   *task.ExecutionStore
	interactions *task.InteractionStore
	onStatus     func(t *task.Task, from, to task.Status)
}

// NewTaskService constructs the Task lifecycle service.
func NewTaskService(store *task.Store, executions *task.ExecutionStore, interactions *task.InteractionStore) *TaskService {
	return &TaskService{store: store, executions: executions, interactions: interactions}
}

// SetStatusListener registers the callback fired on persisted status changes.
func (s *TaskService) SetStatusListener(fn func(t *task.Task, from, to task.Status)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onStatus = fn
}

// Get returns the latest task snapshot.
func (s *TaskService) Get(id string) (task.Task, bool) { return s.store.Get(id) }

// Save persists a task snapshot and fires status listener when status changed.
func (s *TaskService) Save(t *task.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.saveLocked(t)
	return err
}

func (s *TaskService) saveLocked(t *task.Task) (task.Task, error) {
	old, exists := s.store.Get(t.ID)
	var err error
	if exists {
		err = s.store.Update(t)
	} else {
		err = s.store.Add(t)
	}
	if err != nil {
		return task.Task{}, err
	}
	if old.Status != t.Status {
		if s.onStatus != nil {
			s.onStatus(t, old.Status, t.Status)
		}
	}
	saved, _ := s.store.Get(t.ID)
	return saved, nil
}

func (s *TaskService) mutate(id string, fn func(*task.Task) error) (task.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.store.Get(id)
	if !ok {
		return task.Task{}, fmt.Errorf("task %s not found", id)
	}
	if err := fn(&t); err != nil {
		return task.Task{}, err
	}
	return s.saveLocked(&t)
}

// Queue transitions a CREATED task to QUEUED.
func (s *TaskService) Queue(id string) (task.Task, error) {
	return s.mutate(id, func(t *task.Task) error { return t.Queue() })
}

// StartExecution transitions a QUEUED task to RUNNING with the execution reference.
func (s *TaskService) StartExecution(taskID, executionID string) (task.Task, error) {
	return s.mutate(taskID, func(t *task.Task) error { return t.StartExecution(executionID) })
}

// SwitchExecution points a RUNNING task at a new (retry) execution.
func (s *TaskService) SwitchExecution(taskID, executionID string) (task.Task, error) {
	return s.mutate(taskID, func(t *task.Task) error { return t.SwitchExecution(executionID) })
}

// Complete transitions a RUNNING task to COMPLETED.
func (s *TaskService) Complete(taskID string) (task.Task, error) {
	return s.mutate(taskID, func(t *task.Task) error { return t.Complete() })
}

// Fail transitions a non-terminal task to FAILED with structured error code.
func (s *TaskService) Fail(taskID, code, reason string) (task.Task, error) {
	return s.mutate(taskID, func(t *task.Task) error { return t.FailWithCode(code, reason) })
}

// Cancel transitions a non-terminal task to CANCELLED.
func (s *TaskService) Cancel(taskID string) (task.Task, error) {
	return s.mutate(taskID, func(t *task.Task) error { return t.Cancel() })
}

// ExecutionCoordinator 管理 Execution 的创建、启动、挂起、恢复、结束与重试。
type ExecutionCoordinator struct {
	mu           sync.Mutex
	executions   *task.ExecutionStore
	interactions *task.InteractionStore
	onEvent      func(DomainEvent)
}

// NewExecutionCoordinator constructs the Execution lifecycle coordinator.
func NewExecutionCoordinator(executions *task.ExecutionStore, interactions *task.InteractionStore) *ExecutionCoordinator {
	return &ExecutionCoordinator{executions: executions, interactions: interactions}
}

// SetEventListener registers the domain-event sink (execution.* events).
func (c *ExecutionCoordinator) SetEventListener(fn func(DomainEvent)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onEvent = fn
}

func (c *ExecutionCoordinator) load(id string) (task.Execution, error) {
	exec, ok := c.executions.Get(id)
	if !ok {
		return task.Execution{}, fmt.Errorf("execution %s not found", id)
	}
	return exec, nil
}

// BeginNew creates a CREATED execution with the next sequence for the task.
func (c *ExecutionCoordinator) BeginNew(taskID, runtimeType string) (task.Execution, error) {
	c.mu.Lock()
	seq := task.NextExecutionSequence(c.executions.FindByTask(taskID))
	exec := task.NewExecution(taskID, seq, runtimeType)
	if err := c.executions.Add(&exec); err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	cb := c.onEvent
	c.mu.Unlock()
	if cb != nil {
		cb(DomainEvent{Type: "execution.created", TaskID: exec.TaskID, ExecutionID: exec.ID, Data: map[string]any{"sequence": exec.Sequence}})
	}
	return exec, nil
}

// Retry creates a new execution after a terminal one (retry never reuses a terminated ID).
func (c *ExecutionCoordinator) Retry(previousID string) (task.Execution, error) {
	c.mu.Lock()
	prev, err := c.load(previousID)
	if err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	if !prev.Status.Terminal() {
		c.mu.Unlock()
		return task.Execution{}, fmt.Errorf("execution %s is %s; only terminal executions can be retried", previousID, prev.Status)
	}
	next := task.NewRetryExecution(prev)
	if err := c.executions.Add(&next); err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	cb := c.onEvent
	c.mu.Unlock()
	if cb != nil {
		cb(DomainEvent{Type: "execution.created", TaskID: next.TaskID, ExecutionID: next.ID, Data: map[string]any{"sequence": next.Sequence, "retryOf": prev.ID}})
	}
	return next, nil
}

// ActiveForTask returns the current non-terminal execution for a task, if any.
func (c *ExecutionCoordinator) ActiveForTask(taskID string) (task.Execution, bool) {
	for _, exec := range c.executions.FindByTask(taskID) {
		if !exec.Status.Terminal() {
			return exec, true
		}
	}
	return task.Execution{}, false
}

// Get returns an execution snapshot.
func (c *ExecutionCoordinator) Get(id string) (task.Execution, bool) { return c.executions.Get(id) }

// ListByTask returns all executions for a task ordered by sequence.
func (c *ExecutionCoordinator) ListByTask(taskID string) []task.Execution {
	return c.executions.FindByTask(taskID)
}

func (c *ExecutionCoordinator) transition(id string, apply func(*task.Execution) error) (task.Execution, error) {
	c.mu.Lock()
	exec, err := c.load(id)
	if err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	before := exec.Version
	prev := exec.Status
	if err := apply(&exec); err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	if exec.Version == before {
		c.mu.Unlock()
		return exec, nil
	}
	if err := c.executions.Save(&exec); err != nil {
		c.mu.Unlock()
		return task.Execution{}, err
	}
	if exec.Status.Terminal() && c.interactions != nil {
		if _, err := c.interactions.CancelPendingForExecution(exec.ID, ""); err != nil {
			c.mu.Unlock()
			return task.Execution{}, err
		}
	}
	cb := c.onEvent
	c.mu.Unlock()
	if cb != nil {
		if evtType := executionEventType(prev, exec.Status); evtType != "" {
			cb(DomainEvent{Type: evtType, TaskID: exec.TaskID, ExecutionID: exec.ID, Data: map[string]any{"status": string(exec.Status)}})
		}
	}
	return exec, nil
}

func executionEventType(prev, next task.ExecutionStatus) string {
	switch next {
	case task.ExecutionRunning:
		if prev == task.ExecutionSuspended {
			return "execution.resumed"
		}
		return "execution.started"
	case task.ExecutionSuspended:
		return "execution.suspended"
	case task.ExecutionCompleted:
		return "execution.completed"
	case task.ExecutionFailed:
		return "execution.failed"
	case task.ExecutionCancelled:
		return "execution.cancelled"
	default:
		return ""
	}
}

// Start transitions CREATED → RUNNING (idempotent on already RUNNING).
func (c *ExecutionCoordinator) Start(id string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error {
		if e.Status == task.ExecutionRunning {
			return nil
		}
		return e.Transition(task.ExecutionRunning)
	})
}

// Suspend transitions RUNNING → SUSPENDED.
func (c *ExecutionCoordinator) Suspend(id string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error { return e.Transition(task.ExecutionSuspended) })
}

// Resume transitions SUSPENDED → RUNNING keeping the same execution ID.
func (c *ExecutionCoordinator) Resume(id string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error {
		if e.Status == task.ExecutionRunning {
			return nil
		}
		return e.Transition(task.ExecutionRunning)
	})
}

// Complete ends an execution successfully.
func (c *ExecutionCoordinator) Complete(id string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error { return e.Transition(task.ExecutionCompleted) })
}

// Fail ends an execution with an error.
func (c *ExecutionCoordinator) Fail(id, code, reason string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error { return e.FailWithCode(code, reason) })
}

// Cancel ends an execution as cancelled.
func (c *ExecutionCoordinator) Cancel(id string) (task.Execution, error) {
	return c.transition(id, func(e *task.Execution) error {
		if e.Status.Terminal() {
			return nil
		}
		return e.Transition(task.ExecutionCancelled)
	})
}

// SetRuntimeSession persists the runtime session ID used for crash recovery.
func (c *ExecutionCoordinator) SetRuntimeSession(id, sessionID string) (task.Execution, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	exec, err := c.load(id)
	if err != nil {
		return task.Execution{}, err
	}
	if err := exec.SetRuntimeSession(sessionID); err != nil {
		return task.Execution{}, err
	}
	if err := c.executions.Save(&exec); err != nil {
		return task.Execution{}, err
	}
	return exec, nil
}

// CancelForTask terminates all active executions of a task and cancels their pending interactions.
func (c *ExecutionCoordinator) CancelForTask(taskID string) ([]task.Execution, error) {
	c.mu.Lock()
	var cancelled []task.Execution
	for _, exec := range c.executions.FindByTask(taskID) {
		if exec.Status.Terminal() {
			continue
		}
		if err := exec.Transition(task.ExecutionCancelled); err != nil {
			c.mu.Unlock()
			return cancelled, err
		}
		if err := c.executions.Save(&exec); err != nil {
			c.mu.Unlock()
			return cancelled, err
		}
		if c.interactions != nil {
			if _, err := c.interactions.CancelPendingForExecution(exec.ID, ""); err != nil {
				c.mu.Unlock()
				return cancelled, err
			}
		}
		cancelled = append(cancelled, exec)
	}
	cb := c.onEvent
	c.mu.Unlock()
	if cb != nil {
		for _, exec := range cancelled {
			cb(DomainEvent{Type: "execution.cancelled", TaskID: exec.TaskID, ExecutionID: exec.ID, Data: map[string]any{"status": string(exec.Status)}})
		}
	}
	return cancelled, nil
}
