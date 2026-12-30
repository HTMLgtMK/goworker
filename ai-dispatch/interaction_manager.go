package dispatch

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// InteractionManager 是 Interaction 生命周期的应用服务：创建、查询、Resolve/Reject、
// 幂等响应，并在交互完成后通知上层（恢复 Execution / 推进交付）。
type InteractionManager struct {
	mu        sync.Mutex
	store     *task.InteractionStore
	onSettled func(interaction task.Interaction, settled bool)
}

// NewInteractionManager constructs the application service over an Interaction store.
func NewInteractionManager(store *task.InteractionStore) *InteractionManager {
	return &InteractionManager{store: store}
}

// Store exposes the underlying repository for read-heavy projections.
func (m *InteractionManager) Store() *task.InteractionStore { return m.store }

// SetOnSettled registers the hook fired after a successful settlement (not on idempotent replay).
func (m *InteractionManager) SetOnSettled(fn func(interaction task.Interaction, settled bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSettled = fn
}

// Request persists a new PENDING interaction (fills defaults).
func (m *InteractionManager) Request(i *task.Interaction) (task.Interaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if i.ID == "" {
		i.ID = task.NewInteractionID()
	}
	if i.Status == "" {
		i.Status = task.InteractionPending
	}
	if i.Version == 0 {
		i.Version = 1
	}
	if i.CreatedAt.IsZero() {
		i.CreatedAt = time.Now()
	}
	if err := m.store.Create(i); err != nil {
		return task.Interaction{}, err
	}
	return i.Clone(), nil
}

// Get returns an interaction snapshot.
func (m *InteractionManager) Get(id string) (task.Interaction, bool) { return m.store.Get(id) }

// PendingByTask returns pending interactions of a task.
func (m *InteractionManager) PendingByTask(taskID string) []task.Interaction {
	return m.store.FindPendingByTask(taskID)
}

// PendingByExecution returns pending interactions of an execution.
func (m *InteractionManager) PendingByExecution(executionID string) []task.Interaction {
	return m.store.FindPendingByExecution(executionID)
}

// List returns all interaction snapshots.
func (m *InteractionManager) List() []task.Interaction { return m.store.List() }

// ListByTask returns all interactions of a task.
func (m *InteractionManager) ListByTask(taskID string) []task.Interaction {
	return m.store.FindByTask(taskID)
}

// Settle atomically settles an interaction; idempotent for the same request ID.
func (m *InteractionManager) Settle(id string, target task.InteractionStatus, response json.RawMessage, requestID string) (task.Interaction, bool, error) {
	m.mu.Lock()
	item, settled, err := m.store.Settle(id, target, response, requestID)
	hook := m.onSettled
	m.mu.Unlock()
	if err != nil {
		return task.Interaction{}, false, err
	}
	if settled && hook != nil {
		hook(item, settled)
	}
	return item, settled, nil
}

// Resolve settles an interaction as RESOLVED.
func (m *InteractionManager) Resolve(id string, response json.RawMessage, requestID string) (task.Interaction, bool, error) {
	return m.Settle(id, task.InteractionResolved, response, requestID)
}

// Reject settles an interaction as REJECTED.
func (m *InteractionManager) Reject(id string, response json.RawMessage, requestID string) (task.Interaction, bool, error) {
	return m.Settle(id, task.InteractionRejected, response, requestID)
}

// Cancel settles an interaction as CANCELLED.
func (m *InteractionManager) Cancel(id string, response json.RawMessage, requestID string) (task.Interaction, bool, error) {
	return m.Settle(id, task.InteractionCancelled, response, requestID)
}

// Expire settles an interaction as EXPIRED.
func (m *InteractionManager) Expire(id string, response json.RawMessage, requestID string) (task.Interaction, bool, error) {
	return m.Settle(id, task.InteractionExpired, response, requestID)
}

// PendingByTaskOrError helper for callers that want a single pending interaction.
func (m *InteractionManager) SinglePendingByTask(taskID string, kind task.InteractionType) (task.Interaction, error) {
	for _, item := range m.PendingByTask(taskID) {
		if kind == "" || item.Type == kind {
			return item, nil
		}
	}
	return task.Interaction{}, fmt.Errorf("interaction: no pending %s interaction for task %s", kind, taskID)
}
