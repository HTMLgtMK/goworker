package dispatch

import (
	"fmt"
	"sync"
	"time"
)

// DomainEvent 是统一领域事件：统一由领域事件转换为对外事件（SSE / ACP session update）
// 的载荷结构。事件必须携带关联的 Task / Execution ID。
type DomainEvent struct {
	ID          string         `json:"id"`
	Type        string         `json:"type"`
	Timestamp   time.Time      `json:"timestamp"`
	TaskID      string         `json:"taskId,omitempty"`
	ExecutionID string         `json:"executionId,omitempty"`
	FeatureID   string         `json:"featureId,omitempty"`
	Data        map[string]any `json:"data,omitempty"`
}

// EventBus 是进程内领域事件总线：单调事件 ID、有界回放窗口、非阻塞订阅信号。
// Publish 不会因为订阅者缓慢而失败/阻塞——已提交的领域状态不受事件发布影响。
type EventBus struct {
	mu     sync.Mutex
	max    int
	seq    uint64
	events []DomainEvent
	subs   map[chan struct{}]struct{}
}

// NewEventBus constructs a bus retaining at most max recent events for replay.
func NewEventBus(max int) *EventBus {
	if max <= 0 {
		max = 1024
	}
	return &EventBus{max: max, subs: make(map[chan struct{}]struct{})}
}

// Publish assigns an ID/timestamp, appends to the replay window and wakes subscribers.
func (b *EventBus) Publish(evt DomainEvent) DomainEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	evt.ID = fmt.Sprintf("evt_%d", b.seq)
	if evt.Timestamp.IsZero() {
		evt.Timestamp = time.Now().UTC()
	}
	b.events = append(b.events, cloneDomainEvent(evt))
	if len(b.events) > b.max {
		b.events = append([]DomainEvent(nil), b.events[len(b.events)-b.max:]...)
	}
	for sub := range b.subs {
		select {
		case sub <- struct{}{}:
		default:
		}
	}
	return evt
}

// Subscribe returns events after sinceID plus a coalesced wake channel.
func (b *EventBus) Subscribe(sinceID string) ([]DomainEvent, <-chan struct{}, func()) {
	b.mu.Lock()
	history := b.eventsAfterLocked(sinceID)
	signal := make(chan struct{}, 1)
	b.subs[signal] = struct{}{}
	b.mu.Unlock()
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs, signal)
			b.mu.Unlock()
		})
	}
	return history, signal, cancel
}

// EventsAfter returns buffered events after lastID; unknown/pruned IDs return the full window.
func (b *EventBus) EventsAfter(lastID string) []DomainEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.eventsAfterLocked(lastID)
}

func (b *EventBus) eventsAfterLocked(lastID string) []DomainEvent {
	if lastID == "" {
		return cloneDomainEvents(b.events)
	}
	for i, evt := range b.events {
		if evt.ID == lastID {
			return cloneDomainEvents(b.events[i+1:])
		}
	}
	return cloneDomainEvents(b.events)
}

func cloneDomainEvents(events []DomainEvent) []DomainEvent {
	out := make([]DomainEvent, len(events))
	for i, evt := range events {
		out[i] = cloneDomainEvent(evt)
	}
	return out
}

func cloneDomainEvent(evt DomainEvent) DomainEvent {
	if evt.Data != nil {
		data := make(map[string]any, len(evt.Data))
		for k, v := range evt.Data {
			data[k] = v
		}
		evt.Data = data
	}
	return evt
}
