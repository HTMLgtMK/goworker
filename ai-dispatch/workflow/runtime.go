package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// RuntimeStartRequest is the protocol-neutral input to an Agent Runtime.
type RuntimeStartRequest struct {
	Execution Execution
	Task      Task
	Prompt    string
	Metadata  map[string]string
}

// RuntimeStartResult identifies the durable external work after Start returns.
type RuntimeStartResult struct {
	Handle RuntimeHandle
}

// RuntimeStartAcknowledger lets an adapter defer the actual prompt/run until
// the durable RuntimeHandle and ExecutionRunning transition have committed.
// StartAcknowledged must be idempotent because a worker may retry it after a
// crash or a failed post-acknowledgement hook.
type RuntimeStartAcknowledger interface {
	StartAcknowledged(context.Context, Execution, RuntimeHandle) error
}

// RuntimeInspection is used during daemon recovery before deciding whether to
// resume, wait for, cancel, or replace an execution.
type RuntimeInspection struct {
	Known          bool
	Running        bool
	OutcomeUnknown bool
	Handle         RuntimeHandle
	Result         *ExecutionResult
	Failure        *Failure
	// ManualReviewRequired means the adapter can identify the external session
	// but cannot safely determine whether the submitted prompt ran. Retrying
	// could duplicate side effects, so recovery must surface a durable HITL gate.
	ManualReviewRequired bool
	Reason               string
}

// AgentRuntime is the adapter boundary. ACP, HTTP and Local implementations
// translate their native protocol into these methods and never mutate Task.
type AgentRuntime interface {
	ID() string
	Capabilities() []string
	Start(context.Context, RuntimeStartRequest) (RuntimeStartResult, error)
	Resume(context.Context, Execution, RuntimeHandle) (RuntimeStartResult, error)
	Cancel(context.Context, Execution, RuntimeHandle) error
	Inspect(context.Context, Execution, RuntimeHandle) (RuntimeInspection, error)
}

var (
	ErrRuntimeNotFound     = errors.New("workflow: runtime not found")
	ErrRuntimeStartUnknown = errors.New("workflow: runtime start outcome unknown")
	ErrRuntimeNotResumable = errors.New("workflow: runtime does not support resume")
	ErrNoEligibleRuntime   = errors.New("workflow: no eligible runtime")
	ErrNoEligibleAgent     = errors.New("workflow: no eligible agent")
)

type RuntimeStartError struct {
	Err     error
	Unknown bool
}

func (e *RuntimeStartError) Error() string {
	if e.Err == nil {
		return ErrRuntimeStartUnknown.Error()
	}
	return e.Err.Error()
}
func (e *RuntimeStartError) Unwrap() error { return e.Err }

// AgentDescriptor is the dispatch-time capability snapshot. TaskSpec stores
// preferences, while the selected Agent and Runtime are captured on Execution.
type AgentDescriptor struct {
	ID           string
	RuntimeID    string
	Capabilities []string
}
type DispatchConstraints struct {
	PreferredAgentID   string   `json:"preferred_agent_id,omitempty"`
	PreferredRuntimeID string   `json:"preferred_runtime_id,omitempty"`
	ExcludedAgentIDs   []string `json:"excluded_agent_ids,omitempty"`
	ExcludedRuntimeIDs []string `json:"excluded_runtime_ids,omitempty"`
}
type AgentCatalog interface {
	ResolveAgent(required, preferred []string, constraints DispatchConstraints) (AgentDescriptor, error)
}
type StaticAgentCatalog struct{ Agents []AgentDescriptor }

func (c StaticAgentCatalog) ResolveAgent(required, preferred []string, constraints DispatchConstraints) (AgentDescriptor, error) {
	candidates := append([]AgentDescriptor(nil), c.Agents...)
	excludedAgents := make(map[string]bool)
	for _, id := range constraints.ExcludedAgentIDs {
		excludedAgents[id] = true
	}
	excludedRuntimes := make(map[string]bool)
	for _, id := range constraints.ExcludedRuntimeIDs {
		excludedRuntimes[id] = true
	}
	eligible := func(agent AgentDescriptor) bool {
		return !excludedAgents[agent.ID] && !excludedRuntimes[agent.RuntimeID] && hasCapabilities(agent.Capabilities, required)
	}
	if constraints.PreferredAgentID != "" {
		for _, agent := range candidates {
			if agent.ID == constraints.PreferredAgentID && eligible(agent) {
				return agent, nil
			}
		}
	}
	for _, preferredID := range preferred {
		for _, agent := range candidates {
			if agent.ID != preferredID {
				continue
			}
			if eligible(agent) {
				return agent, nil
			}
		}
	}
	for _, agent := range candidates {
		if eligible(agent) {
			return agent, nil
		}
	}
	return AgentDescriptor{}, ErrNoEligibleAgent
}
func hasCapabilities(available, required []string) bool {
	set := make(map[string]bool, len(available))
	for _, v := range available {
		set[v] = true
	}
	for _, v := range required {
		if !set[v] {
			return false
		}
	}
	return true
}

// RuntimeRegistry is safe for concurrent registration and resolution.
type RuntimeRegistry struct {
	mu           sync.RWMutex
	runtimes     map[string]AgentRuntime
	eventHandler RuntimeEventHandler
}

func NewRuntimeRegistry() *RuntimeRegistry {
	return &RuntimeRegistry{runtimes: make(map[string]AgentRuntime)}
}
func (r *RuntimeRegistry) Register(runtime AgentRuntime) error {
	if runtime == nil || runtime.ID() == "" {
		return errors.New("workflow: runtime and runtime id are required")
	}
	r.mu.Lock()
	if _, exists := r.runtimes[runtime.ID()]; exists {
		r.mu.Unlock()
		return fmt.Errorf("workflow: runtime %q already registered", runtime.ID())
	}
	r.runtimes[runtime.ID()] = runtime
	handler := r.eventHandler
	r.mu.Unlock()
	if setter, ok := runtime.(RuntimeEventHandlerSetter); ok && handler != nil {
		setter.SetRuntimeEventHandler(handler)
	}
	return nil
}
func (r *RuntimeRegistry) Count() int { r.mu.RLock(); defer r.mu.RUnlock(); return len(r.runtimes) }

func (r *RuntimeRegistry) Get(id string) (AgentRuntime, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.runtimes[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrRuntimeNotFound, id)
	}
	return v, nil
}
func (r *RuntimeRegistry) Resolve(required, preferred []string, constraints DispatchConstraints) (AgentRuntime, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := append([]string(nil), preferred...)
	if constraints.PreferredRuntimeID != "" {
		ids = append([]string{constraints.PreferredRuntimeID}, ids...)
	}
	allIDs := make([]string, 0, len(r.runtimes))
	for id := range r.runtimes {
		allIDs = append(allIDs, id)
	}
	sort.Strings(allIDs)
	for _, id := range allIDs {
		found := false
		for _, p := range ids {
			if p == id {
				found = true
				break
			}
		}
		if !found {
			ids = append(ids, id)
		}
	}
	excluded := make(map[string]bool, len(constraints.ExcludedRuntimeIDs))
	for _, id := range constraints.ExcludedRuntimeIDs {
		excluded[id] = true
	}
	for _, id := range ids {
		if excluded[id] {
			continue
		}
		runtime, ok := r.runtimes[id]
		if !ok {
			continue
		}
		caps := make(map[string]bool)
		for _, c := range runtime.Capabilities() {
			caps[c] = true
		}
		eligible := true
		for _, c := range required {
			if !caps[c] {
				eligible = false
				break
			}
		}
		if eligible {
			return runtime, nil
		}
	}
	return nil, ErrNoEligibleRuntime
}
func (r *RuntimeRegistry) IDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := make([]string, 0, len(r.runtimes))
	for id := range r.runtimes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Close shuts down registered runtimes that expose a Close method. The
// registry does not require every Runtime to own process resources.
func (r *RuntimeRegistry) Close() error {
	r.mu.RLock()
	runtimes := make([]AgentRuntime, 0, len(r.runtimes))
	for _, runtime := range r.runtimes {
		runtimes = append(runtimes, runtime)
	}
	r.mu.RUnlock()
	var joined error
	for _, runtime := range runtimes {
		if closer, ok := runtime.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				joined = errors.Join(joined, fmt.Errorf("workflow: close runtime %s: %w", runtime.ID(), err))
			}
		}
	}
	return joined
}

// RuntimeEvent is the normalized event emitted by a Runtime Adapter.
type RuntimeEvent struct {
	ID          string
	WorkflowID  string
	TaskID      string
	ExecutionID string
	Type        string // started, progress, completed, failed, cancelled, suspended
	OccurredAt  int64
	Result      *ExecutionResult
	Failure     *Failure
	Handle      RuntimeHandle
	Payload     map[string]any
}

// RuntimeEventTranslator maps protocol-specific events to domain-level facts.
// It deliberately has no Task mutation capability.
type RuntimeEventTranslator interface {
	Translate(context.Context, RuntimeEvent) (WorkflowEvent, error)
}

type RuntimeEventHandler func(context.Context, RuntimeEvent)
type RuntimeEventHandlerSetter interface{ SetRuntimeEventHandler(RuntimeEventHandler) }

func (r *RuntimeRegistry) SetRuntimeEventHandler(handler RuntimeEventHandler) {
	r.mu.Lock()
	r.eventHandler = handler
	runtimes := make([]AgentRuntime, 0, len(r.runtimes))
	for _, runtime := range r.runtimes {
		runtimes = append(runtimes, runtime)
	}
	r.mu.Unlock()
	for _, runtime := range runtimes {
		if setter, ok := runtime.(RuntimeEventHandlerSetter); ok {
			setter.SetRuntimeEventHandler(handler)
		}
	}
}

type DefaultRuntimeEventTranslator struct{}

func (t DefaultRuntimeEventTranslator) Translate(_ context.Context, event RuntimeEvent) (WorkflowEvent, error) {
	if event.ID == "" || event.ExecutionID == "" {
		return WorkflowEvent{}, errors.New("workflow: runtime event and execution ids are required")
	}
	// Preserve a deterministic identity so Runtime redelivery is idempotent.
	id := "runtime:" + event.ExecutionID + ":" + event.ID
	typ := WorkflowEventType("")
	switch event.Type {
	case "started":
		typ = EventExecutionStarted
	case "progress":
		typ = EventTaskProgress
	case "completed":
		typ = EventExecutionCompleted
	case "failed":
		typ = EventExecutionFailed
	case "cancelled":
		typ = EventExecutionCancelled
	case "suspended":
		typ = EventExecutionStatusChanged
	default:
		return WorkflowEvent{}, fmt.Errorf("workflow: unsupported runtime event type %q", event.Type)
	}
	return WorkflowEvent{ID: id, Type: typ, ExecutionID: event.ExecutionID, OccurredAt: runtimeEventTime(event.OccurredAt), Data: runtimeEventJSON(map[string]any{"runtime_event_id": event.ID, "type": event.Type, "payload": event.Payload, "result": event.Result, "failure": event.Failure})}, nil
}

func runtimeEventTime(seconds int64) time.Time {
	if seconds <= 0 {
		return time.Now().UTC()
	}
	return time.Unix(seconds, 0).UTC()
}
func runtimeEventJSON(value any) json.RawMessage { data, _ := json.Marshal(value); return data }
