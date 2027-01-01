// Package acp adapts the existing ACP Client / worker process transport to the
// protocol-independent Workflow AgentRuntime contract.
package acp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/workflow"
)

type EventHandler func(context.Context, workflow.RuntimeEvent)
type IDGenerator func() (string, error)
type PermissionPolicy func(context.Context, protocol.PermissionRequest) (string, error)

type Config struct {
	ID           string
	Worker       dispatch.WorkerSpec
	Capabilities []string
	OnEvent      EventHandler
	NewID        IDGenerator
	Permission   PermissionPolicy
	Opener       dispatch.Opener
}

type session struct {
	client    *aiacp.Client
	sessionID string
	cancel    context.CancelFunc
	ctx       context.Context
	running   bool
	done      chan struct{}
	// promptStarted records, under r.mu, that StartAcknowledged handed this
	// session to runPrompt, whose goroutine is the sole responsible closer of
	// done. finishOnce makes close(done) idempotent: a prompt finishing exactly
	// while Close runs must not panic on a double close.
	promptStarted bool
	finishOnce    sync.Once
}

func (s *session) finish() { s.finishOnce.Do(func() { close(s.done) }) }

const eventQueueCapacity = 256

type Runtime struct {
	config        Config
	eventMu       sync.RWMutex // fences event producers while Close drains the queue
	mu            sync.Mutex
	sessions      map[string]*session
	closed        bool
	onEvent       EventHandler
	baseOnEvent   EventHandler
	eventQueue    chan workflow.RuntimeEvent
	done          chan struct{}
	producersDone chan struct{}
	dispatchDone  chan struct{}
}

func New(config Config) (*Runtime, error) {
	if config.ID == "" || config.Worker.Command == "" {
		return nil, errors.New("acp runtime: runtime id and worker command are required")
	}
	if config.NewID == nil {
		return nil, errors.New("acp runtime: event id generator is required")
	}
	if config.Worker.Name == "" {
		config.Worker.Name = config.ID
	}
	r := &Runtime{
		config:        config,
		sessions:      make(map[string]*session),
		onEvent:       config.OnEvent,
		baseOnEvent:   config.OnEvent,
		eventQueue:    make(chan workflow.RuntimeEvent, eventQueueCapacity),
		done:          make(chan struct{}),
		producersDone: make(chan struct{}),
		dispatchDone:  make(chan struct{}),
	}
	go r.dispatchEvents()
	return r, nil
}
func (r *Runtime) ID() string             { return r.config.ID }
func (r *Runtime) Capabilities() []string { return append([]string(nil), r.config.Capabilities...) }

func (r *Runtime) Start(ctx context.Context, request workflow.RuntimeStartRequest) (workflow.RuntimeStartResult, error) {
	cwd := request.Metadata["cwd"]
	if cwd == "" {
		cwd, _ = request.Execution.RuntimeSnapshot["cwd"].(string)
	}
	if cwd == "" {
		return workflow.RuntimeStartResult{}, errors.New("acp runtime: task cwd is required")
	}
	r.mu.Lock()
	existing := r.sessions[request.Execution.ID]
	var existingHandle workflow.RuntimeHandle
	if existing != nil {
		existingHandle = workflow.RuntimeHandle{ExecutionID: request.Execution.ID, RuntimeID: r.ID(), ExternalSessionID: existing.sessionID}
	}
	r.mu.Unlock()
	if existing != nil {
		return workflow.RuntimeStartResult{Handle: existingHandle}, nil
	}
	client, err := r.open(ctx)
	if err != nil {
		return workflow.RuntimeStartResult{}, err
	}
	if _, err := client.Initialize(ctx); err != nil {
		_ = client.Close()
		return workflow.RuntimeStartResult{}, err
	}
	sessionID, err := client.NewSession(ctx, cwd)
	if err != nil {
		_ = client.Close()
		// A JSON-RPC error is an explicit server response. Other errors may
		// mean the server created the session but its response was lost.
		var rpcErr *protocol.RPCError
		if errors.As(err, &rpcErr) {
			return workflow.RuntimeStartResult{}, fmt.Errorf("acp runtime: session/new rejected: %w", err)
		}
		return workflow.RuntimeStartResult{}, &workflow.RuntimeStartError{Err: fmt.Errorf("acp runtime: session/new outcome is unknown: %w", err), Unknown: true}
	}
	handle := workflow.RuntimeHandle{ExecutionID: request.Execution.ID, RuntimeID: r.ID(), ExternalSessionID: sessionID}
	runCtx, cancel := context.WithCancel(context.Background())
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancel()
		_ = client.Close()
		return workflow.RuntimeStartResult{}, errors.New("acp runtime: closed")
	}
	if existing := r.sessions[request.Execution.ID]; existing != nil {
		// 并发重复启动：保留已登记会话，丢弃这次新开的 worker，防止旧进程泄漏。
		existingHandle := workflow.RuntimeHandle{ExecutionID: request.Execution.ID, RuntimeID: r.ID(), ExternalSessionID: existing.sessionID}
		r.mu.Unlock()
		cancel()
		_ = client.Close()
		return workflow.RuntimeStartResult{Handle: existingHandle}, nil
	}
	r.sessions[request.Execution.ID] = &session{client: client, sessionID: sessionID, cancel: cancel, ctx: runCtx, running: false, done: make(chan struct{})}
	r.mu.Unlock()
	return workflow.RuntimeStartResult{Handle: handle}, nil
}

func (r *Runtime) Resume(ctx context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) (workflow.RuntimeStartResult, error) {
	r.mu.Lock()
	existing := r.sessions[execution.ID]
	var existingHandle workflow.RuntimeHandle
	if existing != nil {
		existingHandle = workflow.RuntimeHandle{ExecutionID: execution.ID, RuntimeID: r.ID(), ExternalSessionID: existing.sessionID}
	}
	r.mu.Unlock()
	if existing != nil {
		return workflow.RuntimeStartResult{Handle: existingHandle}, nil
	}
	if handle.ExternalSessionID == "" {
		return workflow.RuntimeStartResult{}, workflow.ErrRuntimeNotResumable
	}
	cwd, _ := execution.RuntimeSnapshot["cwd"].(string)
	prompt, _ := execution.RuntimeSnapshot["prompt"].(string)
	if cwd == "" || prompt == "" {
		return workflow.RuntimeStartResult{}, errors.New("acp runtime: persisted cwd/prompt snapshot is missing")
	}
	client, err := r.open(ctx)
	if err != nil {
		return workflow.RuntimeStartResult{}, err
	}
	if _, err := client.Initialize(ctx); err != nil {
		_ = client.Close()
		return workflow.RuntimeStartResult{}, err
	}
	sessionID, err := client.SessionLoad(ctx, handle.ExternalSessionID, cwd)
	if err != nil {
		_ = client.Close()
		return workflow.RuntimeStartResult{}, fmt.Errorf("acp runtime: session/load: %w", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancel()
		_ = client.Close()
		return workflow.RuntimeStartResult{}, errors.New("acp runtime: closed")
	}
	if existing := r.sessions[execution.ID]; existing != nil {
		existingHandle := workflow.RuntimeHandle{ExecutionID: execution.ID, RuntimeID: r.ID(), ExternalSessionID: existing.sessionID}
		r.mu.Unlock()
		cancel()
		_ = client.Close()
		return workflow.RuntimeStartResult{Handle: existingHandle}, nil
	}
	r.sessions[execution.ID] = &session{client: client, sessionID: sessionID, cancel: cancel, ctx: runCtx, running: false, done: make(chan struct{})}
	r.mu.Unlock()
	resumedHandle := workflow.RuntimeHandle{ExecutionID: execution.ID, RuntimeID: r.ID(), ExternalSessionID: sessionID}
	return workflow.RuntimeStartResult{Handle: resumedHandle}, nil
}

func (r *Runtime) StartAcknowledged(_ context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) error {
	prompt, _ := execution.RuntimeSnapshot["prompt"].(string)
	if prompt == "" {
		return errors.New("acp runtime: persisted prompt snapshot is missing")
	}
	r.mu.Lock()
	current := r.sessions[execution.ID]
	if current == nil {
		r.mu.Unlock()
		return errors.New("acp runtime: session not found after durable start acknowledgement")
	}
	if current.running {
		r.mu.Unlock()
		return nil
	}
	if handle.ExternalSessionID != "" && current.sessionID != handle.ExternalSessionID {
		r.mu.Unlock()
		return errors.New("acp runtime: acknowledged session handle mismatch")
	}
	current.running = true
	current.promptStarted = true
	client := current.client
	sessionID := current.sessionID
	runCtx := current.ctx
	r.mu.Unlock()
	r.runPrompt(runCtx, current, execution.WorkflowID, execution.TaskID, execution.ID, client, sessionID, prompt)
	return nil
}

func (r *Runtime) runPrompt(ctx context.Context, s *session, workflowID, taskID, executionID string, client *aiacp.Client, sessionID, prompt string) {
	client.SetCallbacks(aiacp.ClientCallbacks{
		OnUpdate: func(update protocol.SessionUpdate) {
			r.queueEvent(workflowID, taskID, executionID, "progress", map[string]any{"session_update": update.Update}, nil, false)
		},
		OnPermission: r.config.Permission,
	})
	go func() {
		defer s.finish()
		stopReason, err := client.Prompt(ctx, sessionID, []protocol.ContentBlock{protocol.TextBlock(prompt)})
		if err != nil {
			r.mu.Lock()
			shuttingDown := r.closed
			r.mu.Unlock()
			if !shuttingDown {
				eventType := "progress"
				payload := map[string]any{"outcome_unknown": true, "transport_error": err.Error()}
				if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
					eventType = "cancelled"
					payload = nil
				}
				r.queueEvent(workflowID, taskID, executionID, eventType, payload, nil, true)
			}
		} else {
			eventType := "completed"
			if stopReason == "cancelled" {
				eventType = "cancelled"
			}
			result := &workflow.ExecutionResult{Summary: stopReason, Output: map[string]any{"stop_reason": stopReason}}
			r.queueEvent(workflowID, taskID, executionID, eventType, nil, result, true)
		}
		r.remove(executionID, client)
	}()
}

func (r *Runtime) queueEvent(workflowID, taskID, executionID, eventType string, payload map[string]any, result *workflow.ExecutionResult, block bool) {
	id, err := r.config.NewID()
	if err != nil {
		slog.Warn("acp runtime: failed to generate runtime event id; dropping event",
			"workflow_id", workflowID, "task_id", taskID, "execution_id", executionID, "event_type", eventType, "error", err)
		return
	}
	event := workflow.RuntimeEvent{
		ID:          id,
		WorkflowID:  workflowID,
		TaskID:      taskID,
		ExecutionID: executionID,
		Type:        eventType,
		OccurredAt:  time.Now().Unix(),
		Payload:     payload,
		Result:      result,
	}
	r.eventMu.RLock()
	defer r.eventMu.RUnlock()
	// Progress events are disposable during shutdown, but a terminal event
	// queued by a prompt goroutine that finishes concurrently with Close is a
	// durable Runtime fact; the dispatcher drains the queue after Close has
	// fenced all producers, so it must still be enqueued here.
	if !block {
		r.mu.Lock()
		closed := r.closed
		r.mu.Unlock()
		if closed {
			return
		}
	}
	if block {
		select {
		case r.eventQueue <- event:
		case <-r.done:
		}
		return
	}
	select {
	case r.eventQueue <- event:
	case <-r.done:
	default:
		slog.Warn("acp runtime: runtime event queue is full; dropping progress event",
			"workflow_id", workflowID, "task_id", taskID, "execution_id", executionID, "event_id", id)
	}
}

func (r *Runtime) dispatchEvents() {
	if r.dispatchDone != nil {
		defer close(r.dispatchDone)
	}
	for {
		select {
		case <-r.done:
			// Wait until Close has fenced all producers, then drain every event
			// already accepted so terminal Runtime facts are not lost on shutdown.
			if r.producersDone != nil {
				<-r.producersDone
			}
			for {
				select {
				case event := <-r.eventQueue:
					r.emit(context.Background(), event)
				default:
					return
				}
			}
		case event := <-r.eventQueue:
			r.emit(context.Background(), event)
		}
	}
}
func (r *Runtime) emit(ctx context.Context, event workflow.RuntimeEvent) {
	r.mu.Lock()
	handler := r.onEvent
	r.mu.Unlock()
	if handler != nil {
		handler(ctx, event)
	}
}
func (r *Runtime) SetRuntimeEventHandler(handler workflow.RuntimeEventHandler) {
	r.mu.Lock()
	if r.baseOnEvent == nil {
		r.onEvent = EventHandler(handler)
	} else if handler == nil {
		r.onEvent = r.baseOnEvent
	} else {
		base := r.baseOnEvent
		r.onEvent = func(ctx context.Context, event workflow.RuntimeEvent) { base(ctx, event); handler(ctx, event) }
	}
	r.mu.Unlock()
}
func (r *Runtime) remove(executionID string, client *aiacp.Client) {
	r.mu.Lock()
	current := r.sessions[executionID]
	owned := current != nil && current.client == client
	if owned {
		delete(r.sessions, executionID)
		current.cancel()
	}
	r.mu.Unlock()
	if owned {
		_ = client.Close()
	}
}
func (r *Runtime) open(ctx context.Context) (*aiacp.Client, error) {
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return nil, errors.New("acp runtime: closed")
	}
	if r.config.Opener != nil {
		return dispatch.StartWorkerWithOpener(ctx, r.config.Worker, r.config.Opener)
	}
	return dispatch.StartWorker(ctx, r.config.Worker)
}

func (r *Runtime) Cancel(ctx context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) error {
	r.mu.Lock()
	current := r.sessions[execution.ID]
	r.mu.Unlock()
	if current != nil {
		return current.client.Cancel(current.sessionID)
	}
	if handle.ExternalSessionID == "" {
		return workflow.ErrRuntimeNotResumable
	}
	cwd, _ := execution.RuntimeSnapshot["cwd"].(string)
	client, err := r.open(ctx)
	if err != nil {
		return err
	}
	defer client.Close()
	if _, err := client.Initialize(ctx); err != nil {
		return err
	}
	sessionID, err := client.SessionLoad(ctx, handle.ExternalSessionID, cwd)
	if err != nil {
		return err
	}
	if sessionID == "" {
		return errors.New("acp runtime: session/load returned an empty session id")
	}
	return client.Cancel(sessionID)
}
func (r *Runtime) Inspect(ctx context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) (workflow.RuntimeInspection, error) {
	r.mu.Lock()
	current := r.sessions[execution.ID]
	running := false
	if current != nil {
		running = current.running
	}
	r.mu.Unlock()
	if current != nil {
		currentHandle := workflow.RuntimeHandle{ExecutionID: execution.ID, RuntimeID: r.ID(), ExternalSessionID: current.sessionID}
		if !running {
			// This process owns the session and knows no prompt has been sent;
			// a retry can safely complete the durable acknowledgement.
			return workflow.RuntimeInspection{Known: true, Handle: currentHandle}, nil
		}
		return workflow.RuntimeInspection{Known: true, Running: true, Handle: currentHandle}, nil
	}
	if handle.ExternalSessionID == "" {
		return workflow.RuntimeInspection{Known: false, OutcomeUnknown: true, ManualReviewRequired: true, Reason: "no external ACP session handle was durably recorded; runtime start may have created a session", Handle: handle}, nil
	}
	client, err := r.open(ctx)
	if err != nil {
		return workflow.RuntimeInspection{}, err
	}
	if _, err := client.Initialize(ctx); err != nil {
		_ = client.Close()
		return workflow.RuntimeInspection{}, err
	}
	listed, err := client.ListSessions(ctx, protocol.ListSessionsRequest{})
	if err != nil {
		_ = client.Close()
		return workflow.RuntimeInspection{}, err
	}
	var matched *protocol.SessionInfo
	for i := range listed.Sessions {
		if listed.Sessions[i].SessionID == handle.ExternalSessionID {
			matched = &listed.Sessions[i]
			break
		}
	}
	_ = client.Close()
	if matched == nil {
		return workflow.RuntimeInspection{Known: false, OutcomeUnknown: true, ManualReviewRequired: true, Reason: "ACP session is missing; prompt submission outcome cannot be established", Handle: handle}, nil
	}
	switch matched.State {
	case "active":
		// ACP reports an active prompt. Do not submit another prompt. This
		// adapter cannot reattach to the in-flight prompt stream after restart,
		// so recovery surfaces a HITL gate rather than silently waiting forever.
		return workflow.RuntimeInspection{Known: true, Running: true, ManualReviewRequired: true, Reason: "ACP session reports an active prompt, but this daemon cannot reattach to its in-flight prompt stream", Handle: handle}, nil
	case "idle":
		// Idle cannot distinguish a prompt that completed while the daemon was
		// down from the crash window before session/prompt was sent. Replaying
		// could duplicate external side effects, so require explicit HITL.
		return workflow.RuntimeInspection{Known: true, OutcomeUnknown: true, ManualReviewRequired: true, Reason: "ACP session is idle; prompt may have completed or may never have been submitted", Handle: handle}, nil
	default:
		return workflow.RuntimeInspection{Known: true, OutcomeUnknown: true, ManualReviewRequired: true, Reason: "ACP session state is not sufficient to determine prompt outcome", Handle: handle}, nil
	}
}
func (r *Runtime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return r.waitDrained()
	}
	r.closed = true
	type closedSession struct {
		s             *session
		promptStarted bool
	}
	sessions := make([]closedSession, 0, len(r.sessions))
	for _, s := range r.sessions {
		sessions = append(sessions, closedSession{s: s, promptStarted: s.promptStarted})
	}
	r.sessions = make(map[string]*session)
	r.mu.Unlock()
	var joined error
	for _, item := range sessions {
		s := item.s
		s.cancel()
		if err := s.client.Close(); err != nil {
			joined = errors.Join(joined, err)
		}
		if item.promptStarted {
			// The prompt goroutine owns done and closes it exactly once when its
			// prompt call returns. Joining before the dispatcher fence below
			// guarantees any terminal event it queued is still drained.
			select {
			case <-s.done:
			case <-time.After(5 * time.Second):
				joined = errors.Join(joined, errors.New("acp runtime: timed out stopping prompt goroutine"))
			}
			continue
		}
		// No prompt ever started, so no goroutine will close done; finish it here.
		s.finish()
	}
	// Fence remaining event producers, then close done. The dispatcher reacts to
	// the closed done by draining the queue to empty — including terminal events
	// queued before the fence — before it exits.
	r.eventMu.Lock()
	if r.producersDone != nil {
		close(r.producersDone)
	}
	r.eventMu.Unlock()
	close(r.done)
	joined = errors.Join(joined, r.waitDrained())
	return joined
}

func (r *Runtime) waitDrained() error {
	if r.dispatchDone != nil {
		select {
		case <-r.dispatchDone:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("acp runtime: timed out draining runtime event queue")
		}
	}
	return nil
}

var _ workflow.AgentRuntime = (*Runtime)(nil)
var _ workflow.RuntimeStartAcknowledger = (*Runtime)(nil)
var _ workflow.RuntimeEventHandlerSetter = (*Runtime)(nil)
