// Package acp adapts the existing ACP Client / worker process transport to the
// protocol-independent Workflow AgentRuntime contract.
package acp

import (
	"context"
	"errors"
	"fmt"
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
}
type Runtime struct {
	config      Config
	mu          sync.Mutex
	sessions    map[string]*session
	closed      bool
	onEvent     EventHandler
	baseOnEvent EventHandler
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
	return &Runtime{config: config, sessions: make(map[string]*session), onEvent: config.OnEvent, baseOnEvent: config.OnEvent}, nil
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
		return workflow.RuntimeStartResult{}, err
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
	r.sessions[request.Execution.ID] = &session{client: client, sessionID: sessionID, cancel: cancel, ctx: runCtx, running: false}
	r.mu.Unlock()
	return workflow.RuntimeStartResult{Handle: handle}, nil
}

func (r *Runtime) Resume(ctx context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) (workflow.RuntimeStartResult, error) {
	r.mu.Lock()
	existing := r.sessions[execution.ID]
	r.mu.Unlock()
	if existing != nil {
		if existing.running {
			return workflow.RuntimeStartResult{Handle: handle}, nil
		}
		return workflow.RuntimeStartResult{Handle: handle}, nil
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
	r.sessions[execution.ID] = &session{client: client, sessionID: sessionID, cancel: cancel, ctx: runCtx, running: false}
	r.mu.Unlock()
	return workflow.RuntimeStartResult{Handle: handle}, nil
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
	client := current.client
	sessionID := current.sessionID
	runCtx := current.ctx
	r.mu.Unlock()
	r.runPrompt(runCtx, execution.WorkflowID, execution.TaskID, execution.ID, client, sessionID, prompt)
	return nil
}

func (r *Runtime) runPrompt(ctx context.Context, workflowID, taskID, executionID string, client *aiacp.Client, sessionID, prompt string) {
	client.SetCallbacks(aiacp.ClientCallbacks{
		OnUpdate: func(update protocol.SessionUpdate) {
			id, err := r.config.NewID()
			if err != nil {
				return
			}
			r.emit(context.Background(), workflow.RuntimeEvent{ID: id, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, Type: "progress", OccurredAt: time.Now().Unix(), Payload: map[string]any{"session_update": update.Update}})
		},
		OnPermission: r.config.Permission,
	})
	go func() {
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
				id, idErr := r.config.NewID()
				if idErr == nil {
					r.emit(context.Background(), workflow.RuntimeEvent{ID: id, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, Type: eventType, OccurredAt: time.Now().Unix(), Payload: payload})
				}
			}
		} else {
			eventType := "completed"
			if stopReason == "cancelled" {
				eventType = "cancelled"
			}
			id, idErr := r.config.NewID()
			if idErr == nil {
				r.emit(context.Background(), workflow.RuntimeEvent{ID: id, WorkflowID: workflowID, TaskID: taskID, ExecutionID: executionID, Type: eventType, OccurredAt: time.Now().Unix(), Result: &workflow.ExecutionResult{Summary: stopReason, Output: map[string]any{"stop_reason": stopReason}}})
			}
		}
		r.remove(executionID, client)
	}()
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
		current.running = false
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
	if _, err := client.SessionLoad(ctx, handle.ExternalSessionID, cwd); err != nil {
		return err
	}
	return client.Cancel(handle.ExternalSessionID)
}
func (r *Runtime) Inspect(ctx context.Context, execution workflow.Execution, handle workflow.RuntimeHandle) (workflow.RuntimeInspection, error) {
	r.mu.Lock()
	current := r.sessions[execution.ID]
	r.mu.Unlock()
	if current != nil {
		return workflow.RuntimeInspection{Known: true, Running: current.running, Handle: handle}, nil
	}
	if handle.ExternalSessionID == "" {
		return workflow.RuntimeInspection{Known: false, OutcomeUnknown: true, Handle: handle}, nil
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
	found := false
	for _, item := range listed.Sessions {
		if item.SessionID == handle.ExternalSessionID {
			found = true
			break
		}
	}
	_ = client.Close()
	if !found {
		return workflow.RuntimeInspection{Known: false, Handle: handle}, nil
	}
	return workflow.RuntimeInspection{Known: true, OutcomeUnknown: true, Handle: handle}, nil
}
func (r *Runtime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	sessions := make([]*session, 0, len(r.sessions))
	for _, s := range r.sessions {
		sessions = append(sessions, s)
	}
	r.sessions = make(map[string]*session)
	r.mu.Unlock()
	var joined error
	for _, s := range sessions {
		s.cancel()
		if err := s.client.Close(); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

var _ workflow.AgentRuntime = (*Runtime)(nil)
var _ workflow.RuntimeStartAcknowledger = (*Runtime)(nil)
var _ workflow.RuntimeEventHandlerSetter = (*Runtime)(nil)
