package service

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

const inputSourceScheduled = "scheduled"

// scheduledInputMetadata is the only scheduler-to-input correlation mapping.
// The source and both IDs come from the durable execution, not from a client.
func scheduledInputMetadata(e scheduler.Execution) (core.InputMetadata, error) {
	if e.ScheduleID == "" || e.ID == "" {
		return core.InputMetadata{}, fmt.Errorf("scheduler: incomplete execution identity")
	}
	return core.InputMetadata{Source: inputSourceScheduled, SourceID: e.ScheduleID, RequestID: e.ID}, nil
}

var _ scheduler.RunExecutor = (*AgentPlugin)(nil)

func (p *AgentPlugin) SchedulerPersistenceAvailable() bool { return p.repo != nil && p.control != nil }
func (p *AgentPlugin) Scheduler() *scheduler.Service       { return p.scheduler.Load() }
func (p *AgentPlugin) SetScheduler(s *scheduler.Service)   { p.scheduler.Store(s) }
func (p *AgentPlugin) SchedulerUpdated(sessionID string) {
	p.sessionEventPublisher(sessionID)("cron.updated", map[string]string{"session_id": sessionID})
}

// retainScheduledSession retains a host-internal reference, not a transport
// connection or an approval/control capability. Never reload a live runtime:
// a foreground Run may already be mutating its conversation.
func (p *AgentPlugin) retainScheduledSession(ctx context.Context, sessionID string, readOnly bool) (*runtimeagent.SessionRuntime, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if sessionID == "" || p.repo == nil || p.control == nil {
		return nil, nil, scheduler.ErrTargetUnavailable
	}
	ref := "\x00schedule:" + session.NewSessionID()
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	rt := p.manager.Get(sessionID)
	if rt == nil {
		if err := p.loadBoundSessionLocked(sessionID, ""); err != nil {
			if errors.Is(err, session.ErrStoreLocked) {
				return nil, nil, scheduler.ErrBusy
			}
			if errors.Is(err, runtimeagent.ErrSessionNotFound) || errors.Is(err, session.ErrSessionNotFound) {
				return nil, nil, scheduler.ErrTargetUnavailable
			}
			return nil, nil, fmt.Errorf("scheduler: restore session: %w", err)
		}
		rt = p.manager.Get(sessionID)
	}
	if rt == nil || rt.Retired() {
		return nil, nil, scheduler.ErrBusy
	}
	st := p.storeFor(rt)
	if st == nil || (!readOnly && (st.Archived() || p.runtimeWorkspaceReadOnlyReason(rt) != nil)) {
		p.tryReleaseSessionLocked(sessionID)
		return nil, nil, scheduler.ErrTargetUnavailable
	}
	p.control.BindSessionReference(ref, sessionID)
	var once sync.Once
	release := func() { once.Do(func() { p.UnbindConnectionSession(ref, sessionID) }) }
	return rt, release, nil
}

func (p *AgentPlugin) ValidateSession(ctx context.Context, sessionID string) error {
	if !p.inFlight.enter() {
		return errAgentStopping
	}
	defer p.inFlight.exit()
	_, release, err := p.retainScheduledSession(ctx, sessionID, false)
	if release != nil {
		release()
	}
	return err
}

type scheduledHandle struct {
	p       *AgentPlugin
	h       runtimeagent.RunHandle
	release func()
}

func (h *scheduledHandle) Release()      { h.release() }
func (h *scheduledHandle) ID() string    { return h.h.RunID }
func (h *scheduledHandle) Cancel() error { return h.p.CancelRunSync(h.h.SessionID, h.h.RunID) }
func (h *scheduledHandle) Wait(ctx context.Context) (scheduler.RunResult, error) {
	res, err := h.h.Wait(ctx)
	if err != nil {
		return scheduler.RunResult{}, err
	}
	if errors.Is(res.Err, runtimeagent.ErrQueueExpired) {
		return scheduler.RunResult{State: scheduler.Skipped, Reason: "execution expired before start"}, nil
	}
	if errors.Is(res.Err, context.DeadlineExceeded) {
		return scheduler.RunResult{State: scheduler.Cancelled, Reason: "agent execution timed out"}, nil
	}
	return scheduledResult(string(res.State)), nil
}

func scheduledResult(state string) scheduler.RunResult {
	switch state {
	case string(runtimeagent.RunCompleted):
		return scheduler.RunResult{State: scheduler.Completed}
	case string(runtimeagent.RunFailed):
		return scheduler.RunResult{State: scheduler.Failed, Reason: "agent run failed"}
	case string(runtimeagent.RunCancelled):
		return scheduler.RunResult{State: scheduler.Cancelled, Reason: "agent run cancelled"}
	default:
		return scheduler.RunResult{State: scheduler.Interrupted, Reason: "agent run terminal state uncertain"}
	}
}

func (p *AgentPlugin) Submit(ctx context.Context, e scheduler.Execution) (scheduler.RunHandle, error) {
	if !p.inFlight.enter() {
		return nil, errAgentStopping
	}
	defer p.inFlight.exit()
	metadata, err := scheduledInputMetadata(e)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", scheduler.ErrRejected, err)
	}
	_, release, err := p.retainScheduledSession(ctx, e.SessionID, false)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		release()
		return nil, err
	}
	// No ToolSource means no stale connection-scoped/device tools. Android also
	// retains its existing suppression of native default host tools.
	req := runtimeagent.RunRequest{
		Input: core.AgentInput{
			Metadata: metadata,
			Content:  []core.ContentBlock{core.TextBlock(e.Prompt)},
		},
		RequirePersistentJournal: true,
		QueueDeadline:            e.Deadline,
		ExecutionTimeout:         time.Duration(e.TimeoutSeconds) * time.Second,
		PublishInputOnStart:      true,
		ToolOptions: runtimeagent.ToolCollectionOptions{
			DisableDefaultTools: e.HostDefaultsDisabled || runtime.GOOS == "android",
		},
	}
	h, err := p.SubmitRun(e.SessionID, req, runtimeagent.RunCallbacks{})
	if err != nil {
		release()
		if errors.Is(err, runtimeagent.ErrQueueExpired) || errors.Is(err, runtimeagent.ErrRunActive) || errors.Is(err, runtimeagent.ErrTooManyPending) || errors.Is(err, runtimeagent.ErrSessionRetired) {
			return nil, scheduler.ErrBusy
		}
		if errors.Is(err, runtimeagent.ErrSessionArchived) || errors.Is(err, runtimeagent.ErrSessionNotFound) {
			return nil, scheduler.ErrTargetUnavailable
		}
		return nil, fmt.Errorf("%w: %w", scheduler.ErrRejected, err)
	}
	return &scheduledHandle{p: p, h: h, release: release}, nil
}
func (p *AgentPlugin) Recover(ctx context.Context, e scheduler.Execution) (string, scheduler.RunResult, error) {
	if !p.inFlight.enter() {
		return "", scheduler.RunResult{}, errAgentStopping
	}
	defer p.inFlight.exit()
	metadata, err := scheduledInputMetadata(e)
	if err != nil {
		return "", scheduler.RunResult{}, err
	}
	rt, release, err := p.retainScheduledSession(ctx, e.SessionID, true)
	if err != nil {
		return "", scheduler.RunResult{}, err
	}
	defer release()
	store := p.sessionJournalStore(rt)
	if store == nil {
		return "", scheduler.RunResult{}, scheduler.ErrTargetUnavailable
	}
	last, found, err := store.FindRunByInputMetadata(metadata)
	if err != nil {
		return "", scheduler.RunResult{}, err
	}
	if !found {
		return "", scheduler.RunResult{State: scheduler.Interrupted, Reason: "no provable run acceptance"}, nil
	}
	if e.RunID != "" && last.RunID != e.RunID {
		return "", scheduler.RunResult{}, errors.New("scheduler: recovery run identity mismatch")
	}
	if last.State == string(runtimeagent.RunCancelled) && last.Err == runtimeagent.ErrQueueExpired.Error() {
		return last.RunID, scheduler.RunResult{State: scheduler.Skipped, Reason: "execution expired before start"}, nil
	}
	return last.RunID, scheduledResult(last.State), nil
}
