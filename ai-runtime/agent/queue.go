package agent

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/tinguo/goworker/ai-runtime/session"
)

// ErrQueueExpired is a terminal cancellation before execution, not a model timeout.
var ErrQueueExpired = errors.New("session: queued run expired")

type queuedRun struct {
	run       *AgentRun
	sess      *Session
	req       RunRequest
	cb        RunCallbacks
	ctx       context.Context
	cancel    context.CancelFunc
	inputText string
	hub       *EventHub
	hooks     *runLifecycle
	expiry    *time.Timer
}

func queuedFailure(ctx context.Context, req RunRequest, err error) RunResult {
	if ctx.Err() == nil && !req.QueueDeadline.IsZero() && !time.Now().Before(req.QueueDeadline) {
		err = ErrQueueExpired
	}
	return RunResult{State: RunCancelled, Err: err}
}

// drain runs one head at a time. Handoff is atomic with admission; active is
// never nil while any accepted follower remains. Host hooks run outside queueMu.
func (m *SessionManager) drain(rt *SessionRuntime, item *queuedRun) {
	for item != nil {
		res := m.execute(rt, item)
		rt.queueMu.Lock()
		rt.mu.Lock()
		var next *queuedRun
		if len(rt.pending) > 0 {
			next = rt.pending[0]
			rt.pending = slices.Delete(rt.pending, 0, 1)
			if next.expiry != nil {
				next.expiry.Stop()
			}
			rt.active = next.run
		} else {
			rt.active = nil
			close(rt.drainDone)
			rt.drainDone = nil
		}
		hook := rt.onRunDone
		rt.mu.Unlock()
		item.run.finish(res)
		rt.queueMu.Unlock()
		if hook != nil {
			hook(rt.ID)
		}
		m.managed.Done()
		item = next
	}
}

// Run returns a live accepted run by ID, including queued followers.
func (r *SessionRuntime) Run(runID string) *AgentRun {
	r.queueMu.Lock()
	defer r.queueMu.Unlock()
	if active := r.Active(); active != nil && active.ID == runID {
		return active
	}
	for _, item := range r.pending {
		if item.run.ID == runID {
			return item.run
		}
	}
	return nil
}

// PendingRuns provides an ordered defensive snapshot; no callbacks or inputs escape.
func (r *SessionRuntime) PendingRuns() []string {
	r.queueMu.Lock()
	defer r.queueMu.Unlock()
	ids := make([]string, 0, len(r.pending))
	for _, item := range r.pending {
		ids = append(ids, item.run.ID)
	}
	return ids
}

// finishPending is called only under queueMu after identifying a follower.
// It never touches the active event scope or consumes a global execution slot.
func (m *SessionManager) finishPending(rt *SessionRuntime, i int, err error) {
	item := rt.pending[i]
	if item.expiry != nil {
		item.expiry.Stop()
	}
	item.cancel()
	emitRunEvent(item.hub, item.run.ID, session.EventRunFinished, map[string]any{"state": string(RunCancelled), "started": false, "persisted": false})
	res := persistRunResult(item.sess, item.run, RunResult{State: RunCancelled, Err: err}, item.hooks)
	rt.pending = slices.Delete(rt.pending, i, i+1)
	<-m.pending
	item.run.finish(res)
	m.managed.Done()
}

func (m *SessionManager) expirePending(rt *SessionRuntime, runID string) {
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
	for i, item := range rt.pending {
		if item.run.ID == runID {
			m.finishPending(rt, i, ErrQueueExpired)
			return
		}
	}
	// A promoted head enforces its deadline when acquiring gate/slots.
}

func (m *SessionManager) cancelRun(rt *SessionRuntime, runID string) error {
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
	for i, item := range rt.pending {
		if item.run.ID == runID {
			m.finishPending(rt, i, context.Canceled)
			return nil
		}
	}
	if active := rt.Active(); active != nil && active.ID == runID {
		if !active.Cancel() {
			return ErrRunNotCancellable
		}
		return nil
	}
	return ErrRunNotFound
}
