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
		_, next, hook := m.execute(rt, item)
		if hook != nil {
			hook(rt.ID)
		}
		m.managed.Done()
		item = next
	}
}

// handoffAfterRun installs the next pending head or clears active. execute
// calls it while still holding the runtime gate, so the gate release happens
// after the active handoff and a synchronous RecordRun cannot observe a stale
// finished head.
func (m *SessionManager) handoffAfterRun(rt *SessionRuntime, run *AgentRun, res RunResult) (*queuedRun, func(string)) {
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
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
	run.finish(res)
	return next, hook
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

// takePending removes a waiting follower under queueMu so it can no longer be
// promoted by drain. All journal, event, and lifecycle work for the removed
// item must run outside queueMu.
func (m *SessionManager) takePending(rt *SessionRuntime, runID string) *queuedRun {
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
	for i, item := range rt.pending {
		if item.run.ID != runID {
			continue
		}
		if item.expiry != nil {
			item.expiry.Stop()
		}
		rt.pending = slices.Delete(rt.pending, i, i+1)
		return item
	}
	return nil
}

// settlePending finishes a removed follower outside queueMu: cancelling its
// context, publishing the terminal event, persisting state, and invoking
// lifecycle hooks must never block admission or cancel operations. The pending
// capacity token is released before persistence so re-entrant hooks can admit.
func (m *SessionManager) settlePending(item *queuedRun, err error) {
	<-m.pending
	item.cancel()
	emitRunEvent(item.hub, item.run.ID, session.EventRunFinished, map[string]any{"state": string(RunCancelled), "started": false, "persisted": false})
	res := persistRunResult(item.sess, item.run, RunResult{State: RunCancelled, Err: err}, item.hooks)
	item.run.finish(res)
	m.managed.Done()
}

func (m *SessionManager) expirePending(rt *SessionRuntime, runID string) {
	item := m.takePending(rt, runID)
	if item == nil {
		// A promoted head enforces its deadline when acquiring gate/slots.
		return
	}
	m.settlePending(item, ErrQueueExpired)
}

func (m *SessionManager) cancelRun(rt *SessionRuntime, runID string) error {
	if item := m.takePending(rt, runID); item != nil {
		m.settlePending(item, context.Canceled)
		return nil
	}
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
	if active := rt.Active(); active != nil && active.ID == runID {
		if !active.Cancel() {
			return ErrRunNotCancellable
		}
		return nil
	}
	return ErrRunNotFound
}
