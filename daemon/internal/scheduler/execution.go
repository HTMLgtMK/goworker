package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

func newExecution(v Schedule, at time.Time, requestID string) Execution {
	return Execution{ID: occurrenceID(v.ID, at, requestID), ScheduleID: v.ID, ScheduleRevision: v.Revision, SessionID: v.SessionID, Prompt: v.Prompt,
		ManualRequestID: requestID, ScheduledAt: at.UTC(), Deadline: at.Add(time.Duration(v.GraceSeconds) * time.Second).UTC(), TimeoutSeconds: v.TimeoutSeconds, HostDefaultsDisabled: v.HostDefaultsDisabled, State: Pending}
}
func (e *Execution) finish(now time.Time, state State, reason string) {
	e.State = state
	e.Reason = reason
	e.FinishedAt = now
	e.Prompt = ""
}
func hasActive(data snapshot, scheduleID string) bool {
	for _, e := range data.Executions {
		if e.ScheduleID == scheduleID && !e.State.Terminal() {
			return true
		}
	}
	return false
}

// retireExhaustedOnce applies the lifecycle invariant to an entire transactional
// snapshot. The durable cursor, not retained execution history, proves that the
// natural once trigger has been consumed. Create, update and resume always set
// a nonzero future cursor; manual RunNow never clears it. Thus an old execution
// cannot exhaust a rearmed definition, even if its terminal transition arrives
// after an edit. Keep any claimed or pending execution until it settles.
func retireExhaustedOnce(data *snapshot, now time.Time) []string {
	active := make(map[string]bool)
	for _, e := range data.Executions {
		if !e.State.Terminal() {
			active[e.ScheduleID] = true
		}
	}
	var changed []string
	for k, v := range data.Schedules {
		if v.Deleted || v.Trigger.Type != "once" || !v.NextRunAt.IsZero() || active[v.ID] {
			continue
		}
		v.Enabled = false
		v.Deleted = true
		v.Prompt = ""
		v.PauseReason = "exhausted"
		v.Revision++
		v.UpdatedAt = now
		data.Schedules[k] = v
		changed = append(changed, v.SessionID)
	}
	return changed
}

func makeRoom(data *snapshot) bool {
	if len(data.Executions) < maxExecutions {
		return true
	}
	var oldest Execution
	for _, e := range data.Executions {
		if e.State.Terminal() && (oldest.ID == "" || e.FinishedAt.Before(oldest.FinishedAt)) {
			oldest = e
		}
	}
	if oldest.ID == "" {
		return false
	}
	delete(data.Executions, oldest.ID)
	pruneDeleted(data)
	return true
}

func (s *Service) execute(ctx context.Context, e Execution) {
	defer s.wg.Done()
	dispatchDone := false
	releaseDispatch := func() {
		if dispatchDone {
			return
		}
		dispatchDone = true
		s.mu.Lock()
		s.dispatching = false
		s.mu.Unlock()
		s.signal()
	}
	defer releaseDispatch()
	if ctx.Err() != nil {
		s.finish(e, RunResult{Interrupted, "host stopped before admission"}, "")
		return
	}
	remaining := e.Deadline.Sub(s.now())
	if remaining <= 0 {
		s.finish(e, RunResult{Skipped, "execution expired before admission"}, "")
		return
	}
	admitCtx, admitCancel := context.WithTimeout(ctx, remaining)
	h, err := s.executor.Submit(admitCtx, e)
	admitCancel()
	if err != nil {
		if errors.Is(err, ErrBusy) {
			s.mu.Lock()
			defer s.mu.Unlock()
			now := s.now().UTC()
			next := s.data.clone()
			cur := next.Executions[e.ID]
			if v, ok := next.Schedules[e.ScheduleID]; !ok || !v.Enabled || v.Deleted || v.Revision != e.ScheduleRevision || now.After(e.Deadline) {
				cur.finish(now, Skipped, "no longer eligible")
			} else {
				cur.State = Pending
				cur.StartedAt = time.Time{}
				cur.RetryAt = now.Add(3 * time.Second)
			}
			next.Executions[e.ID] = cur
			if saveErr := s.commit(next, e.SessionID); saveErr != nil {
				s.poisonStore()
				slog.Error("scheduler: retry persistence failed; admission stopped", "err", saveErr)
			}
			return
		}
		if errors.Is(err, ErrTargetUnavailable) {
			s.mu.Lock()
			next := s.data.clone()
			if v, ok := next.Schedules[e.ScheduleID]; ok && v.Revision == e.ScheduleRevision {
				v.Enabled = false
				v.PauseReason = "target unavailable"
				v.Revision++
				v.UpdatedAt = s.now().UTC()
				next.Schedules[v.ID] = v
			}
			cur := next.Executions[e.ID]
			cur.finish(s.now().UTC(), Failed, "target unavailable")
			next.Executions[e.ID] = cur
			if saveErr := s.commit(next, e.SessionID); saveErr != nil {
				s.poisonStore()
				slog.Error("scheduler: target pause failed; admission stopped", "err", saveErr)
			}
			s.mu.Unlock()
			return
		}
		if errors.Is(err, ErrRejected) {
			s.finish(e, RunResult{Failed, "run admission rejected"}, "")
			return
		}
		s.finish(e, RunResult{Interrupted, "admission failed or uncertain"}, "")
		return
	}
	if h != nil {
		defer h.Release()
	}
	if h == nil || h.ID() == "" {
		s.finish(e, RunResult{Interrupted, "executor returned invalid handle"}, "")
		return
	}
	s.mu.Lock()
	next := s.data.clone()
	cur := next.Executions[e.ID]
	cur.State = Accepted
	cur.RunID = h.ID()
	next.Executions[e.ID] = cur
	err = s.commit(next, e.SessionID)
	s.mu.Unlock()
	if err != nil {
		// Never abandon an accepted Run whose linkage could not be persisted.
		_ = h.Cancel()
		slog.Error("scheduler: accepted linkage persistence failed", "err", err)
	}
	// The executor owns queue deadline and execution timeout separately.
	// Release the dispatch claim as soon as RunID is durably linked.
	releaseDispatch()
	res, waitErr := h.Wait(ctx)
	if waitErr != nil {
		_ = h.Cancel()
		// Wait for actual terminal state, not merely cancellation acceptance.
		res, waitErr = h.Wait(ctx)
		if waitErr != nil {
			if ctx.Err() != nil {
				return
			} // leave accepted durable linkage for next-start reconciliation
			res = RunResult{Interrupted, "run terminal result uncertain"}
		}
	}
	if !res.State.Terminal() {
		res = RunResult{Interrupted, "invalid run terminal state"}
	}
	s.finish(e, res, h.ID())
}
func (s *Service) finish(e Execution, res RunResult, runID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st == nil {
		return
	}
	next := s.data.clone()
	cur, ok := next.Executions[e.ID]
	if !ok || cur.State.Terminal() {
		return
	}
	if runID != "" {
		cur.RunID = runID
	}
	cur.finish(s.now().UTC(), res.State, res.Reason)
	next.Executions[e.ID] = cur
	if err := s.commit(next, cur.SessionID); err != nil {
		s.poisonStore()
		slog.Error("scheduler: terminal persistence failed; admission stopped until restart", "execution", e.ID, "err", err)
	}
}
