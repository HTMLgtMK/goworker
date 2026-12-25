package scheduler

import (
	"context"
	"log/slog"
	"time"
)

func (s *Service) loop(ctx context.Context) {
	defer s.wg.Done()
	for {
		s.tick(ctx)
		timer := time.NewTimer(s.nextDelay())
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-s.wake:
			timer.Stop()
		}
	}
}

// Wait for the earliest due item, not a fixed polling ticker when the user
// has no schedules. A bounded 30s recheck observes wall-clock jumps.
func (s *Service) nextDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	delay := 30 * time.Second
	if !s.available() {
		return delay
	}
	now := s.now()
	consider := func(t time.Time) {
		if t.IsZero() {
			delay = 0
			return
		}
		if d := t.Sub(now); d < delay {
			delay = d
		}
	}
	for _, v := range s.data.Schedules {
		if v.Enabled && !v.Deleted && !v.NextRunAt.IsZero() {
			consider(v.NextRunAt)
		}
	}
	for _, e := range s.data.Executions {
		if e.State != Pending {
			continue
		}
		consider(e.Deadline)
		if !s.dispatching {
			consider(e.RetryAt)
		}
	}
	if delay < 250*time.Millisecond {
		return 250 * time.Millisecond
	}
	return delay
}
func (s *Service) tick(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() || ctx.Err() != nil {
		return
	}
	now := s.now().UTC()
	due := false
	for _, v := range s.data.Schedules {
		if v.Enabled && !v.Deleted && !v.NextRunAt.IsZero() && !now.Before(v.NextRunAt) {
			due = true
			break
		}
	}
	if !due {
		for _, e := range s.data.Executions {
			if e.State == Pending && (now.After(e.Deadline) || (!s.dispatching && !now.Before(e.RetryAt))) {
				due = true
				break
			}
		}
	}
	if !due {
		return
	}
	next := s.data.clone()
	var changed []string
	for k, e := range next.Executions {
		if e.State == Pending && (now.After(e.Deadline) || !eligiblePending(next, e)) {
			reason := "execution expired"
			if !eligiblePending(next, e) {
				reason = "no longer eligible"
			}
			e.finish(now, Skipped, reason)
			next.Executions[k] = e
			changed = append(changed, e.SessionID)
		}
	}
	for k, v := range next.Schedules {
		if !v.Enabled || v.Deleted || v.NextRunAt.IsZero() || now.Before(v.NextRunAt) {
			continue
		}
		if !makeRoom(&next) {
			continue
		}
		occurrenceAt := v.NextRunAt
		// Coalesce only one eligible missed occurrence within grace. Do not
		// iterate historical occurrences or run expired work after a long sleep.
		if v.Trigger.Type == "cron" && v.MisfirePolicy == "fire_once" && now.After(occurrenceAt.Add(time.Duration(v.GraceSeconds)*time.Second)) {
			earliest := now.Add(-time.Duration(v.GraceSeconds)*time.Second - time.Nanosecond)
			if eligible, err := v.Trigger.next(earliest); err == nil && !eligible.IsZero() && !eligible.After(now) && eligible.After(occurrenceAt) {
				occurrenceAt = eligible
			}
		}
		e := newExecution(v, occurrenceAt, "")
		if now.After(e.Deadline) {
			e.finish(now, Skipped, "missed trigger")
		}
		if !e.State.Terminal() && hasActive(next, v.ID) {
			e.finish(now, Skipped, "previous execution active")
		}
		nextAt, err := v.Trigger.next(now)
		if err != nil {
			v.Enabled = false
			v.PauseReason = "invalid trigger"
			v.NextRunAt = time.Time{}
		}
		if err == nil {
			v.NextRunAt = nextAt
		}
		// A once schedule has no future trigger. Keep it available until its
		// executions settle; commit retires exhausted definitions atomically.
		v.UpdatedAt = now
		next.Schedules[k] = v
		if _, duplicate := next.Executions[e.ID]; !duplicate {
			next.Executions[e.ID] = e
		}
		changed = append(changed, v.SessionID)
	}
	if !s.dispatching {
		var selected Execution
		for _, e := range next.Executions {
			if e.State == Pending && !now.Before(e.RetryAt) && (selected.ID == "" || e.ScheduledAt.Before(selected.ScheduledAt) || (e.ScheduledAt.Equal(selected.ScheduledAt) && e.ID < selected.ID)) {
				selected = e
			}
		}
		if selected.ID != "" {
			selected.State = Dispatching
			selected.StartedAt = now
			next.Executions[selected.ID] = selected
			changed = append(changed, selected.SessionID)
			if err := s.commit(next, changed...); err != nil {
				slog.Error("scheduler: claim failed", "err", err)
				return
			}
			s.dispatching = true
			s.wg.Add(1)
			go s.execute(ctx, selected)
			return
		}
	}
	if len(changed) > 0 {
		if err := s.commit(next, changed...); err != nil {
			slog.Error("scheduler: advance failed", "err", err)
		}
	}
}

func eligiblePending(data snapshot, e Execution) bool {
	v, ok := data.Schedules[e.ScheduleID]
	return ok && !v.Deleted && v.Enabled && v.SessionID == e.SessionID && v.Revision == e.ScheduleRevision
}
