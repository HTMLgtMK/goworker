package scheduler

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"
)

func (s *Service) Create(ctx context.Context, d Definition) (Schedule, error) {
	normalized, err := d.normalized(s.now())
	if err != nil {
		return Schedule{}, err
	}
	s.mu.Lock()
	available := s.available()
	s.mu.Unlock()
	if !available {
		return Schedule{}, ErrUnavailable
	}
	if err = s.executor.ValidateSession(ctx, normalized.SessionID); err != nil {
		return Schedule{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return Schedule{}, ErrUnavailable
	}
	now := s.now().UTC()
	nextAt, err := normalized.Trigger.next(now)
	if err != nil || nextAt.IsZero() {
		return Schedule{}, errors.New("scheduler: trigger no longer has a future occurrence")
	}
	count := 0
	for _, v := range s.data.Schedules {
		if !v.Deleted {
			count++
		}
	}
	if count >= maxSchedules {
		return Schedule{}, errors.New("scheduler: schedule limit reached")
	}
	v := Schedule{Definition: normalized, ID: id("schedule"), Revision: 1, Enabled: true, NextRunAt: nextAt, CreatedAt: now, UpdatedAt: now}
	next := s.data.clone()
	pruneDeleted(&next)
	next.Schedules[v.ID] = v
	if err = s.commit(next, v.SessionID); err != nil {
		return Schedule{}, err
	}
	return v, nil
}
func (s *Service) getLocked(sessionID, scheduleID string) (Schedule, error) {
	v, ok := s.data.Schedules[scheduleID]
	if !ok || v.SessionID != sessionID || v.Deleted {
		return Schedule{}, ErrNotFound
	}
	return v, nil
}
func (s *Service) Get(sessionID, scheduleID string) (Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return Schedule{}, ErrUnavailable
	}
	return s.getLocked(sessionID, scheduleID)
}
func (s *Service) List(sessionID string) ([]Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return nil, ErrUnavailable
	}
	out := []Schedule{}
	for _, v := range s.data.Schedules {
		if !v.Deleted && v.SessionID == sessionID {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *Service) mutate(sessionID, scheduleID string, revision uint64, fn func(*Schedule, time.Time) error, dropPending bool) (Schedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return Schedule{}, ErrUnavailable
	}
	v, err := s.getLocked(sessionID, scheduleID)
	if err != nil {
		return Schedule{}, err
	}
	if revision == 0 || revision != v.Revision {
		return Schedule{}, ErrConflict
	}
	now := s.now().UTC()
	if err = fn(&v, now); err != nil {
		return Schedule{}, err
	}
	v.Revision++
	v.UpdatedAt = now
	next := s.data.clone()
	next.Schedules[v.ID] = v
	if dropPending {
		for k, e := range next.Executions {
			if e.ScheduleID == v.ID && e.State == Pending {
				e.finish(now, Skipped, "schedule changed before admission")
				next.Executions[k] = e
			}
		}
	}
	if err = s.commit(next, v.SessionID); err != nil {
		return Schedule{}, err
	}
	return s.data.Schedules[v.ID], nil
}

func (s *Service) Update(ctx context.Context, sessionID, scheduleID string, revision uint64, d Definition) (Schedule, error) {
	if d.SessionID != sessionID {
		return Schedule{}, errors.New("scheduler: cannot change target session")
	}
	// Authorize ownership/revision before probing the target.
	old, err := s.Get(sessionID, scheduleID)
	if err != nil {
		return Schedule{}, err
	}
	if old.Revision != revision {
		return Schedule{}, ErrConflict
	}
	normalized, err := d.normalized(s.now())
	if err != nil {
		return Schedule{}, err
	}
	if err = s.executor.ValidateSession(ctx, sessionID); err != nil {
		return Schedule{}, err
	}
	return s.mutate(sessionID, scheduleID, revision, func(v *Schedule, now time.Time) error {
		at, err := normalized.Trigger.next(now)
		if err != nil || at.IsZero() {
			return errors.New("scheduler: trigger has no future occurrence")
		}
		normalized.HostDefaultsDisabled = normalized.HostDefaultsDisabled || v.HostDefaultsDisabled
		v.Definition = normalized
		v.NextRunAt = at
		return nil
	}, true)
}
func (s *Service) Pause(sessionID, scheduleID string, revision uint64) (Schedule, error) {
	return s.mutate(sessionID, scheduleID, revision, func(v *Schedule, _ time.Time) error { v.Enabled = false; v.PauseReason = "paused"; return nil }, true)
}
func (s *Service) Resume(ctx context.Context, sessionID, scheduleID string, revision uint64) (Schedule, error) {
	old, err := s.Get(sessionID, scheduleID)
	if err != nil {
		return Schedule{}, err
	}
	if old.Revision != revision {
		return Schedule{}, ErrConflict
	}
	if err = s.executor.ValidateSession(ctx, sessionID); err != nil {
		return Schedule{}, err
	}
	return s.mutate(sessionID, scheduleID, revision, func(v *Schedule, now time.Time) error {
		at, err := v.Trigger.next(now)
		if err != nil || at.IsZero() {
			return errors.New("scheduler: trigger has no future occurrence")
		}
		v.Enabled = true
		v.PauseReason = ""
		v.NextRunAt = at
		return nil
	}, false)
}
func (s *Service) Delete(sessionID, scheduleID string, revision uint64) (Schedule, error) {
	return s.mutate(sessionID, scheduleID, revision, func(v *Schedule, _ time.Time) error {
		v.Enabled = false
		v.Deleted = true
		v.Prompt = ""
		v.PauseReason = "deleted"
		return nil
	}, true)
}

func (s *Service) Executions(sessionID, scheduleID string) ([]Execution, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return nil, ErrUnavailable
	}
	v, ok := s.data.Schedules[scheduleID]
	if !ok || v.SessionID != sessionID {
		return nil, ErrNotFound
	}
	out := []Execution{}
	for _, e := range s.data.Executions {
		if e.ScheduleID == scheduleID {
			e.Prompt = ""
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ScheduledAt.After(out[j].ScheduledAt) })
	return out, nil
}
func (s *Service) RunNow(sessionID, scheduleID, requestID string) (Execution, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return Execution{}, ErrUnavailable
	}
	if strings.TrimSpace(requestID) == "" || len(requestID) > 256 {
		return Execution{}, errors.New("scheduler: request_id is required")
	}
	// Authorize the tombstoned definition too: a Run can delete its own
	// schedule, but a retry must still return the same retained execution.
	v, ok := s.data.Schedules[scheduleID]
	if !ok || v.SessionID != sessionID {
		return Execution{}, ErrNotFound
	}
	executionID := occurrenceID(v.ID, time.Time{}, requestID)
	if e, ok := s.data.Executions[executionID]; ok && e.SessionID == sessionID && e.ScheduleID == v.ID && e.ManualRequestID == requestID {
		e.Prompt = ""
		return e, nil
	}
	if v.Deleted {
		return Execution{}, ErrNotFound
	}
	if !v.Enabled {
		return Execution{}, errors.New("scheduler: schedule is paused")
	}
	if hasActive(s.data, v.ID) {
		return Execution{}, ErrBusy
	}
	next := s.data.clone()
	if !makeRoom(&next) {
		return Execution{}, errors.New("scheduler: execution limit reached")
	}
	e := newExecution(v, s.now().UTC(), requestID)
	next.Executions[e.ID] = e
	if err := s.commit(next, v.SessionID); err != nil {
		return Execution{}, err
	}
	e.Prompt = ""
	return e, nil
}

// PauseTarget is a best-effort invalidation after successful session archive.
// Submit independently revalidates the target even if this write fails.
func (s *Service) PauseTarget(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.available() {
		return ErrUnavailable
	}
	next := s.data.clone()
	now := s.now().UTC()
	changed := false
	for key, v := range next.Schedules {
		if v.SessionID == sessionID && v.Enabled && !v.Deleted {
			v.Enabled = false
			v.PauseReason = "target unavailable"
			v.Revision++
			v.UpdatedAt = now
			next.Schedules[key] = v
			changed = true
		}
	}
	for k, e := range next.Executions {
		if e.SessionID == sessionID && e.State == Pending {
			e.finish(now, Skipped, "target unavailable")
			next.Executions[k] = e
			changed = true
		}
	}
	if changed {
		return s.commit(next, sessionID)
	}
	return nil
}
