//go:build unix

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func assertRetiredOnce(t *testing.T, s *Service, v Schedule) {
	t.Helper()
	if _, err := s.Get(v.SessionID, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("exhausted definition still gettable: %v", err)
	}
	list, err := s.List(v.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range list {
		if got.ID == v.ID {
			t.Fatalf("exhausted definition still visible: %+v", got)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	got, ok := s.data.Schedules[v.ID]
	if !ok || !got.Deleted || got.Enabled || got.Prompt != "" || got.PauseReason != "exhausted" || got.Revision <= v.Revision || !got.NextRunAt.IsZero() {
		t.Fatalf("tombstone not normalized: %+v", got)
	}
	if s.ProtectsSession(v.SessionID) {
		t.Fatal("exhausted definition still protects session")
	}
}

func TestOnceRetiresMissedOccurrence(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Hour)
	s.signal()
	got := expectState(t, s, v, Skipped)
	if got.ManualRequestID != "" || got.Reason != "missed trigger" || f.calls() != 0 {
		t.Fatal(got, f.calls())
	}
	assertRetiredOnce(t, s, v)
}

func TestOnceRetiresAfterBusyExpiry(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{busy: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute)
	s.signal()
	waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		e := s.data.Executions[occurrenceID(v.ID, v.NextRunAt, "")]
		return e.State == Pending && !e.RetryAt.IsZero()
	})
	if current, err := s.Get("A", v.ID); err != nil || !current.Enabled || !current.NextRunAt.IsZero() || !s.ProtectsSession("A") {
		t.Fatalf("active occurrence prematurely retired: %+v err=%v", current, err)
	}
	c.advance(time.Minute)
	s.signal()
	expectState(t, s, v, Skipped)
	assertRetiredOnce(t, s, v)
}

func TestOnceManualRunDoesNotConsumeNaturalTrigger(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	manual, err := s.RunNow("A", v.ID, "now")
	if err != nil {
		t.Fatal(err)
	}
	expectState(t, s, v, Completed)
	if current, err := s.Get("A", v.ID); err != nil || !current.Enabled || !current.NextRunAt.Equal(v.NextRunAt) || !s.ProtectsSession("A") {
		t.Fatalf("future trigger consumed early: %+v err=%v", current, err)
	}
	c.advance(time.Minute)
	s.signal()
	waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.data.Executions[occurrenceID(v.ID, v.NextRunAt, "")].State == Completed
	})
	assertRetiredOnce(t, s, v)
	retry, err := s.RunNow("A", v.ID, "now")
	if err != nil || retry.ID != manual.ID || retry.State != Completed || retry.Prompt != "" {
		t.Fatalf("manual retry after auto-retirement: %+v %v", retry, err)
	}
	if _, err := s.RunNow("A", v.ID, "new"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retired once accepted new manual run: %v", err)
	}
}

func TestOnceOverlappingManualRetiresOnlyAfterManualSettles(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{block: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunNow("A", v.ID, "active"); err != nil {
		t.Fatal(err)
	}
	expectState(t, s, v, Accepted)
	h := f.handle()
	c.advance(time.Minute)
	s.signal()
	e := expectState(t, s, v, Skipped)
	if e.ManualRequestID != "" || e.Reason != "previous execution active" {
		t.Fatal(e)
	}
	if current, err := s.Get("A", v.ID); err != nil || !current.Enabled || !current.NextRunAt.IsZero() || !s.ProtectsSession("A") {
		t.Fatalf("retired before active manual run settled: %+v err=%v", current, err)
	}
	h.complete(Completed)
	expectState(t, s, v, Completed)
	assertRetiredOnce(t, s, v)
	if f.calls() != 1 {
		t.Fatal("overlap executed", f.calls())
	}
}

func TestOnceRearmedWhileOldRunActive(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{block: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute)
	s.signal()
	expectState(t, s, v, Accepted)
	h := f.handle()
	rearmed, err := s.Update(context.Background(), "A", v.ID, v.Revision, define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	h.complete(Completed)
	expectState(t, s, v, Completed)
	current, err := s.Get("A", v.ID)
	if err != nil || current.Revision != rearmed.Revision || !current.Enabled || !current.NextRunAt.Equal(rearmed.NextRunAt) {
		t.Fatalf("old occurrence exhausted rearmed definition: %+v %v", current, err)
	}
	c.advance(time.Minute)
	s.signal()
	waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.data.Executions[occurrenceID(v.ID, rearmed.NextRunAt, "")].State == Accepted
	})
	f.handle().complete(Completed)
	waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.data.Executions[occurrenceID(v.ID, rearmed.NextRunAt, "")].State == Completed
	})
	assertRetiredOnce(t, s, rearmed)
}

// Legacy state can contain exhausted nondeleted definitions, including ones
// whose terminal execution was evicted. Recover both cases before admission.
func TestOnceRecoveryReclaimsLegacyCapacity(t *testing.T) {
	dir := t.TempDir()
	c := newClock()
	f := &fakeExecutor{recovered: RunResult{State: Interrupted}}
	st, data, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	var first, claimed, pruned Schedule
	for i := range maxSchedules {
		d := define(c, fmt.Sprintf("legacy-%d", i))
		d.Trigger.At = c.now().Add(-time.Minute)
		v := Schedule{ID: fmt.Sprintf("schedule_legacy_%d", i), Revision: 1, Definition: d, Enabled: true}
		data.Schedules[v.ID] = v
		switch i {
		case 0:
			first = v
			e := newExecution(v, d.Trigger.At, "")
			e.finish(c.now(), Completed, "")
			data.Executions[e.ID] = e
		case 1:
			claimed = v
			e := newExecution(v, d.Trigger.At, "")
			e.State = Dispatching
			data.Executions[e.ID] = e
		default:
			pruned = v
		}
	}
	if err = st.save(data); err != nil {
		t.Fatal(err)
	}
	if err = st.close(); err != nil {
		t.Fatal(err)
	}
	s := startTestService(t, dir, f, c)
	assertRetiredOnce(t, s, first)
	assertRetiredOnce(t, s, claimed)
	assertRetiredOnce(t, s, pruned)
	expectState(t, s, first, Completed)
	expectState(t, s, claimed, Interrupted)
	if f.calls() != 0 || len(f.recoveries) != 1 {
		t.Fatal("wrong recovery behavior", f.calls(), len(f.recoveries))
	}
	if _, err := s.Create(context.Background(), define(c, "new")); err != nil {
		t.Fatalf("exhausted definitions occupy capacity: %v", err)
	}
}

func TestOnceRecoveryPreservesPendingOccurrence(t *testing.T) {
	dir := t.TempDir()
	c := newClock()
	f := &fakeExecutor{block: true}
	st, data, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	d := define(c, "A")
	d.Trigger.At = c.now().Add(-time.Second)
	v := Schedule{ID: "schedule_pending", Revision: 1, Definition: d, Enabled: true}
	e := newExecution(v, d.Trigger.At, "")
	data.Schedules[v.ID] = v
	data.Executions[e.ID] = e
	if err = st.save(data); err != nil {
		t.Fatal(err)
	}
	if err = st.close(); err != nil {
		t.Fatal(err)
	}
	s := startTestService(t, dir, f, c)
	expectState(t, s, v, Accepted)
	if got, err := s.Get("A", v.ID); err != nil || !got.Enabled || !s.ProtectsSession("A") {
		t.Fatalf("unsettled occurrence deleted during recovery: %+v %v", got, err)
	}
	f.handle().complete(Completed)
	expectState(t, s, v, Completed)
	assertRetiredOnce(t, s, v)
}

func TestRunNowRetryAfterDeleteRetainsIdentityAndScope(t *testing.T) {
	dir := t.TempDir()
	c := newClock()
	f := &fakeExecutor{block: true}
	s := startTestService(t, dir, f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.RunNow("A", v.ID, "same")
	if err != nil {
		t.Fatal(err)
	}
	accepted := expectState(t, s, v, Accepted)
	if _, err := s.Delete("A", v.ID, v.Revision); err != nil {
		t.Fatal(err)
	}
	checkRetry := func(s *Service, state State) {
		t.Helper()
		got, err := s.RunNow("A", v.ID, "same")
		if err != nil || got.ID != first.ID || got.RunID != accepted.RunID || got.State != state || got.Prompt != "" {
			t.Fatalf("idempotency lost: %+v err=%v", got, err)
		}
		for _, tc := range [][2]string{{"B", "same"}, {"A", "new"}} {
			if _, err := s.RunNow(tc[0], v.ID, tc[1]); !errors.Is(err, ErrNotFound) {
				t.Fatalf("unauthorized/new request accepted: %v %v", tc, err)
			}
		}
	}
	checkRetry(s, Accepted)
	f.handle().complete(Completed)
	expectState(t, s, v, Completed)
	checkRetry(s, Completed)
	if err = s.Stop(); err != nil {
		t.Fatal(err)
	}
	reopened := startTestService(t, dir, &fakeExecutor{}, c)
	checkRetry(reopened, Completed)
	if f.calls() != 1 {
		t.Fatal("retry submitted duplicate", f.calls())
	}
}
