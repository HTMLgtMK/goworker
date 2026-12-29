//go:build unix

package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct{ ns atomic.Int64 }

func (c *fakeClock) now() time.Time          { return time.Unix(0, c.ns.Load()).UTC() }
func (c *fakeClock) advance(d time.Duration) { c.ns.Add(int64(d)) }
func newClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(time.Now().UTC().Truncate(time.Second).UnixNano())
	return c
}

type fakeHandle struct {
	id       string
	done     chan struct{}
	once     sync.Once
	state    atomic.Value
	released atomic.Bool
}

func (h *fakeHandle) ID() string { return h.id }
func (h *fakeHandle) Wait(ctx context.Context) (RunResult, error) {
	select {
	case <-h.done:
		return h.state.Load().(RunResult), nil
	case <-ctx.Done():
		return RunResult{}, ctx.Err()
	}
}
func (h *fakeHandle) Cancel() error { h.complete(Cancelled); return nil }
func (h *fakeHandle) Release()      { h.released.Store(true) }
func (h *fakeHandle) complete(state State) {
	h.once.Do(func() { h.state.Store(RunResult{State: state}); close(h.done) })
}

type fakeExecutor struct {
	mu         sync.Mutex
	busy       bool
	block      bool
	invalid    bool
	submits    []Execution
	handles    []*fakeHandle
	recoveries []Execution
	recovered  RunResult
}

func (f *fakeExecutor) ValidateSession(_ context.Context, s string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.invalid || s == "missing" {
		return ErrTargetUnavailable
	}
	return nil
}
func (f *fakeExecutor) Submit(_ context.Context, e Execution) (RunHandle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.submits = append(f.submits, e)
	if f.invalid {
		return nil, ErrTargetUnavailable
	}
	if f.busy {
		return nil, ErrBusy
	}
	h := &fakeHandle{id: "run_" + e.ID, done: make(chan struct{})}
	f.handles = append(f.handles, h)
	if !f.block {
		h.complete(Completed)
	}
	return h, nil
}
func (f *fakeExecutor) Recover(_ context.Context, e Execution) (string, RunResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recoveries = append(f.recoveries, e)
	if f.recovered.State != "" {
		return "recovered_run", f.recovered, nil
	}
	return "", RunResult{State: Interrupted}, nil
}
func (f *fakeExecutor) calls() int        { f.mu.Lock(); defer f.mu.Unlock(); return len(f.submits) }
func (f *fakeExecutor) setBusy(b bool)    { f.mu.Lock(); f.busy = b; f.mu.Unlock() }
func (f *fakeExecutor) setInvalid(b bool) { f.mu.Lock(); f.invalid = b; f.mu.Unlock() }
func (f *fakeExecutor) handle() *fakeHandle {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.handles) == 0 {
		return nil
	}
	return f.handles[len(f.handles)-1]
}

func startTestService(t *testing.T, dir string, f *fakeExecutor, c *fakeClock) *Service {
	t.Helper()
	s := New(dir, f, nil)
	s.now = c.now
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
	})
	return s
}
func define(c *fakeClock, sid string) Definition {
	return Definition{Name: "weather", SessionID: sid, Prompt: "Check weather", Trigger: Trigger{Type: "once", At: c.now().Add(time.Minute)}, GraceSeconds: 30, TimeoutSeconds: 30}
}
func waitUntil(t *testing.T, fn func() bool) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(end) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond * 5)
	}
}
func expectState(t *testing.T, s *Service, v Schedule, want State) Execution {
	t.Helper()
	var result Execution
	waitUntil(t, func() bool {
		es, err := s.Executions(v.SessionID, v.ID)
		if err != nil {
			return false
		}
		for _, e := range es {
			if e.State == want {
				result = e
				return true
			}
		}
		return false
	})
	return result
}
func TestOncePersistenceAndRecovery(t *testing.T) {
	dir := t.TempDir()
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, dir, f, c)
	v, err := s.Create(context.Background(), define(c, "session-A"))
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Minute)
	s.signal()
	e := expectState(t, s, v, Completed)
	if e.RunID == "" || e.Prompt != "" || f.calls() != 1 {
		t.Fatalf("execution = %+v calls=%d", e, f.calls())
	}
	if e.ID != occurrenceID(v.ID, v.NextRunAt, "") {
		t.Fatal("unstable occurrence identity")
	}
	assertRetiredOnce(t, s, v)
	if err = s.Stop(); err != nil {
		t.Fatal(err)
	}
	f2 := &fakeExecutor{}
	reopened := startTestService(t, dir, f2, c)
	assertRetiredOnce(t, reopened, v)
	expectState(t, reopened, v, Completed)
	c.advance(time.Hour)
	reopened.tick(reopened.ctx)
	if f2.calls() != 0 {
		t.Fatal("completed occurrence resubmitted")
	}
}
func TestBusyRetryAndManualIdempotency(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{busy: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "session-A"))
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.RunNow(v.SessionID, v.ID, "one")
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.data.Executions[first.ID].State == Pending && !s.data.Executions[first.ID].RetryAt.IsZero()
	})
	retry, err := s.RunNow(v.SessionID, v.ID, "one")
	if err != nil || first.ID != retry.ID {
		t.Fatalf("retry: %+v %v", retry, err)
	}
	if _, err = s.RunNow(v.SessionID, v.ID, "two"); !errors.Is(err, ErrBusy) {
		t.Fatalf("overlap=%v", err)
	}
	f.setBusy(false)
	c.advance(4 * time.Second)
	s.signal()
	got := expectState(t, s, v, Completed)
	if got.ID != first.ID || f.calls() != 2 {
		t.Fatalf("got=%+v calls=%d", got, f.calls())
	}
	retry, err = s.RunNow(v.SessionID, v.ID, "one")
	if err != nil || retry.ID != got.ID {
		t.Fatal("manual retry duplicated")
	}
}
func TestPauseScopeAndRevision(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{busy: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Get("B", v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err = s.Pause("A", v.ID, 99); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err = s.RunNow("A", v.ID, "manual"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return f.calls() > 0 })
	paused, err := s.Pause("A", v.ID, v.Revision)
	if err != nil {
		t.Fatal(err)
	}
	expectState(t, s, v, Skipped)
	if paused.Enabled || paused.Revision != 2 {
		t.Fatal(paused)
	}
	if !s.ProtectsSession("A") || s.ProtectsSession("B") {
		t.Fatal("incorrect logical retention")
	}
	resumed, err := s.Resume(context.Background(), "A", v.ID, paused.Revision)
	if err != nil || !resumed.Enabled {
		t.Fatal(resumed, err)
	}
	deleted, err := s.Delete("A", v.ID, resumed.Revision)
	if err != nil || !deleted.Deleted {
		t.Fatal(deleted, err)
	}
	if s.ProtectsSession("A") {
		t.Fatal("deleted schedule retained empty session")
	}
	if lenMust(s.List("A")) != 0 {
		t.Fatal("deleted schedule visible")
	}
	expectState(t, s, v, Skipped)
}
func lenMust(v []Schedule, err error) int {
	if err != nil {
		panic(err)
	}
	return len(v)
}
func TestCronMissedAndTimezone(t *testing.T) {
	tr := Trigger{Type: "cron", Expression: "0 8 * * *", Timezone: "Asia/Shanghai"}
	at, err := tr.next(time.Date(2026, 12, 24, 0, 1, 0, 0, time.UTC))
	if err != nil || !at.Equal(time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)) {
		t.Fatal(at, err)
	}
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	d := define(c, "A")
	d.Trigger = Trigger{Type: "cron", Expression: "* * * * *", Timezone: "UTC"}
	d.GraceSeconds = 5
	v, err := s.Create(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	c.advance(time.Hour)
	s.signal()
	expectState(t, s, v, Skipped)
	if f.calls() != 0 {
		t.Fatal("missed recurrence executed")
	}
	got, err := s.Get("A", v.ID)
	if err != nil || !got.NextRunAt.After(c.now()) {
		t.Fatal(got, err)
	}
	es, _ := s.Executions("A", v.ID)
	if len(es) != 1 {
		t.Fatal("unexpected backfill", len(es))
	}
}
func TestAmbiguousAdmissionRecoveredWithoutRetry(t *testing.T) {
	dir := t.TempDir()
	c := newClock()
	f := &fakeExecutor{recovered: RunResult{State: Completed}}
	st, data, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	v := Schedule{ID: "schedule_old", Revision: 1, Definition: define(c, "A"), Enabled: true, NextRunAt: c.now().Add(time.Hour)}
	e := newExecution(v, c.now(), "")
	e.State = Dispatching
	data.Schedules[v.ID] = v
	data.Executions[e.ID] = e
	if err = st.save(data); err != nil {
		t.Fatal(err)
	}
	if err = st.close(); err != nil {
		t.Fatal(err)
	}
	s := startTestService(t, dir, f, c)
	got := expectState(t, s, v, Completed)
	if got.RunID != "recovered_run" || f.calls() != 0 || len(f.recoveries) != 1 {
		t.Fatal(got, f.calls())
	}
}
func TestTargetInvalidation(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	f.setInvalid(true)
	c.advance(time.Minute)
	s.signal()
	expectState(t, s, v, Failed)
	assertRetiredOnce(t, s, v)
}

func TestManualTargetInvalidationPreservesFutureOnce(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	f.setInvalid(true)
	if _, err := s.RunNow("A", v.ID, "manual"); err != nil {
		t.Fatal(err)
	}
	expectState(t, s, v, Failed)
	got, err := s.Get("A", v.ID)
	if err != nil || got.Enabled || got.PauseReason != "target unavailable" || !got.NextRunAt.Equal(v.NextRunAt) {
		t.Fatal(got, err)
	}
}
func TestStoreExclusiveAndCorruptFailClosed(t *testing.T) {
	dir := t.TempDir()
	st, _, err := openStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if other, _, err := openStore(dir); err == nil {
		other.close()
		t.Fatal("double lock")
	}
	if err = st.close(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "state.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if other, _, err := openStore(dir); err == nil {
		other.close()
		t.Fatal("corrupt store accepted")
	}
}
func TestStopCancelsAndReleasesAcceptedRun(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{block: true}
	s := startTestService(t, t.TempDir(), f, c)
	v, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.RunNow("A", v.ID, "manual"); err != nil {
		t.Fatal(err)
	}
	expectState(t, s, v, Accepted)
	h := f.handle()
	if err = s.Stop(); err != nil {
		t.Fatal(err)
	}
	if !h.released.Load() {
		t.Fatal("handle release omitted")
	}
	select {
	case <-h.done:
	default:
		t.Fatal("active run not cancelled")
	}
}

func TestCronCoalescesOnlyEligibleOccurrence(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	d := define(c, "A")
	d.Trigger = Trigger{Type: "cron", Expression: "* * * * *", Timezone: "UTC"}
	d.GraceSeconds = 20
	d.MisfirePolicy = "fire_once"
	v, err := s.Create(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	// Jump to ten seconds after a newer scheduled minute, far beyond the
	// original due time. Exactly one current occurrence remains eligible.
	newer := v.NextRunAt.Add(10 * time.Minute)
	c.ns.Store(newer.Add(10 * time.Second).UnixNano())
	s.signal()
	e := expectState(t, s, v, Completed)
	if !e.ScheduledAt.Equal(newer) || f.calls() != 1 {
		t.Fatal(e, f.calls())
	}
	es, _ := s.Executions("A", v.ID)
	if len(es) != 1 {
		t.Fatal("unbounded catchup")
	}
}

func TestMobileToolRestrictionCannotBeRelaxedOnUpdate(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{}
	s := startTestService(t, t.TempDir(), f, c)
	d := define(c, "A")
	d.HostDefaultsDisabled = true
	v, err := s.Create(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	d.HostDefaultsDisabled = false
	v, err = s.Update(context.Background(), "A", v.ID, v.Revision, d)
	if err != nil || !v.HostDefaultsDisabled {
		t.Fatal(v, err)
	}
	e, err := s.RunNow("A", v.ID, "manual")
	if err != nil || !e.HostDefaultsDisabled {
		t.Fatal(e, err)
	}
}

// A blocked accepted occurrence must not hold the scheduler dispatch claim.
func TestAcceptedOccurrenceDoesNotBlockOtherSessions(t *testing.T) {
	c := newClock()
	f := &fakeExecutor{block: true}
	s := startTestService(t, t.TempDir(), f, c)
	a, err := s.Create(context.Background(), define(c, "A"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Create(context.Background(), define(c, "B"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.RunNow("A", a.ID, "a"); err != nil {
		t.Fatal(err)
	}
	expectState(t, s, a, Accepted)
	ha := f.handle()
	if _, err = s.RunNow("B", b.ID, "b"); err != nil {
		t.Fatal(err)
	}
	expectState(t, s, b, Accepted)
	hb := f.handle()
	if ha == hb {
		t.Fatal("second execution was not admitted")
	}
	hb.complete(Completed)
	expectState(t, s, b, Completed)
	ha.complete(Completed)
	expectState(t, s, a, Completed)
}
