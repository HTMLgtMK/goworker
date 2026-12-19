package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestSchedulerRecoversSessionWithoutHint(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID:   "session-a",
		Incarnation: "incarnation-a",
		Generation:  1,
		Refs:        []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-a"}}}}
	worker := New(store, reader, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100})

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("recover and process session: %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d, want 1 after startup reconciliation", provider.calls)
	}
}

func TestSchedulerRetryLimitAndIdleOrQuotaAdmission(t *testing.T) {
	t.Run("idle does not call provider", func(t *testing.T) {
		provider := &fakeExtractor{}
		worker := newTestScheduler(t, &fakeEvidenceReader{}, provider)
		if err := worker.RunOnce(context.Background()); err != nil {
			t.Fatalf("idle run: %v", err)
		}
		if provider.calls != 0 {
			t.Fatalf("provider calls while idle = %d, want 0", provider.calls)
		}
	})

	t.Run("quota denies provider admission", func(t *testing.T) {
		reader := &fakeEvidenceReader{snapshots: []Snapshot{{
			SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
			Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
		}}}
		provider := &fakeExtractor{}
		worker := newTestSchedulerWithConfig(t, reader, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 0})
		if err := worker.RunOnce(context.Background()); err != nil {
			t.Fatalf("quota-limited run: %v", err)
		}
		if provider.calls != 0 {
			t.Fatalf("provider calls = %d with exhausted quota, want 0", provider.calls)
		}
	})

	t.Run("attempts stop at configured bound", func(t *testing.T) {
		reader := &fakeEvidenceReader{snapshots: []Snapshot{{
			SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
			Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
		}}}
		provider := &fakeExtractor{err: errors.New("temporary provider failure")}
		now := time.Now().UTC().Truncate(time.Second)
		worker := newTestSchedulerWithConfig(t, reader, provider, Config{
			MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100,
			RetryBaseDelay: time.Second, RetryMaxDelay: time.Second, Now: func() time.Time { return now },
		})
		for i := 0; i < 2; i++ {
			if i == 1 {
				now = now.Add(2 * time.Second)
			}
			if err := worker.RunOnce(context.Background()); err == nil {
				t.Fatalf("run %d succeeded despite provider failure", i+1)
			}
		}
		if err := worker.RunOnce(context.Background()); err != nil {
			t.Fatalf("run after retry exhaustion: %v", err)
		}
		if provider.calls != 2 {
			t.Fatalf("provider calls = %d, want retry bound 2", provider.calls)
		}
	})
}

func TestSchedulerDoesNotRetryBeforeBackoffIsDue(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{err: errors.New("temporary provider failure")}
	now := time.Now().UTC().Truncate(time.Second)
	worker := New(store, reader, provider, Config{
		MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100,
		RetryBaseDelay: time.Second, RetryMaxDelay: time.Second, Now: func() time.Time { return now },
	})
	if err := worker.RunOnce(context.Background()); err == nil {
		t.Fatal("first provider failure was not returned")
	}
	reserved, charged, err := store.ExtractionBudget(context.Background(), extractionJobID("session-a", "incarnation-a", 1))
	if err != nil {
		t.Fatalf("read failed-attempt budget: %v", err)
	}
	if reserved != 0 || charged != 50 {
		t.Fatalf("failed-attempt budget = (%d, %d), want (0, 50)", reserved, charged)
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run before retry due: %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls before retry due = %d, want 1", provider.calls)
	}
	now = now.Add(2 * time.Second)
	if err := worker.RunOnce(context.Background()); err == nil {
		t.Fatal("provider failure after retry became due was not returned")
	}
	if provider.calls != 2 {
		t.Fatalf("provider calls after retry became due = %d, want 2", provider.calls)
	}
}

func TestSchedulerRejectsBudgetBelowMinimumAttemptAllowance(t *testing.T) {
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-budget", Incarnation: "incarnation-budget", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-budget", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{}
	worker := newTestSchedulerWithConfig(t, reader, provider, Config{
		MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100, MaxTokensPerJob: 1,
	})
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run with unallocatable per-job budget: %v", err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls with budget below one token per attempt = %d, want 0", provider.calls)
	}
}

func TestSchedulerReservesBudgetBeforeProviderCall(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-budget", Incarnation: "incarnation-budget", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-budget", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{beforeCall: func(batch Batch) {
		if batch.BudgetTokens != 50 {
			t.Fatalf("provider attempt allowance = %d, want reserved 50", batch.BudgetTokens)
		}
		reserved, _, err := store.ExtractionBudget(context.Background(), batch.ID)
		if err != nil {
			t.Fatalf("read reservation before provider call: %v", err)
		}
		if reserved != 50 {
			t.Fatalf("budget reserved before provider call = %d, want 50", reserved)
		}
	}}
	worker := New(store, reader, provider, Config{MaxAttempts: 2, DailyTokenQuota: 100, MaxTokensPerJob: 100})
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run extraction: %v", err)
	}
	reserved, usage, err := store.ExtractionBudget(context.Background(), extractionJobID("session-budget", "incarnation-budget", 1))
	if err != nil {
		t.Fatalf("read settled budget: %v", err)
	}
	if reserved != 0 || usage != 50 {
		t.Fatalf("settled budget = (%d, %d), want (0, 50)", reserved, usage)
	}
}

func TestSchedulerKeepsPersistedAttemptLimitAfterRestart(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{err: errors.New("temporary provider failure")}
	now := time.Now()
	first := New(store, reader, provider, Config{
		MaxAttempts: 2, DailyTokenQuota: 100,
		RetryBaseDelay: time.Second, RetryMaxDelay: time.Second, Now: func() time.Time { return now },
	})
	if err := first.RunOnce(context.Background()); err == nil {
		t.Fatal("first provider failure was not returned")
	}
	restarted := New(store, reader, provider, Config{
		MaxAttempts: 5, DailyTokenQuota: 100,
		RetryBaseDelay: time.Second, RetryMaxDelay: time.Second, Now: func() time.Time { return now },
	})
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("run before retry is due after config change: %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls before retry is due = %d, want 1", provider.calls)
	}
	now = now.Add(2 * time.Second)
	if err := restarted.RunOnce(context.Background()); err == nil {
		t.Fatal("second provider failure was not returned")
	}
	jobs, err := store.RecoverableExtractions(context.Background(), now)
	if err != nil {
		t.Fatalf("read retry state: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Status != "failed" || jobs[0].MaxAttempts != 2 || jobs[0].Attempts != 2 {
		t.Fatalf("persisted retry state = %+v, want terminal failure after two attempts", jobs)
	}
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("reconcile exhausted job: %v", err)
	}
	if provider.calls != 2 {
		t.Fatalf("provider calls after config change = %d, want 2", provider.calls)
	}
}

func TestSchedulerCoalescesHintsAndStopsOnCancellation(t *testing.T) {
	reader := &observedEvidenceReader{calls: make(chan struct{}, 4)}
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	worker := New(store, reader, &fakeExtractor{}, Config{ReconcileInterval: time.Hour})
	worker.Notify()
	worker.Notify()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- worker.Run(ctx) }()

	for range 2 {
		select {
		case <-reader.calls:
		case <-time.After(2 * time.Second):
			t.Fatal("scheduler did not run initial and coalesced reconciliations")
		}
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	select {
	case <-reader.calls:
		t.Fatal("coalesced hints caused an unexpected extra reconciliation")
	default:
	}
}

func TestSchedulerEligibilityHonorsIdleTriggerAndEvidenceThreshold(t *testing.T) {
	worker := &Scheduler{config: Config{IdleAfter: time.Minute, MinEvidence: 2}}
	for _, tc := range []struct {
		name     string
		snapshot Snapshot
		want     bool
	}{
		{name: "idle", snapshot: Snapshot{Idle: true}, want: true},
		{name: "explicit trigger", snapshot: Snapshot{Trigger: "checkpoint"}, want: true},
		{name: "below evidence threshold", snapshot: Snapshot{Refs: []EvidenceRef{{MessageID: "a"}}}, want: false},
		{name: "threshold reached", snapshot: Snapshot{Refs: []EvidenceRef{{MessageID: "a"}, {MessageID: "b"}}}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := worker.eligible(tc.snapshot); got != tc.want {
				t.Fatalf("eligible() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestSchedulerRetryDelayIsCapped(t *testing.T) {
	worker := newTestSchedulerWithConfig(t, &fakeEvidenceReader{}, &fakeExtractor{}, Config{
		DailyTokenQuota: 100, RetryBaseDelay: time.Second, RetryMaxDelay: 2 * time.Second,
	})
	for _, tc := range []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: time.Second},
		{attempt: 2, want: 2 * time.Second},
		{attempt: 5, want: 2 * time.Second},
	} {
		if got := worker.retryDelay(tc.attempt); got != tc.want {
			t.Errorf("retryDelay(%d) = %s, want %s", tc.attempt, got, tc.want)
		}
	}
}

func TestSchedulerCancellationStopsProviderWork(t *testing.T) {
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{started: make(chan struct{}), waitForCancellation: true}
	worker := newTestScheduler(t, reader, provider)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := make(chan error, 1)
	go func() { result <- worker.RunOnce(ctx) }()
	<-provider.started
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce error = %v, want context.Canceled", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d, want one cancelled in-flight call", provider.calls)
	}
}

func TestSchedulerDoesNotRepeatProviderCallAfterCandidateCommit(t *testing.T) {
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-a", Incarnation: "incarnation-a", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-a", HeadOffset: 12}},
	}}}
	provider := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-a"}}}}
	worker := newTestScheduler(t, reader, provider)

	for i := 0; i < 2; i++ {
		if err := worker.RunOnce(context.Background()); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d after durable candidate commit and restart scan, want 1", provider.calls)
	}
}

func newTestScheduler(t *testing.T, reader *fakeEvidenceReader, provider *fakeExtractor) *Scheduler {
	t.Helper()
	return newTestSchedulerWithConfig(t, reader, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100})
}

func newTestSchedulerWithConfig(t *testing.T, reader *fakeEvidenceReader, provider *fakeExtractor, config Config) *Scheduler {
	t.Helper()
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return New(store, reader, provider, config)
}

type fakeEvidenceReader struct {
	snapshots []Snapshot
}

func (r *fakeEvidenceReader) ListEligible(context.Context) ([]Snapshot, error) {
	return r.snapshots, nil
}

type observedEvidenceReader struct {
	calls chan struct{}
}

func (r *observedEvidenceReader) ListEligible(context.Context) ([]Snapshot, error) {
	select {
	case r.calls <- struct{}{}:
	default:
	}
	return nil, nil
}

type fakeExtractor struct {
	calls               int
	result              Result
	err                 error
	started             chan struct{}
	waitForCancellation bool
	beforeCall          func(Batch)
}

func (p *fakeExtractor) Extract(ctx context.Context, batch Batch) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if p.beforeCall != nil {
		p.beforeCall(batch)
	}
	p.calls++
	if p.started != nil {
		close(p.started)
	}
	if p.waitForCancellation {
		<-ctx.Done()
		return Result{}, ctx.Err()
	}
	return p.result, p.err
}
