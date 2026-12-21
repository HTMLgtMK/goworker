package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestSchedulerQueuesDurableExtractionWithoutInlineProvider(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	provider := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-queued"}}}}
	worker := New(store, &fakeEvidenceReader{}, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100})
	snapshot := Snapshot{
		SessionID: "session-explicit", Incarnation: "incarnation-explicit", BranchID: "branch-explicit",
		HeadOffset: 36, Trigger: "explicit", Refs: []EvidenceRef{{MessageID: "message-explicit", HeadOffset: 36}},
	}
	jobID, err := worker.QueueExtraction(context.Background(), snapshot)
	if err != nil {
		t.Fatalf("queue explicit extraction: %v", err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls during durable enqueue = %d, want 0", provider.calls)
	}
	job, err := store.GetJob(context.Background(), jobID)
	if err != nil || job.Status != memory.JobQueued {
		t.Fatalf("persisted job = %+v, %v; want queued", job, err)
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("process queued extraction: %v", err)
	}
	job, err = store.GetJob(context.Background(), jobID)
	if err != nil || job.Status != memory.JobSucceeded || provider.calls != 1 {
		t.Fatalf("processed job = %+v, %v; provider calls=%d", job, err, provider.calls)
	}
}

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

func TestSchedulerDispatchesAfterRefreshingForgetGenerationWithinAttempt(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-stale-plan", Incarnation: "incarnation-stale-plan", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-stale-plan", HeadOffset: 12}},
	}}}
	extractor := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-stale-plan"}}}}
	consolidator := &fakeConsolidator{}
	worker := New(store, reader, extractor, Config{
		MaxAttempts: 1, MaxJobsPerRun: 1, DailyTokenQuota: 300, MaxTokensPerJob: 100,
	}, consolidator)
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("create candidate batch: %v", err)
	}
	item, err := store.Remember(context.Background(), memory.ManualInput{
		Key: "unrelated", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: []byte(`"en"`),
	})
	if err != nil {
		t.Fatalf("Remember(): %v", err)
	}
	if err := store.Forget(context.Background(), item.ID, item.Revision); err != nil {
		t.Fatalf("Forget(): %v", err)
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run with stale forget generation: %v", err)
	}
	if len(consolidator.jobs) != 1 {
		t.Fatalf("consolidation calls on refreshed generation = %d; want 1 in the same attempt", len(consolidator.jobs))
	}
	if consolidator.jobs[0].Attempts != 1 {
		t.Fatalf("attempt after refreshed generation = %d; want no retry charge", consolidator.jobs[0].Attempts)
	}
}

func TestSchedulerRecoversAndRunsConsolidationJob(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-consolidation", Incarnation: "incarnation-consolidation", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-consolidation", HeadOffset: 12}},
	}}}
	extractor := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-consolidation"}}}}
	consolidator := &fakeConsolidator{}
	worker := New(store, reader, extractor, Config{MaxAttempts: 2, MaxJobsPerRun: 1, DailyTokenQuota: 100}, consolidator)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("extract candidate: %v", err)
	}
	if len(consolidator.jobs) != 0 {
		t.Fatalf("consolidation jobs before next reconciliation = %+v, want none", consolidator.jobs)
	}
	expected, err := store.RecoverableConsolidations(context.Background(), time.Now())
	if err != nil {
		t.Fatalf("read T1-created consolidation job: %v", err)
	}
	if len(expected) != 1 || expected[0].BatchID != extractionJobID("session-consolidation", "incarnation-consolidation", 1)+"-batch" {
		t.Fatalf("recoverable consolidation jobs = %+v, want one T1-created batch job", expected)
	}
	if expected[0].JobID == expected[0].BatchID {
		t.Fatalf("consolidation job ID %q must differ from batch ID", expected[0].JobID)
	}

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run recovered consolidation: %v", err)
	}
	if len(consolidator.jobs) != 1 {
		t.Fatalf("consolidation calls = %d, want 1", len(consolidator.jobs))
	}
	job := consolidator.jobs[0]
	if job.JobID != expected[0].JobID || job.BatchID != expected[0].BatchID {
		t.Fatalf("consolidation job = %+v, want recovered T1 job %+v", job, expected[0])
	}
	if job.Attempts != 1 || job.BudgetTokens != 50 || extractor.calls != 1 {
		t.Fatalf("consolidation job = %+v, extraction calls = %d; want attempt 1, budget 50, no re-extraction", job, extractor.calls)
	}
}

func TestSchedulerRetainsBatchAfterConsolidationAttemptsExhaust(t *testing.T) {
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reader := &fakeEvidenceReader{snapshots: []Snapshot{{
		SessionID: "session-replan", Incarnation: "incarnation-replan", Generation: 1,
		Refs: []EvidenceRef{{MessageID: "message-replan", HeadOffset: 12}},
	}}}
	extractor := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate-replan"}}}}
	consolidator := &fakeConsolidator{err: errors.New("provider failed")}
	worker := New(store, reader, extractor, Config{MaxAttempts: 1, MaxJobsPerRun: 1, DailyTokenQuota: 300, MaxTokensPerJob: 100}, consolidator)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("create T1 candidate: %v", err)
	}
	if err := worker.RunOnce(context.Background()); err == nil {
		t.Fatalf("consolidation failure was not returned; calls = %+v, extraction calls = %d", consolidator.jobs, extractor.calls)
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run with terminal T2 failure: %v", err)
	}
	if extractor.calls != 1 || len(consolidator.jobs) != 1 {
		t.Fatalf("extraction/consolidation calls = %d/%d; want no automatic re-extraction", extractor.calls, len(consolidator.jobs))
	}
	progress, err := store.ExtractionProgress(context.Background(), "session-replan", "incarnation-replan")
	if err != nil {
		t.Fatalf("read pinned progress: %v", err)
	}
	if progress.ReservedBatchID != extractionJobID("session-replan", "incarnation-replan", 1)+"-batch" {
		t.Fatalf("reservation after terminal T2 failure = %q; want original batch pinned", progress.ReservedBatchID)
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

type fakeConsolidator struct {
	jobs []sqlite.ConsolidationJob
	err  error
}

func (p *fakeConsolidator) RunConsolidation(_ context.Context, job sqlite.ConsolidationJob) error {
	p.jobs = append(p.jobs, job)
	return p.err
}

func TestSchedulerRunContinuesAfterReconciliationErrorUntilCancelled(t *testing.T) {
	readErr := errors.New("reader unavailable")
	reader := &failingEvidenceReader{called: make(chan struct{}, 1), err: readErr}
	store, err := sqlite.Open(t.TempDir()+"/memory.sqlite", "owner-scheduler-test")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	worker := New(store, reader, &fakeExtractor{}, Config{ReconcileInterval: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- worker.Run(ctx) }()
	select {
	case <-reader.called:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("scheduler did not attempt reconciliation")
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled after reconciliation failure", err)
	}
}

func TestSchedulerProcessQueuedExtractionRecordsProviderFailure(t *testing.T) {
	providerErr := errors.New("provider failed")
	var failedReason string
	var retryAt time.Time
	store := &schedulerStoreStub{
		reserveExtraction: func(context.Context, sqlite.ExtractionReservation, time.Time) error { return nil },
		failExtraction: func(_ context.Context, _ string, reason string, _ int, _ time.Time, at time.Time) error {
			failedReason = reason
			retryAt = at
			return nil
		},
	}
	provider := &fakeExtractor{err: providerErr}
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	worker := &Scheduler{
		store: store, extractor: provider,
		config: Config{MaxAttempts: 2, DailyTokenQuota: 20, MaxTokensPerJob: 10,
			RetryBaseDelay: time.Second, RetryMaxDelay: 4 * time.Second, Now: func() time.Time { return now }},
	}
	job := sqlite.ExtractionJob{
		JobID: "job", SessionID: "session", Incarnation: "incarnation", Generation: 2,
		Evidence: []sqlite.EvidenceRef{{MessageID: "message", HeadOffset: 8}}, MaxAttempts: 2,
	}
	started, err := worker.processQueuedExtraction(context.Background(), job, now)
	if !started || !errors.Is(err, providerErr) || provider.calls != 1 {
		t.Fatalf("processQueuedExtraction() = (%t, %v), calls=%d; want started with provider error", started, err, provider.calls)
	}
	if failedReason != "provider_error" || !retryAt.Equal(now.Add(time.Second)) {
		t.Fatalf("recorded failure = (%q, %s); want provider_error at %s", failedReason, retryAt, now.Add(time.Second))
	}
}

type failingEvidenceReader struct {
	called chan struct{}
	err    error
}

func (r *failingEvidenceReader) ListEligible(context.Context) ([]Snapshot, error) {
	select {
	case r.called <- struct{}{}:
	default:
	}
	return nil, r.err
}

type schedulerStoreStub struct {
	extractionStore
	markDirty          func(context.Context, string, string, string, int64, string) (int64, error)
	queueExtraction    func(context.Context, sqlite.ExtractionQueue) error
	extractionProgress func(context.Context, string, string) (sqlite.ExtractionProgress, error)
	filterRevoked      func(context.Context, string, string, []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error)
	reserveExtraction  func(context.Context, sqlite.ExtractionReservation, time.Time) error
	completeExtraction func(context.Context, sqlite.ExtractionCompletion) error
	failExtraction     func(context.Context, string, string, int, time.Time, time.Time) error
}

func (s *schedulerStoreStub) MarkDirty(ctx context.Context, sessionID, incarnation, branchID string, headOffset int64, trigger string) (int64, error) {
	return s.markDirty(ctx, sessionID, incarnation, branchID, headOffset, trigger)
}

func (s *schedulerStoreStub) QueueExtraction(ctx context.Context, queue sqlite.ExtractionQueue) error {
	return s.queueExtraction(ctx, queue)
}

func (s *schedulerStoreStub) ExtractionProgress(ctx context.Context, sessionID, incarnation string) (sqlite.ExtractionProgress, error) {
	return s.extractionProgress(ctx, sessionID, incarnation)
}

func (s *schedulerStoreStub) FilterRevokedEvidence(ctx context.Context, sessionID, incarnation string, refs []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error) {
	return s.filterRevoked(ctx, sessionID, incarnation, refs)
}

func (s *schedulerStoreStub) ReserveExtraction(ctx context.Context, reservation sqlite.ExtractionReservation, now time.Time) error {
	return s.reserveExtraction(ctx, reservation, now)
}

func (s *schedulerStoreStub) CompleteExtraction(ctx context.Context, completion sqlite.ExtractionCompletion) error {
	return s.completeExtraction(ctx, completion)
}

func (s *schedulerStoreStub) FailExtraction(ctx context.Context, jobID, reason string, attemptLimit int, now, retryAt time.Time) error {
	return s.failExtraction(ctx, jobID, reason, attemptLimit, now, retryAt)
}

func TestSchedulerQueueExtractionRejectsInvalidAndEmptySnapshots(t *testing.T) {
	worker := &Scheduler{}
	for _, tc := range []struct {
		name     string
		snapshot Snapshot
		wantErr  error
	}{
		{name: "missing identity", snapshot: Snapshot{HeadOffset: 1}, wantErr: memory.ErrInvalid},
		{name: "negative head offset", snapshot: Snapshot{SessionID: "s", Incarnation: "i", BranchID: "b", HeadOffset: -1}, wantErr: memory.ErrInvalid},
		{name: "no evidence", snapshot: Snapshot{SessionID: "s", Incarnation: "i", BranchID: "b"}, wantErr: memory.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := worker.QueueExtraction(context.Background(), tc.snapshot); !errors.Is(err, tc.wantErr) {
				t.Fatalf("QueueExtraction() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestSchedulerQueueExtractionReportsPersistenceFailures(t *testing.T) {
	snapshot := Snapshot{
		SessionID: "session", Incarnation: "incarnation", BranchID: "branch", HeadOffset: 8,
		Refs: []EvidenceRef{{MessageID: "message", HeadOffset: 8}},
	}
	storeErr := errors.New("store failed")
	baseStore := func() *schedulerStoreStub {
		return &schedulerStoreStub{
			markDirty: func(context.Context, string, string, string, int64, string) (int64, error) { return 3, nil },
			extractionProgress: func(context.Context, string, string) (sqlite.ExtractionProgress, error) {
				return sqlite.ExtractionProgress{}, nil
			},
			filterRevoked: func(_ context.Context, _, _ string, refs []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error) {
				return refs, nil
			},
			queueExtraction: func(context.Context, sqlite.ExtractionQueue) error { return nil },
		}
	}
	for _, tc := range []struct {
		name      string
		configure func(*schedulerStoreStub)
		wantErr   error
	}{
		{
			name: "mark dirty",
			configure: func(store *schedulerStoreStub) {
				store.markDirty = func(context.Context, string, string, string, int64, string) (int64, error) { return 0, storeErr }
			},
			wantErr: storeErr,
		},
		{
			name: "read progress",
			configure: func(store *schedulerStoreStub) {
				store.extractionProgress = func(context.Context, string, string) (sqlite.ExtractionProgress, error) {
					return sqlite.ExtractionProgress{}, storeErr
				}
			},
			wantErr: storeErr,
		},
		{
			name: "filter revoked evidence",
			configure: func(store *schedulerStoreStub) {
				store.filterRevoked = func(context.Context, string, string, []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error) {
					return nil, storeErr
				}
			},
			wantErr: storeErr,
		},
		{
			name: "all evidence acknowledged or revoked",
			configure: func(store *schedulerStoreStub) {
				store.filterRevoked = func(context.Context, string, string, []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error) {
					return nil, nil
				}
			},
			wantErr: memory.ErrNotFound,
		},
		{
			name: "queue full",
			configure: func(store *schedulerStoreStub) {
				store.queueExtraction = func(context.Context, sqlite.ExtractionQueue) error { return sqlite.ErrExtractionQueueFull }
			},
			wantErr: memory.ErrQueueFull,
		},
		{
			name: "queue persistence failure",
			configure: func(store *schedulerStoreStub) {
				store.queueExtraction = func(context.Context, sqlite.ExtractionQueue) error { return storeErr }
			},
			wantErr: storeErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := baseStore()
			tc.configure(store)
			worker := &Scheduler{store: store, config: Config{MaxAttempts: 2}, hints: make(chan struct{}, 1)}
			if _, err := worker.QueueExtraction(context.Background(), snapshot); !errors.Is(err, tc.wantErr) {
				t.Fatalf("QueueExtraction() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestSchedulerProcessQueuedExtractionHandlesReserveAndCompletionPaths(t *testing.T) {
	storeErr := errors.New("store failed")
	job := sqlite.ExtractionJob{
		JobID: "job", SessionID: "session", Incarnation: "incarnation", Generation: 2,
		Evidence: []sqlite.EvidenceRef{{MessageID: "message", HeadOffset: 8}}, MaxAttempts: 2,
	}
	for _, tc := range []struct {
		name        string
		reserveErr  error
		completeErr error
		wantStarted bool
		wantErr     error
		wantCalls   int
	}{
		{name: "reservation conflict is skipped", reserveErr: memory.ErrConflict},
		{name: "reservation failure is returned", reserveErr: storeErr, wantErr: storeErr},
		{name: "completion failure is returned", completeErr: storeErr, wantStarted: true, wantErr: storeErr, wantCalls: 1},
		{name: "completes successfully", wantStarted: true, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &fakeExtractor{result: Result{Candidates: []Candidate{{ID: "candidate"}}}}
			store := &schedulerStoreStub{
				reserveExtraction:  func(context.Context, sqlite.ExtractionReservation, time.Time) error { return tc.reserveErr },
				completeExtraction: func(context.Context, sqlite.ExtractionCompletion) error { return tc.completeErr },
			}
			worker := &Scheduler{store: store, extractor: provider, config: Config{MaxAttempts: 3, DailyTokenQuota: 20, MaxTokensPerJob: 10}}
			started, err := worker.processQueuedExtraction(context.Background(), job, time.Now())
			if started != tc.wantStarted || provider.calls != tc.wantCalls || !errors.Is(err, tc.wantErr) {
				t.Fatalf("processQueuedExtraction() = (%t, %v), calls=%d; want (%t, %v), calls=%d", started, err, provider.calls, tc.wantStarted, tc.wantErr, tc.wantCalls)
			}
		})
	}
}

func TestSchedulerRetryDelayCapsBeforeDoubling(t *testing.T) {
	worker := &Scheduler{config: Config{RetryBaseDelay: 3 * time.Second, RetryMaxDelay: 5 * time.Second}}
	if got := worker.retryDelay(2); got != 5*time.Second {
		t.Fatalf("retryDelay(2) = %s, want 5s", got)
	}
	worker.config = Config{RetryBaseDelay: 10 * time.Second, RetryMaxDelay: 5 * time.Second}
	if got := worker.retryDelay(2); got != 5*time.Second {
		t.Fatalf("retryDelay(2) with an over-cap base = %s, want 5s", got)
	}
}
