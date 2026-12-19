package scheduler

import (
	"context"
	"errors"
	"testing"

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
	worker := New(store, reader, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1})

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
		worker := newTestSchedulerWithConfig(t, reader, provider, Config{MaxAttempts: 2, MaxJobsPerRun: 1})
		for i := 0; i < 3; i++ {
			if err := worker.RunOnce(context.Background()); err == nil {
				t.Fatalf("run %d succeeded despite provider failure", i+1)
			}
		}
		if provider.calls != 2 {
			t.Fatalf("provider calls = %d, want retry bound 2", provider.calls)
		}
	})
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

type fakeExtractor struct {
	calls               int
	result              Result
	err                 error
	started             chan struct{}
	waitForCancellation bool
}

func (p *fakeExtractor) Extract(ctx context.Context, _ Batch) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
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
