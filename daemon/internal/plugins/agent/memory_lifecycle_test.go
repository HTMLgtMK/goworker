package service

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

type blockingMemoryWorker struct {
	started chan struct{}
	stopped chan struct{}
	release chan struct{}
}

func (w *blockingMemoryWorker) Run(ctx context.Context) error {
	close(w.started)
	<-ctx.Done()
	close(w.stopped)
	<-w.release
	return ctx.Err()
}

type blockingRequestMemoryWorker struct {
	requestStarted chan struct{}
	requestRelease chan struct{}
}

func (w *blockingRequestMemoryWorker) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (w *blockingRequestMemoryWorker) RequestMemoryJob(_ context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	close(w.requestStarted)
	<-w.requestRelease
	return memory.Job{ID: "durable-request", Kind: input.Kind, Status: memory.JobQueued}, nil
}

func (*blockingRequestMemoryWorker) RetryMemoryJob(context.Context, string) (memory.Job, error) {
	return memory.Job{}, memory.ErrUnavailable
}

func TestLegacyBackendDoesNotAdmitMemoryWorker(t *testing.T) {
	worker := &blockingMemoryWorker{started: make(chan struct{}), stopped: make(chan struct{}), release: make(chan struct{})}
	lifecycle := newMemoryWorkerLifecycle(false, worker)
	if err := lifecycle.Start(); err != nil {
		t.Fatalf("start legacy lifecycle: %v", err)
	}
	select {
	case <-worker.started:
		t.Fatal("legacy backend started the memory worker")
	case <-time.After(20 * time.Millisecond):
	}
	if err := lifecycle.Stop(); err != nil {
		t.Fatalf("stop legacy lifecycle: %v", err)
	}
	close(worker.release)
}

func TestMemoryWorkerStopWaitsForAdmittedJobRequest(t *testing.T) {
	worker := &blockingRequestMemoryWorker{
		requestStarted: make(chan struct{}),
		requestRelease: make(chan struct{}),
	}
	lifecycle := newMemoryWorkerLifecycle(true, worker)
	if err := lifecycle.Start(); err != nil {
		t.Fatalf("start service lifecycle: %v", err)
	}

	type requestResult struct {
		job memory.Job
		err error
	}
	requestDone := make(chan requestResult, 1)
	go func() {
		job, err := lifecycle.RequestMemoryJob(context.Background(), memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "session-request-race"})
		requestDone <- requestResult{job: job, err: err}
	}()
	select {
	case <-worker.requestStarted:
	case <-time.After(time.Second):
		t.Fatal("session request did not reach the worker")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- lifecycle.Stop() }()
	deadline := time.After(time.Second)
	for {
		lifecycle.mu.Lock()
		stopped := lifecycle.stopped
		lifecycle.mu.Unlock()
		if stopped {
			break
		}
		select {
		case <-deadline:
			t.Fatal("Stop did not close admission")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned while an admitted request was unresolved: %v", err)
	default:
	}

	close(worker.requestRelease)
	select {
	case result := <-requestDone:
		if result.err != nil || result.job.ID != "durable-request" {
			t.Fatalf("request admitted before Stop failed: job=%+v err=%v", result.job, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("session request did not finish")
	}
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("stop lifecycle error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after the admitted request")
	}
	if _, err := lifecycle.RequestMemoryJob(context.Background(), memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "session-after-stop"}); !errors.Is(err, memory.ErrUnavailable) {
		t.Fatalf("request after Stop error = %v; want ErrUnavailable", err)
	}
}

func TestMemoryWorkerStopRacesJobAdmission(t *testing.T) {
	for attempt := 0; attempt < 128; attempt++ {
		worker := &blockingRequestMemoryWorker{
			requestStarted: make(chan struct{}),
			requestRelease: make(chan struct{}),
		}
		var releaseOnce sync.Once
		releaseRequest := func() { releaseOnce.Do(func() { close(worker.requestRelease) }) }
		defer releaseRequest()
		lifecycle := newMemoryWorkerLifecycle(true, worker)
		if err := lifecycle.Start(); err != nil {
			t.Fatalf("attempt %d: start service lifecycle: %v", attempt, err)
		}

		start := make(chan struct{})
		requestDone := make(chan struct {
			job memory.Job
			err error
		}, 1)
		stopDone := make(chan error, 1)
		go func() {
			<-start
			job, err := lifecycle.RequestMemoryJob(context.Background(), memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "session-admission-race"})
			requestDone <- struct {
				job memory.Job
				err error
			}{job: job, err: err}
		}()
		go func() {
			<-start
			stopDone <- lifecycle.Stop()
		}()
		close(start)

		select {
		case <-worker.requestStarted:
			deadline := time.After(time.Second)
			for {
				lifecycle.mu.Lock()
				stopped := lifecycle.stopped
				lifecycle.mu.Unlock()
				if stopped {
					break
				}
				select {
				case <-deadline:
					t.Fatalf("attempt %d: Stop did not close admission", attempt)
				default:
					time.Sleep(time.Millisecond)
				}
			}
			select {
			case err := <-stopDone:
				t.Fatalf("attempt %d: Stop returned before admitted request: %v", attempt, err)
			default:
			}
			releaseRequest()
			select {
			case result := <-requestDone:
				if result.err != nil || result.job.ID != "durable-request" {
					t.Fatalf("attempt %d: admitted request failed: job=%+v err=%v", attempt, result.job, result.err)
				}
			case <-time.After(time.Second):
				t.Fatalf("attempt %d: admitted request did not finish", attempt)
			}
			select {
			case err := <-stopDone:
				if err != nil {
					t.Fatalf("attempt %d: stop lifecycle: %v", attempt, err)
				}
			case <-time.After(time.Second):
				t.Fatalf("attempt %d: Stop did not finish after request", attempt)
			}
		case err := <-stopDone:
			releaseRequest()
			if err != nil {
				t.Fatalf("attempt %d: stop lifecycle: %v", attempt, err)
			}
			select {
			case result := <-requestDone:
				if !errors.Is(result.err, memory.ErrUnavailable) {
					t.Fatalf("attempt %d: request after Stop error = %v; want ErrUnavailable", attempt, result.err)
				}
			case <-time.After(time.Second):
				t.Fatalf("attempt %d: rejected request did not finish", attempt)
			}
		case <-time.After(time.Second):
			t.Fatalf("attempt %d: lifecycle race did not resolve", attempt)
		}
	}
}

func TestMemoryWorkerStopCancelsAndJoinsInFlightRun(t *testing.T) {
	worker := &blockingMemoryWorker{started: make(chan struct{}), stopped: make(chan struct{}), release: make(chan struct{})}
	lifecycle := newMemoryWorkerLifecycle(true, worker)
	if err := lifecycle.Start(); err != nil {
		t.Fatalf("start service lifecycle: %v", err)
	}
	select {
	case <-worker.started:
	case <-time.After(time.Second):
		t.Fatal("memory worker did not start")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- lifecycle.Stop() }()
	select {
	case <-worker.stopped:
	case <-time.After(time.Second):
		t.Fatal("memory worker did not observe cancellation")
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before worker joined: %v", err)
	default:
	}
	close(worker.release)
	select {
	case err := <-stopDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("stop lifecycle error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not join the worker")
	}
}

func TestMemoryWorkerInitializationFailureDoesNotLeakWorker(t *testing.T) {
	lifecycle := newMemoryWorkerLifecycle(true, nil)
	if err := lifecycle.Start(); err == nil {
		t.Fatal("service lifecycle started without a worker")
	}
	if err := lifecycle.Stop(); err != nil {
		t.Fatalf("stop failed lifecycle: %v", err)
	}
}

func TestAgentPluginJoinsMemoryWorkerBeforeClosingStore(t *testing.T) {
	cfg := runtimeconfig.Default()
	plugin := NewPlugin(cfg, runtimeconfig.Paths{})
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "memory.sqlite"), memory.OwnerID("owner_lifecycle_test"))
	if err != nil {
		t.Fatal(err)
	}
	plugin.memoryStore = store
	worker := &blockingMemoryWorker{started: make(chan struct{}), stopped: make(chan struct{}), release: make(chan struct{})}
	plugin.memoryWorker = newMemoryWorkerLifecycle(true, worker)
	if err := plugin.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.started:
	case <-time.After(time.Second):
		t.Fatal("plugin did not start the memory worker")
	}

	stopDone := make(chan error, 1)
	go func() { stopDone <- plugin.Stop() }()
	select {
	case <-worker.stopped:
	case <-time.After(time.Second):
		t.Fatal("plugin stop did not cancel the memory worker")
	}
	if _, err := store.Search(context.Background(), memory.SearchQuery{
		Text: "query", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Limit: 1,
	}); err != nil {
		t.Fatalf("memory store closed before worker joined: %v", err)
	}
	close(worker.release)
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("plugin stop did not join the memory worker")
	}
	if _, err := store.Search(context.Background(), memory.SearchQuery{
		Text: "query", Scope: memory.Scope{Kind: memory.ScopeGlobal}, Limit: 1,
	}); err == nil {
		t.Fatal("memory store remained open after plugin stop")
	}
}
