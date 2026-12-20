package service

import (
	"context"
	"errors"
	"testing"
	"time"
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
