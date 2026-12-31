package acp

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/workflow"
)

func newTestRuntime(t *testing.T) *Runtime {
	t.Helper()
	rt, err := New(Config{
		ID:     "runtime-a",
		Worker: dispatch.WorkerSpec{Command: "true"},
		NewID: func() (string, error) {
			return "event-id", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		rt.mu.Lock()
		rt.sessions = make(map[string]*session)
		rt.mu.Unlock()
		_ = rt.Close()
	})
	return rt
}

func TestInspectReadsRunningStateUnderLock(t *testing.T) {
	rt := newTestRuntime(t)
	s := &session{running: true}
	rt.mu.Lock()
	rt.sessions["exec-1"] = s
	rt.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			rt.mu.Lock()
			s.running = i%2 == 0
			rt.mu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			inspection, err := rt.Inspect(context.Background(), workflow.Execution{ID: "exec-1"}, workflow.RuntimeHandle{})
			if err != nil {
				t.Errorf("Inspect: %v", err)
				return
			}
			if !inspection.Known {
				t.Errorf("expected known inspection, got %+v", inspection)
				return
			}
		}
	}()
	wg.Wait()
}

func TestResumeReturnsExistingSessionHandle(t *testing.T) {
	rt := newTestRuntime(t)
	rt.mu.Lock()
	rt.sessions["exec-1"] = &session{sessionID: "session-existing", running: true}
	rt.mu.Unlock()
	result, err := rt.Resume(context.Background(), workflow.Execution{ID: "exec-1"}, workflow.RuntimeHandle{ExecutionID: "exec-1", ExternalSessionID: "stale"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handle.ExternalSessionID != "session-existing" {
		t.Fatalf("expected existing session handle, got %+v", result.Handle)
	}
}

func TestEventQueueDropsProgressWhenFullWithoutBlocking(t *testing.T) {
	rt := &Runtime{
		config:     Config{NewID: func() (string, error) { return "event-id", nil }},
		eventQueue: make(chan workflow.RuntimeEvent, eventQueueCapacity),
		done:       make(chan struct{}),
	}
	for i := 0; i < eventQueueCapacity+10; i++ {
		rt.queueEvent("wf", "task", "exec", "progress", map[string]any{"sequence": i}, nil, false)
	}
	if got := len(rt.eventQueue); got != eventQueueCapacity {
		t.Fatalf("expected queue to stay bounded at %d, got %d", eventQueueCapacity, got)
	}
}

func TestInspectWithoutDurableSessionHandleRequiresManualReview(t *testing.T) {
	rt := newTestRuntime(t)
	inspection, err := rt.Inspect(context.Background(), workflow.Execution{ID: "exec-1"}, workflow.RuntimeHandle{})
	if err != nil {
		t.Fatal(err)
	}
	if !inspection.ManualReviewRequired || !inspection.OutcomeUnknown {
		t.Fatalf("missing durable session handle must require manual review: %+v", inspection)
	}
}

func TestCloseDrainsAcceptedRuntimeEvents(t *testing.T) {
	rt := &Runtime{
		config:        Config{NewID: func() (string, error) { return "event-id", nil }},
		eventQueue:    make(chan workflow.RuntimeEvent, eventQueueCapacity),
		done:          make(chan struct{}),
		producersDone: make(chan struct{}),
		dispatchDone:  make(chan struct{}),
	}
	var delivered atomic.Int32
	rt.onEvent = func(context.Context, workflow.RuntimeEvent) { delivered.Add(1) }
	go rt.dispatchEvents()
	rt.queueEvent("wf", "task", "exec", "completed", nil, &workflow.ExecutionResult{Summary: "done"}, true)
	rt.queueEvent("wf", "task", "exec", "failed", nil, &workflow.ExecutionResult{Summary: "failed"}, true)
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if got := delivered.Load(); got != 2 {
		t.Fatalf("Close returned before draining accepted events: delivered=%d", got)
	}
}

func TestInspectReturnsOwnedSessionHandleBeforePromptAcknowledgement(t *testing.T) {
	rt := newTestRuntime(t)
	rt.mu.Lock()
	rt.sessions["exec-1"] = &session{sessionID: "session-1", running: false}
	rt.mu.Unlock()
	inspection, err := rt.Inspect(context.Background(), workflow.Execution{ID: "exec-1"}, workflow.RuntimeHandle{})
	if err != nil {
		t.Fatal(err)
	}
	if !inspection.Known || inspection.OutcomeUnknown || inspection.ManualReviewRequired {
		t.Fatalf("owned, not-yet-submitted session should be safely reconcilable: %+v", inspection)
	}
	if inspection.Handle.ExternalSessionID != "session-1" {
		t.Fatalf("inspection must expose the actual session handle: %+v", inspection.Handle)
	}
}
