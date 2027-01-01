package acp

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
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

func newTestSessionClient(t *testing.T) (*aiacp.Client, context.CancelFunc) {
	t.Helper()
	conn, peer := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	client, err := aiacp.NewClient("test", conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return client, cancel
}

// The prompt goroutine ends with this exact sequence: queue the terminal
// event, remove the session, then close done. Close running concurrently must
// neither drop the terminal event nor close done twice.
func TestCloseRacingPromptFinishKeepsTerminalEvent(t *testing.T) {
	for round := 0; round < 50; round++ {
		rt := &Runtime{
			config:        Config{NewID: func() (string, error) { return "event-id", nil }},
			sessions:      make(map[string]*session),
			eventQueue:    make(chan workflow.RuntimeEvent, eventQueueCapacity),
			done:          make(chan struct{}),
			producersDone: make(chan struct{}),
			dispatchDone:  make(chan struct{}),
		}
		var delivered atomic.Int32
		rt.onEvent = func(_ context.Context, event workflow.RuntimeEvent) {
			if event.Type == "completed" {
				delivered.Add(1)
			}
		}
		go rt.dispatchEvents()

		client, cancel := newTestSessionClient(t)
		s := &session{client: client, cancel: cancel, ctx: context.Background(), done: make(chan struct{})}
		rt.mu.Lock()
		rt.sessions["exec-1"] = s
		rt.mu.Unlock()
		s.promptStarted = true

		var producer sync.WaitGroup
		producer.Add(1)
		go func() {
			defer producer.Done()
			if round%2 == 0 {
				time.Sleep(time.Duration(round%5) * time.Microsecond)
			}
			rt.queueEvent("wf", "task", "exec-1", "completed", nil, &workflow.ExecutionResult{Summary: "done"}, true)
			rt.remove("exec-1", client)
			s.finish()
		}()

		closeErr := rt.Close()
		producer.Wait()
		if closeErr != nil {
			t.Fatalf("round %d: Close: %v", round, closeErr)
		}
		if delivered.Load() != 1 {
			t.Fatalf("round %d: terminal event was lost during Close", round)
		}
	}
}

func TestCloseFinishesNeverStartedSession(t *testing.T) {
	rt := &Runtime{
		config:        Config{NewID: func() (string, error) { return "event-id", nil }},
		sessions:      make(map[string]*session),
		eventQueue:    make(chan workflow.RuntimeEvent, eventQueueCapacity),
		done:          make(chan struct{}),
		producersDone: make(chan struct{}),
		dispatchDone:  make(chan struct{}),
	}
	go rt.dispatchEvents()
	client, cancel := newTestSessionClient(t)
	rt.mu.Lock()
	rt.sessions["exec-1"] = &session{client: client, cancel: cancel, ctx: context.Background(), done: make(chan struct{})}
	rt.mu.Unlock()
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// A second Close must stay a no-op instead of panicking on closed channels.
	if err := rt.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
