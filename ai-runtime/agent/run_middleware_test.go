package agent

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

type lifecycleRunRecorder struct {
	mu     sync.Mutex
	events map[string][]string
}

func (r *lifecycleRunRecorder) add(id, event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events[id] = append(r.events[id], event)
}
func (r *lifecycleRunRecorder) snapshot(id string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events[id]...)
}
func (r *lifecycleRunRecorder) OnRunAccepted(ctx context.Context, event RunLifecycleEvent) (context.Context, RunLifecycleHooks) {
	r.add(event.SessionID, "accepted")
	return context.Background(), RunLifecycleHooks{
		Started:  func() { r.add(event.SessionID, "started") },
		Finished: func(result RunResult) { r.add(event.SessionID, "finished:"+string(result.State)) },
		BeforePhase: func(ctx context.Context, phase RunPhase) (context.Context, func(RunPhaseResult)) {
			r.add(event.SessionID, "begin:"+string(phase))
			return ctx, func(RunPhaseResult) { r.add(event.SessionID, "end:"+string(phase)) }
		},
		Token: func(tok core.Token) {
			if tok.Type == core.TokenTypeText && tok.Content != "" {
				r.add(event.SessionID, "token")
			}
		},
	}
}

func TestRunLifecycleQueuedCancellationAndCompletedRun(t *testing.T) {
	m := NewSessionManager(WithRunLimits(1, 8))
	defer m.Close()
	_, startedA, releaseA := newSupRuntime(t, m, "session-A", "reply-A", true)
	_, _, _ = newSupRuntime(t, m, "session-B", "reply-B", false)
	rec := &lifecycleRunRecorder{events: map[string][]string{}}
	for _, id := range []string{"session-A", "session-B"} {
		m.Get(id).Session().deps.RunMiddlewares = []RunMiddleware{rec}
	}
	hA, err := m.StartRun("session-A", RunRequest{Input: core.TextInput("a")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, startedA)
	hB, err := m.StartRun("session-B", RunRequest{Input: core.TextInput("b")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.CancelRun("session-B", hB.RunID); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	b, err := hB.Wait(ctx)
	if err != nil || b.State != RunCancelled {
		t.Fatalf("B=%+v %v", b, err)
	}
	if got := rec.snapshot("session-B"); !reflect.DeepEqual(got, []string{"accepted", "finished:cancelled"}) {
		t.Fatalf("B hooks=%v", got)
	}
	close(releaseA)
	a, err := hA.Wait(ctx)
	if err != nil || a.State != RunCompleted {
		t.Fatalf("A=%+v %v", a, err)
	}
	want := []string{"accepted", "started", "begin:prepare", "end:prepare", "token", "begin:persist", "end:persist", "finished:completed"}
	if got := rec.snapshot("session-A"); !reflect.DeepEqual(got, want) {
		t.Fatalf("A hooks=%v want=%v", got, want)
	}
}
