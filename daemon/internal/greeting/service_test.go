package greeting

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestCoalesceAndScopeClaim(t *testing.T) {
	var service Service
	scope := Scope{"conn", "/project", "agent"}
	var calls atomic.Int32
	started, finish := make(chan struct{}), make(chan struct{})
	generate := func(context.Context) session.GreetingState {
		calls.Add(1)
		close(started)
		<-finish
		return Fallback("zh-CN")
	}
	var wg sync.WaitGroup
	results := make([]Result, 10)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			got, err := service.Generate(context.Background(), scope, "draft", generate)
			if err != nil {
				t.Error(err)
			}
			results[i] = got
		}(i)
	}
	<-started
	close(finish)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("model calls = %d", calls.Load())
	}
	id := results[0].ID
	for _, r := range results {
		if r.ID != id || id == "" {
			t.Fatal("different IDs")
		}
	}
	for _, wrong := range []Scope{{"other", scope.CWD, scope.ResourceID}, {scope.ConnectionID, "/other", scope.ResourceID}, {scope.ConnectionID, scope.CWD, "other"}} {
		if value, _ := service.Claim(wrong, id); value != nil {
			t.Fatal("cross-scope claim")
		}
	}
	value, release := service.Claim(scope, id)
	if value == nil {
		t.Fatal("missing greeting")
	}
	if value, _ := service.Claim(scope, id); value != nil {
		t.Fatal("double claim")
	}
	release()
	if value, _ := service.Claim(scope, id); value == nil {
		t.Fatal("rollback did not release claim")
	}
	service.mu.Lock()
	for _, e := range service.entries {
		e.expires = time.Now().Add(-time.Second)
	}
	service.mu.Unlock()
	if value, _ := service.Claim(scope, id); value != nil {
		t.Fatal("expired claim")
	}
}

// A recovered provider panic must not leave an in-flight entry in the cache.
func TestGenerationPanicReleasesCapacityAndDraft(t *testing.T) {
	var service Service
	scope := Scope{ConnectionID: "conn"}
	for i := 0; i < maxConcurrent; i++ {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected provider panic")
				}
			}()
			_, _ = service.Generate(context.Background(), scope, "draft", func(context.Context) session.GreetingState {
				panic("injected provider panic")
			})
		}()
		if service.active != 0 || len(service.entries) != 0 {
			t.Fatalf("panic leaked active=%d entries=%d", service.active, len(service.entries))
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got, err := service.Generate(ctx, scope, "draft", func(context.Context) session.GreetingState {
		return Fallback("en")
	})
	if err != nil || got.ID == "" {
		t.Fatalf("retry after panic = %+v, %v", got, err)
	}
}

// Done is evaluated by the coalescing select, so it provides a deterministic
// signal that the follower already holds the failed leader's entry.
type greetingWaitContext struct {
	context.Context
	started chan struct{}
	once    sync.Once
}

func (c *greetingWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.started) })
	return c.Context.Done()
}

func TestGenerationPanicWakesCoalescedCallers(t *testing.T) {
	var service Service
	scope := Scope{ConnectionID: "conn"}
	leaderStarted, releaseLeader, leaderDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(leaderDone)
		defer func() { _ = recover() }()
		_, _ = service.Generate(context.Background(), scope, "draft", func(context.Context) session.GreetingState {
			close(leaderStarted)
			<-releaseLeader
			panic("injected provider panic")
		})
	}()
	<-leaderStarted

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	waitCtx := &greetingWaitContext{Context: ctx, started: make(chan struct{})}
	waitErr := make(chan error, 1)
	go func() {
		_, err := service.Generate(waitCtx, scope, "draft", func(context.Context) session.GreetingState {
			return Fallback("en")
		})
		waitErr <- err
	}()
	select {
	case <-waitCtx.started:
	case <-ctx.Done():
		close(releaseLeader)
		<-leaderDone
		t.Fatal("follower did not join leader")
	}
	close(releaseLeader)
	<-leaderDone
	select {
	case err := <-waitErr:
		if err != errGenerationAborted {
			t.Fatalf("coalesced caller error = %v, want generation aborted", err)
		}
	case <-ctx.Done():
		t.Fatal("coalesced caller stranded after panic")
	}
}
