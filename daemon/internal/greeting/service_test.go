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
