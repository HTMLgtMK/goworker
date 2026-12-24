package greeting

import (
	"context"
	"fmt"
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

func TestGenerateEvictsOldestClaimedUnderCapacityPressure(t *testing.T) {
	ctx := context.Background()
	var service Service
	scope := Scope{ConnectionID: "conn"}
	generate := func(context.Context) session.GreetingState { return Fallback("en") }
	results := make([]Result, maxEntries)
	for i := range results {
		var err error
		results[i], err = service.Generate(ctx, scope, fmt.Sprint(i), generate)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Claim in a different order from generation to verify claim-time ordering.
	early, releaseEarly := service.Claim(scope, results[1].ID)
	late, releaseLate := service.Claim(scope, results[0].ID)
	if early == nil || late == nil {
		t.Fatal("failed to claim initial results")
	}
	service.mu.Lock()
	service.entries[key{Scope: scope, DraftID: "1"}].claimedAt = time.Now().Add(-time.Second)
	service.mu.Unlock()

	// The cache may serve multiple connections. A new draft can proceed when
	// it is full of previous results, without evicting any unclaimed result.
	other := Scope{ConnectionID: "other"}
	fresh, err := service.Generate(ctx, other, "new", generate)
	if err != nil || fresh.ID == "" {
		t.Fatalf("new draft = %+v, %v", fresh, err)
	}
	if len(service.entries) != maxEntries {
		t.Fatalf("cache size = %d", len(service.entries))
	}
	if _, ok := service.entries[key{Scope: scope, DraftID: "1"}]; ok {
		t.Fatal("oldest claim was not evicted")
	}
	if value, _ := service.Claim(scope, results[1].ID); value != nil {
		t.Fatal("evicted greeting ID remains claimable")
	}
	for i := 2; i < maxEntries; i++ {
		got, err := service.Generate(ctx, scope, fmt.Sprint(i), generate)
		if err != nil || got.ID != results[i].ID {
			t.Fatalf("unclaimed draft %d changed: %+v, %v", i, got, err)
		}
	}

	// Reusing the evicted draft may generate a replacement. A late rollback
	// on the old entry must not unclaim that replacement.
	replacement, err := service.Generate(ctx, scope, "1", generate)
	if err != nil || replacement.ID == results[1].ID {
		t.Fatalf("replacement = %+v, %v", replacement, err)
	}
	if value, _ := service.Claim(scope, replacement.ID); value == nil {
		t.Fatal("replacement was not claimable")
	}
	releaseEarly()
	if value, _ := service.Claim(scope, replacement.ID); value != nil {
		t.Fatal("old rollback released replacement claim")
	}
	releaseLate()
	if value, _ := service.Claim(scope, results[0].ID); value != nil {
		t.Fatal("evicted late result restored by rollback")
	}
}

func TestGenerateFullCachePreservesUnclaimedAndRolledBackResults(t *testing.T) {
	ctx := context.Background()
	var service Service
	scope := Scope{ConnectionID: "conn"}
	generate := func(context.Context) session.GreetingState { return Fallback("en") }
	var first Result
	for i := 0; i < maxEntries; i++ {
		got, err := service.Generate(ctx, scope, fmt.Sprint(i), generate)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = got
		}
	}
	if _, err := service.Generate(ctx, scope, "new", generate); err == nil {
		t.Fatal("full cache unexpectedly evicted an unclaimed entry")
	}
	value, release := service.Claim(scope, first.ID)
	if value == nil {
		t.Fatal("unclaimed result was lost")
	}
	release()
	if _, err := service.Generate(ctx, scope, "new", generate); err == nil {
		t.Fatal("full cache unexpectedly evicted a rolled-back entry")
	}
	if value, _ := service.Claim(scope, first.ID); value == nil {
		t.Fatal("rollback no longer permits reclaim before capacity eviction")
	}
	if _, err := service.Generate(ctx, scope, "new", generate); err != nil {
		t.Fatalf("claimed entry should now allow admission: %v", err)
	}
}

func TestClaimedResultsCannotExhaustCacheAcrossConsecutiveDrafts(t *testing.T) {
	ctx := context.Background()
	var service Service
	scope := Scope{ConnectionID: "conn"}
	generate := func(context.Context) session.GreetingState { return Fallback("en") }
	for i := 0; i < maxEntries*2; i++ {
		got, err := service.Generate(ctx, scope, fmt.Sprint(i), generate)
		if err != nil {
			t.Fatalf("draft %d: %v", i, err)
		}
		if value, _ := service.Claim(scope, got.ID); value == nil {
			t.Fatalf("draft %d could not be claimed", i)
		}
		if len(service.entries) > maxEntries {
			t.Fatal("cache exceeded capacity")
		}
	}
}

func TestDiscardUnclaimedDoesNotAffectOtherConnectionsOrClaimedDrafts(t *testing.T) {
	var s Service
	ctx := context.Background()
	scope := Scope{ConnectionID: "one"}
	gen := func(context.Context) session.GreetingState { return Fallback("en") }
	first, err := s.Generate(ctx, scope, "first", gen)
	if err != nil {
		t.Fatal(err)
	}
	s.DiscardUnclaimed("wrong", first.ID)
	if same, err := s.Generate(ctx, scope, "first", gen); err != nil || same.ID != first.ID {
		t.Fatal(same, err)
	}
	s.DiscardUnclaimed("one", first.ID)
	if value, _ := s.Claim(scope, first.ID); value != nil {
		t.Fatal("discarded preview remained claimable")
	}
	second, err := s.Generate(ctx, scope, "second", gen)
	if err != nil {
		t.Fatal(err)
	}
	_, rollback := s.Claim(scope, second.ID)
	s.DiscardUnclaimed("one", second.ID)
	rollback()
	if value, _ := s.Claim(scope, second.ID); value == nil {
		t.Fatal("claimed draft invalidated")
	}
}
