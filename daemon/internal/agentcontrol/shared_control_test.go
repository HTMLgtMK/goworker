package agentcontrol

import (
	"sync"
	"testing"
)

func TestSessionGuardConcurrentCommits(t *testing.T) {
	var guards sessionGuards
	var count int
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := guards.withSession("session", func() error { count++; return nil }); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if count != 32 {
		t.Fatalf("commits = %d, want 32", count)
	}
}
