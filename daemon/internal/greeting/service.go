// Package greeting generates and temporarily caches welcome content outside of
// the session/run pipeline. Its cache contains only rendered results, not prompts.
package greeting

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-runtime/session"
)

const (
	cacheTTL      = 30 * time.Minute
	maxEntries    = 128
	maxConcurrent = 4
)

type Scope struct {
	ConnectionID string
	CWD          string
	ResourceID   string
}
type key struct {
	Scope
	DraftID string
}

type Result struct {
	ID       string
	Greeting session.GreetingState
}

var errGenerationAborted = errors.New("greeting: generation aborted")

type entry struct {
	result  Result
	err     error
	done    chan struct{}
	expires time.Time
	claimed bool
}

type Service struct {
	mu      sync.Mutex
	entries map[key]*entry
	active  int
}

// Generate coalesces concurrent calls for the same draft. A request that changes
// locale or timezone must use a new draft ID. Cache and concurrency are bounded.
func (s *Service) Generate(ctx context.Context, scope Scope, draftID string, generate func(context.Context) session.GreetingState) (Result, error) {
	k := key{Scope: scope, DraftID: draftID}
	s.mu.Lock()
	s.prune(time.Now())
	if existing := s.entries[k]; existing != nil {
		s.mu.Unlock()
		select {
		case <-existing.done:
			if existing.err != nil {
				return Result{}, existing.err
			}
			return cloneResult(existing.result), nil
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	}
	if len(s.entries) >= maxEntries || s.active >= maxConcurrent {
		s.mu.Unlock()
		return Result{}, fmt.Errorf("greeting: capacity reached")
	}
	if s.entries == nil {
		s.entries = make(map[key]*entry)
	}
	e := &entry{done: make(chan struct{})}
	s.entries[k] = e
	s.active++
	s.mu.Unlock()

	// Finalize even when a provider panics (the ACP boundary recovers it).
	// A failed entry must not retain a slot or strand coalesced callers.
	var result Result
	completed := false
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.active--
		if completed {
			e.result = cloneResult(result)
			e.expires = time.Now().Add(cacheTTL)
		} else {
			e.err = errGenerationAborted
			delete(s.entries, k)
		}
		close(e.done)
	}()
	result = Result{ID: "greeting_" + rand.Text(), Greeting: generate(ctx)}
	completed = true
	return result, nil
}

// Claim reserves a completed result for one session only. A failed creation or
// successful rollback releases the reservation; a successful creation retains it.
func (s *Service) Claim(scope Scope, id string) (*session.GreetingState, func()) {
	if id == "" {
		return nil, func() {}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(time.Now())
	for k, e := range s.entries {
		if k.Scope != scope || e.result.ID != id || e.claimed || e.expires.IsZero() {
			continue
		}
		e.claimed = true
		result := cloneResult(e.result)
		var once sync.Once
		return &result.Greeting, func() {
			once.Do(func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.entries[k] == e {
					e.claimed = false
				}
			})
		}
	}
	return nil, func() {}
}

func (s *Service) prune(now time.Time) {
	for k, e := range s.entries {
		if !e.expires.IsZero() && !now.Before(e.expires) {
			delete(s.entries, k)
		}
	}
}

func cloneResult(r Result) Result {
	r.Greeting.Suggestions = append([]string{}, r.Greeting.Suggestions...)
	return r
}
