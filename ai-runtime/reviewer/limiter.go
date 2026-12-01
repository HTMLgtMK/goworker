package reviewer

import (
	"context"
	"errors"
	"sync"
)

// Limiter bounds provider calls across every reviewer instance sharing it.
// Hosts should keep one limiter for their reviewer lifetime, even when reviewer
// configuration snapshots create reviewers with different providers.
type Limiter struct {
	mu      sync.Mutex
	active  int
	limit   int
	changed chan struct{}
}

// NewLimiter creates a shared concurrency limiter. Invalid initial limits use a
// single slot; configuration validation still rejects the invalid reviewer config.
func NewLimiter(limit int) *Limiter {
	if limit < 1 {
		limit = 1
	}
	return &Limiter{limit: limit, changed: make(chan struct{})}
}

// SetLimit applies the concurrency budget from the newest accepted reviewer config
// snapshot. Calls already in flight are allowed to finish; new calls wait until the
// active count is below the new limit.
func (l *Limiter) SetLimit(limit int) error {
	if l == nil {
		return errors.New("reviewer: concurrency limiter is required")
	}
	if limit < 1 {
		return errors.New("reviewer: max concurrent must be positive")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.limit == limit {
		return nil
	}
	l.limit = limit
	l.notifyLocked()
	return nil
}

func (l *Limiter) acquire(ctx context.Context) (func(), error) {
	if l == nil {
		return nil, errors.New("reviewer: concurrency limiter is required")
	}
	if ctx == nil {
		return nil, errors.New("reviewer: context is required")
	}
	for {
		l.mu.Lock()
		if l.active < l.limit {
			l.active++
			l.mu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					l.mu.Lock()
					l.active--
					l.notifyLocked()
					l.mu.Unlock()
				})
			}, nil
		}
		changed := l.changed
		l.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (l *Limiter) notifyLocked() {
	close(l.changed)
	l.changed = make(chan struct{})
}
