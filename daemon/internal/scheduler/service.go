package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Service serializes durable dispatch claims, not execution. Accepted runs
// wait independently and share the runtime manager's admission limits.
// No locks are held while submitting or waiting for a Run.
type Service struct {
	dir         string
	executor    RunExecutor
	notify      func(string)
	now         func() time.Time
	mu          sync.Mutex
	st          *store
	data        snapshot
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	wake        chan struct{}
	running     bool
	stopped     bool
	dispatching bool
	stopDone    chan struct{}
	protected   atomic.Pointer[map[string]bool]
}

func New(dir string, executor RunExecutor, notify func(string)) *Service {
	return &Service{dir: dir, executor: executor, notify: notify, now: time.Now, wake: make(chan struct{}, 1), stopDone: make(chan struct{})}
}
func (*Service) Name() string { return "scheduler" }

func (s *Service) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return nil
	}
	if s.stopped || s.executor == nil || s.dir == "" {
		return ErrUnavailable
	}
	st, data, err := openStore(s.dir)
	if err != nil {
		return err
	}
	s.st, s.data = st, data
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx, s.cancel = ctx, cancel
	recovered := s.recover(ctx, data)
	if err = st.save(recovered); err != nil {
		cancel()
		_ = st.close()
		s.st = nil
		return err
	}
	s.data = recovered
	s.running = true
	s.publishProtected(recovered)
	s.wg.Add(1)
	go s.loop(ctx)
	return nil
}

func (s *Service) Stop() error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		<-s.stopDone
		return nil
	}
	s.stopped = true
	defer close(s.stopDone)
	s.running = false
	s.protected.Store(nil)
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st != nil {
		err := s.st.close()
		s.st = nil
		return err
	}
	return nil
}

// Available is lock-free: a non-nil published protection snapshot means
// the service is running with authoritative durable state. Host callers may
// check this while holding session lifecycle locks.
func (s *Service) Available() bool { return s != nil && s.protected.Load() != nil }

func (s *Service) poisonStore() {
	// Called under mu after a failed write makes the store unsafe to use.
	s.st.poisoned = true
	s.protected.Store(nil)
}

func (s *Service) available() bool { return s.running && s.st != nil && !s.st.poisoned }
func (s *Service) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// commit publishes the snapshot before broadcasting invalidations. The callback
// is a nonblocking host notification, not an execution or control callback.
func (s *Service) commit(next snapshot, changed ...string) error {
	if s.st == nil {
		return ErrUnavailable
	}
	changed = append(changed, retireExhaustedOnce(&next, s.now().UTC())...)
	if err := s.st.save(next); err != nil {
		if s.st.poisoned {
			s.poisonStore()
		}
		return err
	}
	s.data = next
	if s.running { // a finishing Run may still persist state during Stop
		s.publishProtected(next)
	}
	if s.notify != nil {
		seen := map[string]bool{}
		for _, sid := range changed {
			if !seen[sid] {
				seen[sid] = true
				s.notify(sid)
			}
		}
	}
	s.signal()
	return nil
}

// ProtectsSession is lock-free so the host may call it under its lifecycle lock.
// While the store is loading or unavailable, fail closed against empty-session GC.
func (s *Service) ProtectsSession(sessionID string) bool {
	m := s.protected.Load()
	return m == nil || (*m)[sessionID]
}
func (s *Service) publishProtected(data snapshot) {
	m := map[string]bool{}
	for _, v := range data.Schedules {
		if !v.Deleted {
			m[v.SessionID] = true
		}
	}
	for _, e := range data.Executions {
		if !e.State.Terminal() {
			m[e.SessionID] = true
		}
	}
	s.protected.Store(&m)
}
