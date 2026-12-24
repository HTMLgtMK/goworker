package agent

import (
	"context"
	"log/slog"
	"sync"

	"github.com/tinguo/goworker/ai-core/core"
)

// RunLifecycleEvent describes admission, independent of any telemetry SDK or
// specific feature. ParentContext is correlation-only; middleware must not
// replace the manager's cancellation or authority with that context.
type RunLifecycleEvent struct {
	SessionID     string
	RunID         string
	Queued        bool
	ParentContext context.Context
}

type RunPhase string

const (
	RunPhasePrepare RunPhase = "prepare"
	RunPhasePersist RunPhase = "persist"
)

// RunMiddleware supplies optional, per-accepted-run hooks. Middleware can
// derive the run context, and every callback belongs to this run only. Queued
// runs cancelled before execution receive Finished without Started. Finished
// receives the normalized terminal result before its done channel is closed.
// Hooks are synchronous and must never block on external I/O or re-enter the
// run manager. Phase completions are paired, per-operation, and idempotent.
type RunMiddleware interface {
	OnRunAccepted(context.Context, RunLifecycleEvent) (context.Context, RunLifecycleHooks)
}

// RunPhaseResult is the result of the phase itself, not the whole Run.
// For example persistence can succeed even if inference failed.
type RunPhaseResult struct {
	Outcome string
	Err     error
}

type RunLifecycleHooks struct {
	Started     func()
	Finished    func(RunResult)
	BeforePhase func(context.Context, RunPhase) (context.Context, func(RunPhaseResult))
	Token       func(core.Token)
}

type runLifecycle struct {
	hooks      []RunLifecycleHooks
	startOnce  sync.Once
	finishOnce sync.Once
}
type runLifecycleKey struct{}

func (s *Session) beginRunLifecycle(ctx context.Context, event RunLifecycleEvent) (context.Context, *runLifecycle) {
	if len(s.deps.RunMiddlewares) == 0 {
		return ctx, nil
	}
	scope := &runLifecycle{}
	for _, mw := range s.deps.RunMiddlewares {
		if mw == nil {
			continue
		}
		var child context.Context
		var hooks RunLifecycleHooks
		runHook(func() { child, hooks = mw.OnRunAccepted(ctx, event) })
		if child != nil {
			ctx = core.WithLifecycleValues(ctx, child)
		}
		scope.hooks = append(scope.hooks, hooks)
	}
	return context.WithValue(ctx, runLifecycleKey{}, scope), scope
}

func currentRunLifecycle(ctx context.Context) *runLifecycle {
	scope, _ := ctx.Value(runLifecycleKey{}).(*runLifecycle)
	return scope
}

func (s *runLifecycle) Started() {
	if s == nil {
		return
	}
	s.startOnce.Do(func() {
		for _, h := range s.hooks {
			if h.Started != nil {
				runHook(h.Started)
			}
		}
	})
}
func (s *runLifecycle) Finished(result RunResult) {
	if s == nil {
		return
	}
	s.finishOnce.Do(func() {
		for i := len(s.hooks) - 1; i >= 0; i-- {
			if f := s.hooks[i].Finished; f != nil {
				runHook(func() { f(result) })
			}
		}
	})
}
func (s *runLifecycle) Phase(ctx context.Context, phase RunPhase) (context.Context, func(RunPhaseResult)) {
	if s == nil {
		return ctx, noopRunPhase
	}
	var ends []func(RunPhaseResult)
	for _, h := range s.hooks {
		if h.BeforePhase == nil {
			continue
		}
		var child context.Context
		var end func(RunPhaseResult)
		runHook(func() { child, end = h.BeforePhase(ctx, phase) })
		if child != nil {
			ctx = core.WithLifecycleValues(ctx, child)
		}
		if end != nil {
			ends = append(ends, end)
		}
	}
	if len(ends) == 0 {
		return ctx, noopRunPhase
	}
	var once sync.Once
	return ctx, func(res RunPhaseResult) {
		once.Do(func() {
			for i := len(ends) - 1; i >= 0; i-- {
				f := ends[i]
				runHook(func() { f(res) })
			}
		})
	}
}
func noopRunPhase(RunPhaseResult) {}
func (s *runLifecycle) Token(tok core.Token) {
	if s == nil {
		return
	}
	for _, h := range s.hooks {
		if h.Token != nil {
			runHook(func() { h.Token(tok) })
		}
	}
}

// Optional lifecycle callbacks can't interrupt business lifecycle cleanup.
func runHook(fn func()) {
	defer func() {
		if recover() != nil {
			slog.Error("agent run lifecycle hook panicked")
		}
	}()
	fn()
}
