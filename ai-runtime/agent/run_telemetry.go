package agent

import (
	"context"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
)

// runTelemetryMiddleware translates generic Run lifecycle hooks into the
// runtime observation contract. SessionManager is unaware of this adapter.
type runTelemetryMiddleware struct{ observer observe.Observer }

func (m runTelemetryMiddleware) OnRunAccepted(ctx context.Context, event RunLifecycleEvent) (context.Context, RunLifecycleHooks) {
	ctx = observe.WithObserver(ctx, m.observer)
	ctx = observe.WithObservationParent(ctx, event.ParentContext)
	ctx, root := observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveRun, SessionID: event.SessionID, RunID: event.RunID})
	ctx = observe.WithRunObservation(ctx, root)
	var queue observe.Observation
	if event.Queued {
		_, queue = observe.StartObservation(ctx, observe.Operation{Name: observe.ObserveQueue})
	}
	firstText := false
	hooks := RunLifecycleHooks{
		Started: func() {
			if queue != nil {
				queue.End(core.OutcomeSuccess)
			}
		},
		Finished: func(res RunResult) {
			if queue != nil {
				queue.End(runOutcome(res))
			}
			root.End(runOutcome(res))
		},
		BeforePhase: func(parent context.Context, phase RunPhase) (context.Context, func(RunPhaseResult)) {
			var name string
			switch phase {
			case RunPhasePrepare:
				name = observe.ObservePrepare
			case RunPhasePersist:
				name = observe.ObservePersist
			default:
				return parent, nil
			}
			child, obs := observe.StartObservation(parent, observe.Operation{Name: name})
			return child, func(res RunPhaseResult) { obs.End(res.Outcome) }
		},
		Token: func(tok core.Token) {
			if !firstText && tok.Type == core.TokenTypeText && strings.TrimSpace(tok.Content) != "" && !strings.HasPrefix(strings.TrimSpace(tok.Content), "⚠ [harness]") {
				firstText = true
				root.Mark(observe.FirstText)
			}
		},
	}
	return ctx, hooks
}

func runOutcome(result RunResult) string {
	if result.State == RunCompleted {
		return core.OutcomeSuccess
	}
	if result.State == RunCancelled {
		if core.OutcomeFromError(result.Err) == core.OutcomeTimeout {
			return core.OutcomeTimeout
		}
		return core.OutcomeCancelled
	}
	return core.OutcomeError
}
