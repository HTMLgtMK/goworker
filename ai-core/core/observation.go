package core

import (
	"context"
	"errors"
	"sync/atomic"
)

// Observer is an optional host-owned observation sink. It must return promptly,
// must not perform network I/O on the calling goroutine and must be concurrency-safe.
// The engine does not depend on any telemetry SDK.
type Observer interface {
	Start(context.Context, Operation) (context.Context, Observation)
}

// Operation carries only structured metadata; never attach prompt, arguments,
// tool results, endpoint URLs, errors or credentials.
type Operation struct {
	Name         string
	Purpose      string
	Provider     string
	ProviderType string
	Model        string
	Mode         string
	Tool         string
	ToolType     string
	SessionID    string // trace only
	RunID        string // trace only
	CallID       string // trace only
}

const (
	ObserveACP        = "acp.prompt"
	ObserveRun        = "run"
	ObserveQueue      = "run.queue"
	ObservePrepare    = "run.prepare"
	ObserveInput      = "model.input.prepare"
	ObserveMemory     = "memory.retrieve"
	ObserveCompress   = "context.compress"
	ObserveInference  = "llm.inference"
	ObserveTool       = "tool.call"
	ObserveApproval   = "tool.approval"
	ObserveExecute    = "tool.execute"
	ObserveDeviceWait = "device.wait"
	ObserveDeviceRPC  = "device.rpc"
	ObservePersist    = "session.persist"

	OutcomeSuccess   = "success"
	OutcomeError     = "error"
	OutcomeTimeout   = "timeout"
	OutcomeCancelled = "cancelled"
	OutcomeDenied    = "denied"
	OutcomeInvalid   = "invalid"

	FirstChunk = "first_chunk"
	FirstText  = "first_text"
)

// Observation records an operation lifecycle. End is idempotent and Mark records
// only the first occurrence of a named milestone. Implementations must not panic.
type Observation interface {
	End(outcome string)
	Mark(name string)
	Usage(*UsageInfo)
	Count(name string, value int64)
}

type noopObservation struct{}

func (noopObservation) End(string)          {}
func (noopObservation) Mark(string)         {}
func (noopObservation) Usage(*UsageInfo)    {}
func (noopObservation) Count(string, int64) {}

type observerKey struct{}
type purposeKey struct{}
type runObservationKey struct{}

func WithObserver(ctx context.Context, observer Observer) context.Context {
	if observer == nil || ctx.Value(observerKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, observerKey{}, observer)
}

func WithObservationPurpose(ctx context.Context, purpose string) context.Context {
	return context.WithValue(ctx, purposeKey{}, purpose)
}

func StartObservation(ctx context.Context, op Operation) (context.Context, Observation) {
	observer, ok := ctx.Value(observerKey{}).(Observer)
	if !ok || observer == nil {
		return ctx, noopObservation{}
	}
	if op.Purpose == "" {
		op.Purpose, _ = ctx.Value(purposeKey{}).(string)
	}
	return observer.Start(ctx, op)
}

func WithRunObservation(ctx context.Context, observation Observation) context.Context {
	return context.WithValue(ctx, runObservationKey{}, observation)
}

func RunObservation(ctx context.Context) Observation {
	if obs, ok := ctx.Value(runObservationKey{}).(Observation); ok {
		return obs
	}
	return noopObservation{}
}

func ObservationOutcome(err error) string {
	switch {
	case err == nil:
		return OutcomeSuccess
	case errors.Is(err, context.DeadlineExceeded):
		return OutcomeTimeout
	case errors.Is(err, context.Canceled):
		return OutcomeCancelled
	default:
		return OutcomeError
	}
}

// WithObservationParent transfers only the sink's trace correlation, leaving
// run cancellation and authorization values on the manager-owned context.
func WithObservationParent(ctx, parent context.Context) context.Context {
	if parent == nil {
		return ctx
	}
	if observer, ok := ctx.Value(observerKey{}).(interface {
		WithParent(context.Context, context.Context) context.Context
	}); ok {
		return observer.WithParent(ctx, parent)
	}
	return ctx
}

type toolOutcomeKey struct{}
type ToolOutcome struct{ value atomic.Pointer[string] }

// WithToolOutcome is scoped to one actual tool execution. Adapters that return
// a business failure as a normal result can explicitly report it without
// changing their public return contract.
func WithToolOutcome(ctx context.Context) (context.Context, *ToolOutcome) {
	status := &ToolOutcome{}
	return context.WithValue(ctx, toolOutcomeKey{}, status), status
}

func ReportToolOutcome(ctx context.Context, outcome string) {
	if status, ok := ctx.Value(toolOutcomeKey{}).(*ToolOutcome); ok {
		switch outcome {
		case OutcomeError, OutcomeTimeout, OutcomeCancelled, OutcomeDenied, OutcomeInvalid:
			status.value.CompareAndSwap(nil, &outcome)
		}
	}
}
func (s *ToolOutcome) Outcome(err error) string {
	if err != nil {
		return ObservationOutcome(err)
	}
	if value := s.value.Load(); value != nil {
		return *value
	}
	return OutcomeSuccess
}
