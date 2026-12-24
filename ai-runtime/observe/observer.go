// Package observe defines runtime-side observation contracts independent of an exporter SDK.
package observe

import (
	"context"

	"github.com/tinguo/goworker/ai-core/core"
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

	FirstChunk = "first_chunk"
	FirstText  = "first_text"
)

// Observation records an operation lifecycle. End is idempotent and Mark records
// only the first occurrence of a named milestone. Implementations must not panic.
type Observation interface {
	End(outcome string)
	Mark(name string)
	Usage(*core.UsageInfo)
	Count(name string, value int64)
}

type noopObservation struct{}

func (noopObservation) End(string)            {}
func (noopObservation) Mark(string)           {}
func (noopObservation) Usage(*core.UsageInfo) {}
func (noopObservation) Count(string, int64)   {}

type observerKey struct{}
type purposeKey struct{}
type privatePayloadKey struct{}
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

// WithPrivatePayload disables request/response body logging for an inference
// carrying sensitive context. Metrics and safe operation metadata remain
// available; adapters need not know which feature requested the redaction.
func WithPrivatePayload(ctx context.Context) context.Context {
	return context.WithValue(ctx, privatePayloadKey{}, true)
}

func PayloadLoggingAllowed(ctx context.Context) bool {
	private, _ := ctx.Value(privatePayloadKey{}).(bool)
	return !private
}

func StartObservation(ctx context.Context, op Operation) (context.Context, Observation) {
	observer, ok := ctx.Value(observerKey{}).(Observer)
	if !ok || observer == nil {
		return ctx, noopObservation{}
	}
	if op.Purpose == "" {
		op.Purpose, _ = ctx.Value(purposeKey{}).(string)
		if op.Purpose == "" && op.Name == ObserveInference {
			op.Purpose = "chat"
		}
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
