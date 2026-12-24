package core

import (
	"context"
	"errors"
	"sync/atomic"
)

// Outcome is the generic operation result classification.
const (
	OutcomeSuccess   = "success"
	OutcomeError     = "error"
	OutcomeTimeout   = "timeout"
	OutcomeCancelled = "cancelled"
	OutcomeDenied    = "denied"
	OutcomeInvalid   = "invalid"
)

func OutcomeFromError(err error) string {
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
		return OutcomeFromError(err)
	}
	if value := s.value.Load(); value != nil {
		return *value
	}
	return OutcomeSuccess
}
