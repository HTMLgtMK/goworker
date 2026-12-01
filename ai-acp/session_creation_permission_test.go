package aiacp

import (
	"context"
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-acp/protocol"
)

type structuredPermissionRecorder struct {
	updateRecorder
	calls int
}

func (r *structuredPermissionRecorder) RequestPermissionResponse(context.Context, string, protocol.PermissionRequest) (protocol.PermissionResponse, error) {
	r.calls++
	feedback := "explain before running"
	return protocol.PermissionResponse{Outcome: protocol.PermissionOutcome{Outcome: "selected", OptionID: "reject_once", Content: &feedback}}, nil
}

type legacyPermissionRecorder struct{ updateRecorder }

func (*legacyPermissionRecorder) RequestPermission(context.Context, string, protocol.PermissionRequest) (string, error) {
	return "allow_once", nil
}

func TestSessionCreationReporterStructuredPermissionLifecycle(t *testing.T) {
	ctx := context.Background()
	target := &structuredPermissionRecorder{}
	reporter := newSessionCreationReporter(ctx, target)
	if _, err := reporter.RequestPermissionResponse(ctx, "session", protocol.PermissionRequest{}); !errors.Is(err, ErrSessionNotPublished) {
		t.Fatalf("pending permission error = %v", err)
	}
	if target.calls != 0 {
		t.Fatal("pending session forwarded permission")
	}
	reporter.AfterResponseWritten(ctx)
	response, err := reporter.RequestPermissionResponse(ctx, "session", protocol.PermissionRequest{})
	if err != nil || response.Outcome.Content == nil || *response.Outcome.Content != "explain before running" || target.calls != 1 {
		t.Fatalf("response = %+v, calls = %d, err = %v", response, target.calls, err)
	}
	discarded := newSessionCreationReporter(ctx, target)
	discarded.AfterResponseWriteFailed(ctx)
	if _, err := discarded.RequestPermissionResponse(ctx, "session", protocol.PermissionRequest{}); !errors.Is(err, protocol.ErrClosed) {
		t.Fatalf("discarded permission error = %v", err)
	}
	if target.calls != 1 {
		t.Fatal("discarded session forwarded permission")
	}
}

func TestSessionCreationReporterLegacyPermissionFallback(t *testing.T) {
	ctx := context.Background()
	reporter := newSessionCreationReporter(ctx, &legacyPermissionRecorder{})
	reporter.AfterResponseWritten(ctx)
	response, err := reporter.RequestPermissionResponse(ctx, "session", protocol.PermissionRequest{})
	if err != nil || response.Outcome.Outcome != "selected" || response.Outcome.OptionID != "allow_once" || response.Outcome.Content != nil {
		t.Fatalf("legacy response = %+v, err = %v", response, err)
	}
}
