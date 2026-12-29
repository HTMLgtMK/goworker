package service

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func promptTestContext(sid string) *model.Context {
	binding := &agentcontrol.SessionBinding{}
	binding.Set(sid)
	ctx := agentcontrol.WithBinding(context.Background(), binding)
	return model.NewContext(ctx, func(string) {}, func(*hitl.InterruptRequest) hitl.Decision {
		return hitl.Decision{Type: hitl.DecisionReject}
	}, nil)
}

func TestSubmitPromptAdmitsWithoutWaitingAndQueues(t *testing.T) {
	gated := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, gated)
	sid := p.CurrentSessionID()

	head, err := p.SubmitPrompt(promptTestContext(sid), "first")
	if err != nil {
		t.Fatalf("SubmitPrompt(head): %v", err)
	}
	if head.RunID == "" {
		t.Fatal("SubmitPrompt returned empty run id")
	}
	select {
	case <-gated.started:
	case <-time.After(5 * time.Second):
		t.Fatal("head never started")
	}
	rt := p.RouteSession(sid)
	if pending := rt.PendingRuns(); len(pending) != 0 {
		t.Fatalf("PendingRuns(head only) = %v, want empty", pending)
	}

	second, err := p.SubmitPrompt(promptTestContext(sid), "second")
	if err != nil {
		t.Fatalf("SubmitPrompt(follower): %v", err)
	}
	if pending := rt.PendingRuns(); !reflect.DeepEqual(pending, []string{second.RunID}) {
		t.Fatalf("PendingRuns = %v, want [%s]", pending, second.RunID)
	}

	close(gated.release)
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, h := range []runtimeagent.RunHandle{head, second} {
		if _, err := h.Wait(waitCtx); err != nil {
			t.Fatalf("run %s did not finish: %v", h.RunID, err)
		}
	}
	if pending := rt.PendingRuns(); len(pending) != 0 {
		t.Fatalf("PendingRuns(after drain) = %v, want empty", pending)
	}
}

func TestSubmitPromptRejectsReadOnlyThroughAgentAdmission(t *testing.T) {
	gated := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	close(gated.release)
	p := newPersistedPlugin(t, gated)
	sid := p.CurrentSessionID()
	p.RouteSession(sid).SetReadOnlyReason(errors.New("workspace gone"))
	if _, err := p.SubmitPrompt(promptTestContext(sid), "blocked"); err == nil || !strings.Contains(err.Error(), "workspace gone") {
		t.Fatalf("SubmitPrompt(read-only) err = %v, want workspace rejection", err)
	}
	if _, err := p.SubmitPrompt(nil, "blocked"); err == nil {
		t.Fatal("SubmitPrompt(nil ctx) succeeded")
	}
}
