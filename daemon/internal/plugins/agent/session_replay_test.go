//go:build unix

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

func TestSubscribeSessionHistoryAtRunBoundary(t *testing.T) {
	pv := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, pv)
	id := p.CurrentSessionID()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Seed durable history independently of the active run.
	st := p.storeFor(p.RouteSession(id))
	if _, err := st.Commit([]core.Message{{MsgID: session.NewMsgID(), Role: "user", Content: "previous turn"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.RouteSession(id).Session().ReloadFromStore(); err != nil {
		t.Fatal(err)
	}
	first, err := p.SubmitRun(id, runtimeagent.RunRequest{Input: core.TextInput("history boundary"), PublishInputOnStart: true}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-pv.started:
	case <-ctx.Done():
		t.Fatal("run did not start")
	}
	// Attaching while the active Run holds gate must return pre-run history and
	// replay that Run's events, not wait for the provider or duplicate its input.
	short, stop := context.WithTimeout(ctx, time.Second)
	history, attach, err := p.SubscribeSessionHistory(short, id)
	stop()
	if err != nil || attach.Subscription == nil {
		t.Fatalf("active replay: %+v, %v", attach, err)
	}
	defer attach.Subscription.Close()
	if len(history) != 1 || history[0].Content != "previous turn" || attach.CurrentRun == nil || attach.CurrentRun.RunID != first.RunID {
		t.Fatalf("active boundary: %+v, %+v", history, attach.CurrentRun)
	}
	waitRunEvents := func(res agentcontrol.AttachResult, runID string) {
		t.Helper()
		var started int
		for {
			select {
			case ev, ok := <-res.Subscription.Events():
				if !ok {
					t.Fatal("subscription closed")
				}
				if ev.Seq == 0 {
					continue
				}
				if ev.Seq <= res.StartSeq || ev.RunID != runID {
					t.Fatalf("historical run replayed or cursor gap: %+v", ev)
				}
				if ev.Type == session.EventRunStarted {
					started++
				}
				if ev.Type == session.EventRunFinished {
					if started != 1 {
						t.Fatalf("start event count = %d", started)
					}
					return
				}
			case <-ctx.Done():
				t.Fatal("live run not delivered")
			}
		}
	}
	close(pv.release)
	if r, err := first.Wait(ctx); err != nil || r.State != runtimeagent.RunCompleted {
		t.Fatal(r, err)
	}
	waitRunEvents(attach, first.RunID)
	// Acquire and release gate to observe the fully finalized Run.
	release, err := p.RouteSession(id).AcquireRun(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release()
	history, complete, err := p.SubscribeSessionHistory(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer complete.Subscription.Close()
	var user, answer bool
	for _, m := range history {
		user = user || m.Role == "user" && m.Content == "history boundary"
		answer = answer || m.Role == "assistant" && m.Content == "bg-gated"
	}
	if !user || !answer || complete.StartSeq == 0 {
		t.Fatalf("snapshot missing committed run: %+v", history)
	}
	second, err := p.SubmitRun(id, runtimeagent.RunRequest{Input: core.TextInput("after snapshot")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	waitRunEvents(complete, second.RunID)
	if r, err := second.Wait(ctx); err != nil || r.State != runtimeagent.RunCompleted {
		t.Fatal(r, err)
	}
}

func TestSubscribeSessionHistoryCancelsDuringMaintenance(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	id := p.CurrentSessionID()
	release, err := p.RouteSession(id).AcquireRun(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, res, err := p.SubscribeSessionHistory(ctx, id)
	if !errors.Is(err, context.DeadlineExceeded) || res.Subscription != nil {
		t.Fatal("maintenance replay cancellation", res, err)
	}
}

func TestSubscribeSessionHistoryDuringScheduledApproval(t *testing.T) {
	// A background run uses the same manager fallback as any detached Run.
	pv := &scheduleToolProvider{toolName: "bash", toolArgs: map[string]any{"command": "echo hitl-ok | tr a-z A-Z"}}
	p := newPersistedPlugin(t, pv)
	id := p.CurrentSessionID()
	if err := p.RouteSession(id).Session().SetApprovalMode(session.ApprovalModeManual); err != nil {
		t.Fatal(err)
	}
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	v, err := s.Create(ctx, scheduler.Definition{Name: "approval", SessionID: id, Prompt: "test scheduled approval", Trigger: scheduler.Trigger{Type: "once", At: time.Now().Add(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunNow(id, v.ID, "approval"); err != nil {
		t.Fatal(err)
	}
	var reqID string
	for reqID == "" {
		pending, err := p.PendingApprovals(id)
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) > 0 {
			reqID = pending[0].RequestID
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("scheduled approval not pending")
		case <-time.After(time.Millisecond):
		}
	}
	history, res, err := p.SubscribeSessionHistory(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Subscription.Close()
	if len(history) != 0 || res.CurrentRun == nil || res.CurrentRun.State != string(runtimeagent.RunWaiting) {
		t.Fatalf("invalid approval replay: %+v, %+v", history, res.CurrentRun)
	}
	if err := p.ResolveApproval(id, "tui", reqID, hitl.Decision{Type: hitl.DecisionReject}); err != nil {
		t.Fatal(err)
	}
	var requested, resolved bool
	for {
		select {
		case ev, ok := <-res.Subscription.Events():
			if !ok {
				t.Fatal("subscription closed")
			}
			switch ev.Type {
			case session.EventPermissionRequested:
				requested = true
			case session.EventPermissionResolved:
				resolved = true
			case session.EventRunFinished:
				if !requested || !resolved {
					t.Fatalf("approval lifecycle lost: requested=%v resolved=%v", requested, resolved)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("scheduled approval did not finish")
		}
	}
}
