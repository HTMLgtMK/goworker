//go:build unix

package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

func TestSchedulerRunsInSpecifiedReleasedSession(t *testing.T) {
	ctx := context.Background()
	p := newPersistedPlugin(t, fixedProvider{content: "scheduled answer"})
	target := p.CurrentSessionID()
	first, err := p.StartRunSync(target, runtimeagent.RunRequest{Input: core.TextInput("previous conversation")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := first.Wait(ctx); err != nil || got.State != runtimeagent.RunCompleted {
		t.Fatal(got, err)
	}
	other := newPersistedSession(t, p, fixedProvider{content: "scheduled answer"})
	if other == target {
		t.Fatal("same target and current")
	}
	if p.manager.Get(target) != nil {
		t.Fatal("target should have been released")
	}
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err = s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	d := scheduler.Definition{Name: "later", SessionID: target, Prompt: "scheduled prompt", Trigger: scheduler.Trigger{Type: "once", At: time.Now().Add(time.Hour)}}
	v, err := s.Create(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.RunNow(target, v.ID, "now"); err != nil {
		t.Fatal(err)
	}
	var execution scheduler.Execution
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		es, err := s.Executions(target, v.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(es) == 1 && es[0].State.Terminal() {
			execution = es[0]
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if execution.State != scheduler.Completed || execution.RunID == "" {
		t.Fatalf("execution %+v", execution)
	}
	if p.CurrentSessionID() != other {
		t.Fatal("scheduled execution changed foreground session")
	}
	if err = p.LoadBoundSession(target, ""); err != nil {
		t.Fatal(err)
	}
	updates, err := p.SessionHistory(target)
	if err != nil {
		t.Fatal(err)
	}
	var prior, scheduled bool
	for _, u := range updates {
		if u.Content == nil {
			continue
		}
		if u.Content.Text == "previous conversation" {
			prior = true
		}
		if u.Content.Text == "scheduled prompt" {
			var raw struct {
				Meta map[string]json.RawMessage `json:"_meta"`
			}
			if err = json.Unmarshal(u.Raw, &raw); err != nil {
				t.Fatal(err)
			}
			var origin session.ScheduledOrigin
			if err = json.Unmarshal(raw.Meta[session.ScheduledOriginMetadataKey], &origin); err != nil {
				t.Fatal(err)
			}
			if origin.ExecutionID != execution.ID || origin.ScheduleID != v.ID {
				t.Fatal(origin)
			}
			scheduled = true
		}
	}
	if !prior || !scheduled {
		t.Fatalf("history lost prior=%v scheduled=%v", prior, scheduled)
	}
	runID, res, err := p.Recover(ctx, execution)
	if err != nil || runID != execution.RunID || res.State != scheduler.Completed {
		t.Fatal(runID, res, err)
	}
	otherUpdates, err := p.SessionHistory(other)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range otherUpdates {
		if u.Content != nil && strings.Contains(u.Content.Text, "scheduled prompt") {
			t.Fatal("foreground history contaminated")
		}
	}
}

func TestScheduledAdmissionRespectsActiveSession(t *testing.T) {
	pv := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, pv)
	sid := p.CurrentSessionID()
	h, err := p.StartRunSync(sid, runtimeagent.RunRequest{Input: core.TextInput("foreground")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-pv.started:
	case <-time.After(5 * time.Second):
		t.Fatal("foreground did not start")
	}
	e := scheduler.Execution{ID: "execution_test", ScheduleID: "schedule_test", SessionID: sid, Prompt: "background"}
	if got, err := p.Submit(context.Background(), e); got != nil || !errors.Is(err, scheduler.ErrBusy) {
		t.Fatalf("admission=%v %v", got, err)
	}
	close(pv.release)
	if res, err := h.Wait(context.Background()); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
}

func TestSchedulerArchivePausesAndRetainsEmptyTarget(t *testing.T) {
	ctx := context.Background()
	p := newPersistedPlugin(t, fixedProvider{content: "test"})
	target, err := p.CreateBoundSessionForConnection("", "task-owner")
	if err != nil {
		t.Fatal(err)
	}
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err = s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	v, err := s.Create(ctx, scheduler.Definition{Name: "scheduled", SessionID: target, Prompt: "test", Trigger: scheduler.Trigger{Type: "once", At: time.Now().Add(time.Hour)}})
	if err != nil {
		t.Fatal(err)
	}
	p.UnbindConnectionSession("task-owner", target)
	p.cleanupEmptySession(ctx, target)
	if err = p.ValidateSession(ctx, target); err != nil {
		t.Fatal("empty schedule target cleaned:", err)
	}
	if err = p.ArchiveSession(target, "task-owner"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(target, v.ID)
	if err != nil || got.Enabled || got.PauseReason != "target unavailable" {
		t.Fatal(got, err)
	}
	if err = p.ValidateSession(ctx, target); !errors.Is(err, scheduler.ErrTargetUnavailable) {
		t.Fatal(err)
	}
}

type scheduleToolProvider struct {
	calls atomic.Int32
}

func (*scheduleToolProvider) Name() string  { return "schedule-tool-test" }
func (*scheduleToolProvider) Model() string { return "m" }
func (*scheduleToolProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}
func (p *scheduleToolProvider) Chat(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	if len(req.Tools) > 0 && p.calls.Add(1) == 1 {
		raw, _ := json.Marshal(map[string]any{"definition": map[string]any{"name": "test", "prompt": "weather", "trigger": map[string]any{"type": "once", "at": time.Now().Add(time.Hour).Format(time.RFC3339)}}})
		return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{ID: "tool_schedule", Type: "function", Function: core.ToolCallFunction{Name: "schedule_create", Arguments: string(raw)}}}}}}}, nil
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "done"}}}}, nil
}

func TestSchedulerAgentToolUsesManagedSessionAndHITL(t *testing.T) {
	p := newPersistedPlugin(t, &scheduleToolProvider{})
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	sid := p.CurrentSessionID()
	var approvals atomic.Int32
	h, err := p.StartRunSync(sid, runtimeagent.RunRequest{Input: core.TextInput("schedule weather tomorrow")}, runtimeagent.RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
		if req.ToolName != "schedule_create" || !req.ForceHITL {
			t.Errorf("unexpected approval: %+v", req)
			return hitl.Decision{Type: hitl.DecisionReject, InterruptID: req.ID}
		}
		approvals.Add(1)
		return hitl.Decision{Type: hitl.DecisionApprove, InterruptID: req.ID}
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if res, err := h.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	list, err := s.List(sid)
	if err != nil || len(list) != 1 || list[0].SessionID != sid || approvals.Load() != 1 {
		t.Fatal(list, err, approvals.Load())
	}
	if tools := scheduleTools(s, true); len(tools) != 1 || tools[0].Name != "schedule_list" {
		t.Fatal("unattended tools include mutations")
	}
	if _, err = scheduleTools(s, false)[0].Execute(context.Background(), map[string]any{}); err == nil {
		t.Fatal("unmanaged tool invocation allowed")
	}
}

func TestScheduledHistoryReplayCurrentAndLegacyInputMetadata(t *testing.T) {
	metadata := core.InputMetadata{Source: session.InputSourceScheduled, SourceID: "sched", RequestID: "exec"}
	origin := session.ScheduledOrigin{ScheduleID: "sched", ExecutionID: "exec"}
	current, _ := json.Marshal(metadata)
	legacy, _ := json.Marshal(origin)
	for _, custom := range []map[string]json.RawMessage{
		{core.InputMetadataKey: current},
		{session.ScheduledOriginMetadataKey: legacy},
	} {
		updates := roundUpdates([]core.Message{{Role: "user", Content: "prompt", Custom: custom}})
		if len(updates) != 1 {
			t.Fatalf("updates: %+v", updates)
		}
		var raw struct {
			Meta map[string]json.RawMessage `json:"_meta"`
		}
		if err := json.Unmarshal(updates[0].Raw, &raw); err != nil {
			t.Fatal(err)
		}
		var got session.ScheduledOrigin
		if err := json.Unmarshal(raw.Meta[session.ScheduledOriginMetadataKey], &got); err != nil || got != origin || updates[0].Content.Text != "prompt" {
			t.Fatalf("origin %+v, %v", got, err)
		}
	}
}
