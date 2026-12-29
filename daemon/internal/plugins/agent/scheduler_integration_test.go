//go:build unix

package service

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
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
	first, err := p.SubmitRun(target, runtimeagent.RunRequest{Input: core.TextInput("previous conversation")}, runtimeagent.RunCallbacks{})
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
			if u.InputMetadata == nil || *u.InputMetadata != (core.InputMetadata{Source: inputSourceScheduled, SourceID: v.ID, RequestID: execution.ID}) || len(u.Raw) != 0 {
				t.Fatalf("unexpected domain replay metadata: %+v", u)
			}
			scheduled = true
		}
	}
	if !prior || !scheduled {
		t.Fatalf("history lost prior=%v scheduled=%v", prior, scheduled)
	}
	// Scheduled and interactive start events use the same input metadata field;
	// only the adapter-published autonomous input contains the prompt text.
	journal := p.sessionJournalStore(p.manager.Get(target))
	events, err := journal.ReadEvents(0)
	if err != nil {
		t.Fatal(err)
	}
	var started, interactive bool
	for _, event := range events {
		if event.Type != session.EventRunStarted {
			continue
		}
		var payload struct {
			InputMetadata core.InputMetadata `json:"input_metadata"`
			Input         *string            `json:"input"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		switch event.RunID {
		case execution.RunID:
			if payload.InputMetadata != (core.InputMetadata{Source: inputSourceScheduled, SourceID: v.ID, RequestID: execution.ID}) || payload.Input == nil || *payload.Input != "scheduled prompt" {
				t.Fatalf("scheduled start payload: %s", event.Payload)
			}
			started = true
		case first.RunID:
			if payload.InputMetadata.Source != core.InputSourceUser || payload.Input != nil {
				t.Fatalf("interactive start payload: %s", event.Payload)
			}
			interactive = true
		}
	}
	if !started || !interactive {
		t.Fatalf("start events missing: scheduled=%v interactive=%v", started, interactive)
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
	h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("foreground")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-pv.started:
	case <-time.After(5 * time.Second):
		t.Fatal("foreground did not start")
	}
	e := scheduler.Execution{ID: "execution_test", ScheduleID: "schedule_test", SessionID: sid, Prompt: "background", Deadline: time.Now().Add(30 * time.Second), TimeoutSeconds: 5}
	queued, err := p.Submit(context.Background(), e)
	if err != nil || queued == nil {
		close(pv.release)
		t.Fatalf("admission %v %v", queued, err)
	}
	defer queued.Release()
	if pending := p.RouteSession(sid).PendingRuns(); len(pending) != 1 || pending[0] != queued.ID() {
		close(pv.release)
		t.Fatal(pending)
	}
	close(pv.release)
	if res, err := h.Wait(context.Background()); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if res, err := queued.Wait(ctx); err != nil || res.State != scheduler.Completed {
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
	calls      atomic.Int32
	definition map[string]any
	toolName   string
	toolArgs   map[string]any
	toolResult atomic.Value
	cronTools  atomic.Value
}

func (*scheduleToolProvider) Name() string  { return "schedule-tool-test" }
func (*scheduleToolProvider) Model() string { return "m" }
func (*scheduleToolProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}
func (p *scheduleToolProvider) Chat(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	if len(req.Tools) > 0 && p.calls.Add(1) == 1 {
		names := []string{}
		for _, tool := range req.Tools {
			if strings.HasPrefix(tool.Name, "cron_") {
				names = append(names, tool.Name)
			}
		}
		slices.Sort(names)
		p.cronTools.Store(names)
		def := p.definition
		if def == nil {
			def = map[string]any{"name": "test", "prompt": "weather", "trigger": map[string]any{"type": "once", "at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "timezone": "Asia/Shanghai"}}
		}
		args := p.toolArgs
		if args == nil {
			args = map[string]any{"definition": def}
		}
		name := p.toolName
		if name == "" {
			name = "cron_create"
		}
		raw, _ := json.Marshal(args)
		return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{ID: "tool_schedule", Type: "function", Function: core.ToolCallFunction{Name: name, Arguments: string(raw)}}}}}}}, nil
	}
	for _, msg := range req.Messages {
		if msg.Role == "tool" {
			p.toolResult.Store(msg.Content)
		}
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "done"}}}}, nil
}

func TestSchedulerAgentToolUsesManagedSessionWithoutHITL(t *testing.T) {
	p := newPersistedPlugin(t, &scheduleToolProvider{})
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	sid := p.CurrentSessionID()
	var approvals atomic.Int32
	h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("schedule weather tomorrow")}, runtimeagent.RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
		approvals.Add(1)
		t.Errorf("unexpected approval: %+v", req)
		return hitl.Decision{Type: hitl.DecisionReject, InterruptID: req.ID}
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
	if err != nil || len(list) != 1 || list[0].SessionID != sid || approvals.Load() != 0 {
		t.Fatal(list, err, approvals.Load())
	}
	tools := scheduleTools(s)
	want := []string{"cron_create", "cron_list", "cron_update", "cron_pause", "cron_resume", "cron_delete"}
	if len(tools) != len(want) {
		t.Fatalf("unexpected number of tools: %d", len(tools))
	}
	for i, name := range want {
		if tools[i].Name != name {
			t.Fatalf("tool %d = %q, want %q", i, tools[i].Name, name)
		}
	}
	if list[0].Trigger.Timezone != "" || list[0].Trigger.At.Location() != time.UTC {
		t.Fatalf("once trigger not normalized: %+v", list[0].Trigger)
	}
	if _, err = scheduleTools(s)[0].Execute(context.Background(), map[string]any{}); err == nil {
		t.Fatal("unmanaged tool invocation allowed")
	}
}

func TestSchedulerAgentToolLowRiskInAllApprovalModes(t *testing.T) {
	for _, mode := range []session.ApprovalMode{session.ApprovalModeManual, session.ApprovalModeAcceptEdits, session.ApprovalModeAuto} {
		t.Run(string(mode), func(t *testing.T) {
			p := newPersistedPlugin(t, &scheduleToolProvider{})
			s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
			p.SetScheduler(s)
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			sid := p.CurrentSessionID()
			if err := p.manager.Get(sid).Session().SetApprovalMode(mode); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("schedule a reminder")}, runtimeagent.RunCallbacks{
				Decide: func(req *hitl.InterruptRequest) hitl.Decision {
					t.Errorf("low risk Cron prompted for approval: %+v", req)
					return hitl.Decision{Type: hitl.DecisionReject, InterruptID: req.ID}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if res, err := h.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
				t.Fatal(res, err)
			}
			list, err := s.List(sid)
			if err != nil || len(list) != 1 {
				t.Fatalf("Cron did not execute: list=%+v err=%v", list, err)
			}
		})
	}
}

func TestSchedulerAgentToolCronExpressionPlacement(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  bool
	}{
		{"nested expression", false}, {"misplaced expression", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trigger := map[string]any{"type": "cron", "timezone": "Asia/Shanghai"}
			def := map[string]any{"name": "probe-cron", "prompt": "probe", "trigger": trigger}
			if tc.bad {
				def["expression"] = "0 3 1 1 *"
			} else {
				trigger["expression"] = "0 3 1 1 *"
			}
			pv := &scheduleToolProvider{definition: def}
			p := newPersistedPlugin(t, pv)
			s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
			p.SetScheduler(s)
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			sid := p.CurrentSessionID()
			h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("schedule probe")}, runtimeagent.RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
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
			if err != nil {
				t.Fatal(err)
			}
			result, _ := pv.toolResult.Load().(string)
			if tc.bad {
				if len(list) != 0 || !strings.Contains(result, `unknown field "expression"`) || !strings.Contains(result, "definition.trigger") {
					t.Fatalf("list=%+v tool result=%q", list, result)
				}
			} else if len(list) != 1 || list[0].Trigger.Expression != "0 3 1 1 *" {
				t.Fatalf("list=%+v tool result=%q", list, result)
			}
		})
	}
}

func TestSchedulerAgentToolManagementLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pv := &scheduleToolProvider{}
	p := newPersistedPlugin(t, pv)
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	sid := p.CurrentSessionID()
	def := scheduler.Definition{SessionID: sid, Name: "probe", Prompt: "old", Trigger: scheduler.Trigger{Type: "cron", Expression: "0 3 1 1 *", Timezone: "Asia/Shanghai"}}
	v, err := s.Create(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	call := func(name string, args map[string]any) string {
		t.Helper()
		pv.calls.Store(0)
		pv.toolResult.Store("")
		pv.toolName, pv.toolArgs = name, args
		var approvals atomic.Int32
		h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("manage cron")}, runtimeagent.RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
			approvals.Add(1)
			t.Errorf("unexpected approval: %+v", req)
			return hitl.Decision{Type: hitl.DecisionReject, InterruptID: req.ID}
		}})
		if err != nil {
			t.Fatal(err)
		}
		if res, err := h.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
			t.Fatal(res, err)
		}
		if approvals.Load() != 0 {
			t.Fatalf("%s approvals=%d", name, approvals.Load())
		}
		result, _ := pv.toolResult.Load().(string)
		return result
	}
	ref := func(rev uint64) map[string]any { return map[string]any{"schedule_id": v.ID, "expected_revision": rev} }
	assertState := func(rev uint64, enabled bool, prompt string) {
		t.Helper()
		got, err := s.Get(sid, v.ID)
		if err != nil || got.Revision != rev || got.Enabled != enabled || got.Prompt != prompt {
			t.Fatalf("state %+v err=%v", got, err)
		}
	}
	var list []scheduler.Schedule
	if result := call("cron_list", map[string]any{}); json.Unmarshal([]byte(result), &list) != nil || len(list) != 1 || list[0].ID != v.ID || list[0].Revision != 1 || strings.Contains(result, `"at":`) {
		t.Fatalf("list: %s", result)
	}
	if result := call("cron_list", map[string]any{"schedule_id": v.ID}); !strings.Contains(result, "unknown field") {
		t.Fatalf("unexpected list result: %s", result)
	}
	// Required field and stale revision must not mutate the schedule.
	if result := call("cron_pause", map[string]any{"schedule_id": v.ID}); !strings.Contains(result, "expected_revision") {
		t.Fatalf("missing revision: %s", result)
	}
	if result := call("cron_pause", ref(99)); !strings.Contains(result, "revision conflict") {
		t.Fatalf("stale revision: %s", result)
	}
	assertState(1, true, "old")
	update := ref(1)
	update["definition"] = map[string]any{"name": "probe", "prompt": "new", "trigger": map[string]any{"type": "cron", "expression": "0 4 1 1 *", "timezone": "Asia/Shanghai"}}
	call("cron_update", update)
	assertState(2, true, "new")
	call("cron_pause", ref(2))
	assertState(3, false, "new")
	call("cron_resume", ref(3))
	assertState(4, true, "new")
	call("cron_delete", ref(4))
	if _, err := s.Get(sid, v.ID); !errors.Is(err, scheduler.ErrNotFound) {
		t.Fatal(err)
	}
	if result := call("cron_list", map[string]any{}); result != "[]" {
		t.Fatalf("deleted list: %s", result)
	}
}

func TestHistoryReplayGenericInputMetadata(t *testing.T) {
	for _, metadata := range []core.InputMetadata{
		{Source: inputSourceScheduled, SourceID: "sched", RequestID: "exec"},
		{Source: core.InputSourceUser, RequestID: "client-request"},
		{Source: "event", SourceID: "source", RequestID: "event-request"},
	} {
		updates := roundUpdates([]core.Message{{Role: "user", Content: "prompt", InputMetadata: &metadata}})
		if len(updates) != 1 || updates[0].InputMetadata == nil || *updates[0].InputMetadata != metadata || updates[0].Content.Text != "prompt" || len(updates[0].Raw) != 0 {
			t.Fatalf("domain updates: %+v", updates)
		}
	}
}

func TestSchedulerInputMetadataRequiresCompleteIdentity(t *testing.T) {
	for _, e := range []scheduler.Execution{{}, {ScheduleID: "sched"}, {ID: "exec"}} {
		if _, err := scheduledInputMetadata(e); err == nil {
			t.Fatalf("accepted ambiguous occurrence: %+v", e)
		}
	}
}

func TestScheduledRunUsesSameCronToolsAndCanDeleteOwnSchedule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pv := &scheduleToolProvider{toolName: "cron_list", toolArgs: map[string]any{}}
	p := newPersistedPlugin(t, pv)
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	sid := p.CurrentSessionID()
	v, err := s.Create(ctx, scheduler.Definition{
		Name: "cleanup", SessionID: sid, Prompt: "delete this schedule",
		Trigger: scheduler.Trigger{Type: "once", At: time.Now().Add(time.Hour)},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Observe tools provided to an ordinary user Run.
	h, err := p.SubmitRun(sid, runtimeagent.RunRequest{Input: core.TextInput("list cron")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := h.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	ordinary, _ := pv.cronTools.Load().([]string)
	want := []string{"cron_create", "cron_delete", "cron_list", "cron_pause", "cron_resume", "cron_update"}
	if !slices.Equal(ordinary, want) {
		t.Fatalf("ordinary cron tools = %v, want %v", ordinary, want)
	}

	// The scheduler uses its normal admission adapter and scheduled input metadata.
	// A manual occurrence takes exactly that path without a wall-clock test delay.
	pv.calls.Store(0)
	pv.toolResult.Store("")
	pv.toolName = "cron_delete"
	pv.toolArgs = map[string]any{"schedule_id": v.ID, "expected_revision": v.Revision}
	if _, err := s.RunNow(sid, v.ID, "self-delete"); err != nil {
		t.Fatal(err)
	}
	var execution scheduler.Execution
	for {
		es, err := s.Executions(sid, v.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(es) == 1 && es[0].State.Terminal() {
			execution = es[0]
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("scheduled run did not finish")
		case <-time.After(5 * time.Millisecond):
		}
	}
	scheduled, _ := pv.cronTools.Load().([]string)
	if !slices.Equal(scheduled, ordinary) {
		t.Fatalf("scheduled tools = %v; ordinary tools = %v", scheduled, ordinary)
	}
	if execution.State != scheduler.Completed || execution.RunID == "" {
		t.Fatalf("scheduled run was not completed: %+v", execution)
	}
	if _, err := s.Get(sid, v.ID); !errors.Is(err, scheduler.ErrNotFound) {
		t.Fatalf("scheduled delete did not take effect: %v, tool response=%v", err, pv.toolResult.Load())
	}
	var deleted scheduler.Schedule
	result, _ := pv.toolResult.Load().(string)
	if err := json.Unmarshal([]byte(result), &deleted); err != nil || !deleted.Deleted || deleted.Enabled {
		t.Fatalf("scheduled delete result=%q, err=%v", result, err)
	}
}
