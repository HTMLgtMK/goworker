package middlewares

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"

	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestAutoDecisionEvents(t *testing.T) {
	for _, tc := range []struct {
		name, command, decision, source, reason string
		fake                                    *fakeAutoReviewer
	}{
		{"policy allow", "printf safe", "allow", "policy", "deterministic_low_risk", nil},
		{"policy deny", "rm -rf /", "deny", "policy", "hard_deny", nil},
		{"review allow", "python -c 'print(1)'", "allow", "reviewer", "reviewer_allow", &fakeAutoReviewer{verdict: reviewer.VerdictAllow}},
		{"review deny", "python -c 'print(1)'", "deny", "reviewer", "reviewer_deny", &fakeAutoReviewer{verdict: reviewer.VerdictDeny}},
		{"review uncertain", "python -c 'print(1)'", "deny", "reviewer", "reviewer_uncertain", &fakeAutoReviewer{verdict: reviewer.VerdictUncertain}},
		{"invalid verdict", "python -c 'print(1)'", "deny", "reviewer", "reviewer_invalid_verdict", &fakeAutoReviewer{verdict: reviewer.Verdict("invalid")}},
		{"review failure", "python -c 'print(1)'", "deny", "reviewer", "reviewer_error", &fakeAutoReviewer{err: errors.New("secret response")}},
		{"review unavailable", "python -c 'print(1)'", "deny", "reviewer", "reviewer_unavailable", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, tc.fake)
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(event session.AutoDecisionEvent) { events = append(events, event) })(mw)
			ev, _ := newToolEvent("bash", map[string]any{"command": tc.command})
			ev.ToolDef = &bash
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if len(events) != 1 {
				t.Fatalf("events = %+v, want one", events)
			}
			got := events[0]
			if got.ToolCallID != ev.Tool.ID || got.ToolName != "bash" || got.Decision != tc.decision || got.Source != tc.source || got.ReasonCode == "" {
				t.Fatalf("event = %+v", got)
			}
			if tc.reason != "hard_deny" && got.ReasonCode != tc.reason {
				t.Fatalf("reason = %q, want %q", got.ReasonCode, tc.reason)
			}
			if (ev.Abort != nil) != (tc.decision == "deny") {
				t.Fatalf("decision changed execution: %+v", ev.Abort)
			}
		})
	}
}

func TestAutoDecisionEventBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*core.BeforeToolEvent)
		reason string
	}{
		{"missing tool", func(ev *core.BeforeToolEvent) { ev.Tool = nil }, "missing_tool_identity"},
		{"missing context", func(ev *core.BeforeToolEvent) { ev.Ctx = nil }, "missing_run_context"},
		{"missing call ID", func(ev *core.BeforeToolEvent) { ev.Tool.ID = "" }, "missing_run_identity"},
		{"missing definition", func(ev *core.BeforeToolEvent) { ev.ToolDef = nil }, "missing_tool_definition"},
		{"force human", func(ev *core.BeforeToolEvent) {
			ev.ToolDef.Metadata = map[string]string{"permission_policy": "always_hitl"}
		}, "force_human_auto_denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, &fakeAutoReviewer{verdict: reviewer.VerdictAllow})
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(e session.AutoDecisionEvent) { events = append(events, e) })(mw)
			ev, _ := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
			ev.ToolDef = &bash
			tc.mutate(ev)
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if ev.Abort == nil || len(events) != 1 || events[0].Decision != "deny" || events[0].Source != "policy" || events[0].ReasonCode != tc.reason {
				t.Fatalf("abort = %v, events = %+v", ev.Abort, events)
			}
		})
	}
}

func TestAutoDecisionEventExternalToolDoesNotLeakArguments(t *testing.T) {
	mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, &fakeAutoReviewer{verdict: reviewer.VerdictAllow})
	var events []session.AutoDecisionEvent
	WithAutoDecisionObserver(func(e session.AutoDecisionEvent) { events = append(events, e) })(mw)
	ev, _ := newToolEvent("sys_camera", map[string]any{"secret": "private-value"})
	ev.ToolDef = &core.Tool{Name: "sys_camera", Description: "private-description"}
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)
	if ev.Abort != nil || len(events) != 1 || events[0].Decision != "allow" || events[0].Source != "reviewer" || events[0].ToolName != "sys_camera" {
		t.Fatalf("abort = %v, events = %+v", ev.Abort, events)
	}
	payload, err := json.Marshal(events[0])
	if err != nil || strings.Contains(string(payload), "private-") {
		t.Fatalf("payload = %s, err = %v", payload, err)
	}
}

func TestAutoDecisionEventNotEmittedOutsideAuto(t *testing.T) {
	for _, mode := range []sandbox.ApprovalMode{sandbox.ApprovalModeManual, sandbox.ApprovalModeAcceptEdits} {
		t.Run(string(mode), func(t *testing.T) {
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, nil)
			policy, err := sandbox.NewPolicySnapshot("session-1", mode, &mw.sandboxCfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			mw.autoPolicy = policy
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(e session.AutoDecisionEvent) { events = append(events, e) })(mw)
			ev, _ := newToolEvent("bash", map[string]any{"command": "printf safe"})
			ev.ToolDef = &bash
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if len(events) != 0 {
				t.Fatalf("unexpected events: %+v", events)
			}
		})
	}
}
