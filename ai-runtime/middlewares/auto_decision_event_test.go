package middlewares

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"

	"github.com/tinguo/goworker/ai-runtime/hitl"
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

func TestDecisionEventEmissionByApprovalMode(t *testing.T) {
	for _, tc := range []struct {
		mode      sandbox.ApprovalMode
		wantEvent bool
	}{
		{mode: sandbox.ApprovalModeManual},
		{mode: sandbox.ApprovalModeAcceptEdits, wantEvent: true},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, nil)
			policy, err := sandbox.NewPolicySnapshot("session-1", tc.mode, &mw.sandboxCfg, nil)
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
			if (len(events) > 0) != tc.wantEvent {
				t.Fatalf("events = %+v, want event=%t", events, tc.wantEvent)
			}
		})
	}
}

func TestAcceptEditsDecisionEventsIdentifyPolicyAndReviewer(t *testing.T) {
	for _, tc := range []struct {
		name, toolName, command, decision, source, reason string
		reviewer                                          *fakeAutoReviewer
	}{
		{name: "deterministic allow", toolName: "bash", command: "printf safe", decision: "allow", source: "policy", reason: "deterministic_low_risk"},
		{name: "deterministic deny", toolName: "bash", command: "rm -rf /", decision: "deny", source: "policy", reason: "deny_pattern"},
		{name: "reviewer allow", toolName: "sys_camera", decision: "allow", source: "reviewer", reason: "reviewer_allow", reviewer: &fakeAutoReviewer{verdict: reviewer.VerdictAllow}},
		{name: "reviewer deny", toolName: "sys_camera", decision: "deny", source: "reviewer", reason: "reviewer_deny", reviewer: &fakeAutoReviewer{verdict: reviewer.VerdictDeny}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, tc.reviewer)
			policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, &mw.sandboxCfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			mw.autoPolicy = policy
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(event session.AutoDecisionEvent) { events = append(events, event) })(mw)
			toolDef := bash
			args := map[string]any{"command": tc.command}
			if tc.toolName != "bash" {
				toolDef = core.Tool{Name: tc.toolName, Metadata: map[string]string{sandbox.ToolMetadataRiskLevel: "medium"}}
				args = map[string]any{}
			}
			ev, _ := newToolEvent(tc.toolName, args)
			ev.ToolDef = &toolDef
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if len(events) != 1 {
				t.Fatalf("events = %+v, want exactly one", events)
			}
			got := events[0]
			if got.Decision != tc.decision || got.Source != tc.source || got.ReasonCode != tc.reason {
				t.Fatalf("event = %+v, want decision=%s source=%s reason=%s", got, tc.decision, tc.source, tc.reason)
			}
			if (ev.Abort != nil) != (tc.decision == "deny") {
				t.Fatalf("abort = %v, want denied=%t", ev.Abort, tc.decision == "deny")
			}
		})
	}
}

func TestAcceptEditsEditedCommandDoesNotEmitAutoDecision(t *testing.T) {
	for _, tc := range []struct {
		command string
		blocked bool
	}{
		{"printf edited", false},
		{"rm -rf /", true},
	} {
		t.Run(tc.command, func(t *testing.T) {
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddleware(t, sandbox.ModeNormal, sandbox.ApprovalModeAcceptEdits, decisions)
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(event session.AutoDecisionEvent) { events = append(events, event) })(mw)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "chmod 600 file"})
			ev.ToolDef = &bash
			pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionEdit, Command: tc.command})
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if (ev.Abort != nil) != tc.blocked || len(events) != 0 {
				t.Fatalf("abort=%v events=%+v", ev.Abort, events)
			}
		})
	}
}

func TestAcceptEditsHumanApprovalDoesNotEmitAutoDecision(t *testing.T) {
	for _, tc := range []struct {
		name      string
		decision  hitl.DecisionType
		wantAbort bool
	}{
		{name: "human allow", decision: hitl.DecisionApprove},
		{name: "human deny", decision: hitl.DecisionReject, wantAbort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, _ := newSessionPolicyMiddlewareWithProvider(
				t,
				sandbox.ModeNormal,
				sandbox.ApprovalModeAcceptEdits,
				decisionTypeProvider{decision: tc.decision},
			)
			var events []session.AutoDecisionEvent
			WithAutoDecisionObserver(func(event session.AutoDecisionEvent) { events = append(events, event) })(mw)
			tool := core.Tool{
				Name: "sys_camera",
				Metadata: map[string]string{
					sandbox.ToolMetadataRiskLevel:          "critical",
					sandbox.ToolMetadataRequiresPermission: "true",
				},
			}
			ev, emitter := newToolEvent(tool.Name, map[string]any{})
			ev.ToolDef = &tool
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if _, ok := interruptFor(t, emitter.tokens, tool.Name); !ok {
				t.Fatal("human approval path did not emit a permission request")
			}
			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("abort = %v, want denied=%t", ev.Abort, tc.wantAbort)
			}
			if len(events) != 0 {
				t.Fatalf("human decision emitted auto decision event: %+v", events)
			}
		})
	}
}
