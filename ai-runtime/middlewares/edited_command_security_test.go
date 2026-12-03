package middlewares

import (
	"context"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestEditedCommandRequiresCurrentHostEntryAndRunIdentity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*HITLMiddleware, *core.BeforeToolEvent)
		want   string
	}{
		{"missing entry", func(_ *HITLMiddleware, ev *core.BeforeToolEvent) { ev.Entry = nil }, "could not be verified"},
		{"foreign entry", func(mw *HITLMiddleware, ev *core.BeforeToolEvent) {
			tool := *ev.ToolDef
			foreign := testToolSet(t, []core.Tool{tool}, nil)
			ev.Entry, _ = foreign.Lookup("bash")
		}, "could not be verified"},
		{"external bash", func(mw *HITLMiddleware, ev *core.BeforeToolEvent) {
			mw.toolSet = testToolSet(t, nil, []core.Tool{*ev.ToolDef})
			ev.Entry, _ = mw.toolSet.Lookup("bash")
		}, "could not be verified"},
		{"missing call id", func(_ *HITLMiddleware, ev *core.BeforeToolEvent) { ev.Tool.ID = "" }, "could not be verified"},
		{"missing identity", func(mw *HITLMiddleware, _ *core.BeforeToolEvent) {
			mw.autoIdentity = func(context.Context) (string, string, bool) { return "", "", false }
		}, "trusted run identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: "normal"})
			mw, set, tool := withTestSessionPolicy(t, NewHITLMiddleware(*cfg, nil))
			ev, _ := newToolEvent("bash", map[string]any{"command": "echo safe"})
			ev.ToolDef = tool
			ev.Entry, _ = set.Lookup("bash")
			tc.change(mw, ev)
			mw.recheckEditedSessionCommand(ev, "echo safe")
			if ev.Abort == nil || len(ev.Abort.Messages) != 1 || !strings.Contains(ev.Abort.Messages[0].Content, tc.want) {
				t.Fatalf("abort = %+v, want denial containing %q", ev.Abort, tc.want)
			}
		})
	}
}

func TestLegacyDeviceToolWithoutDefinitionFollowsSandboxMode(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mode          string
		wantAbort     bool
		wantInterrupt bool
	}{
		{name: "normal requires approval", mode: "normal", wantAbort: true, wantInterrupt: true},
		{name: "strict denies", mode: "strict", wantAbort: true},
		{name: "readonly denies", mode: "readonly", wantAbort: true},
		{name: "off permits", mode: "off"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: tc.mode})
			mw := NewHITLMiddleware(*cfg, nil)
			ev, emitter := newToolEvent("sys_legacy", map[string]any{"action": "test"})
			ev.ToolDef = nil
			mw.OnBeforeTool(ev)
			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("abort = %+v, want abort=%t", ev.Abort, tc.wantAbort)
			}
			if _, ok := interruptFor(t, emitter.tokens, "sys_legacy"); ok != tc.wantInterrupt {
				t.Fatalf("interrupt = %t, want %t", ok, tc.wantInterrupt)
			}
		})
	}
}

func TestRunGrantRejectsInvalidIdentityAndCommand(t *testing.T) {
	req := &hitl.InterruptRequest{ToolName: "bash", Command: "git push origin main", RiskLevel: "high", Effects: []string{"network"}}
	stored := session.ScopedRule{ID: "rule-1"}
	for _, tc := range []struct {
		name   string
		change func(*HITLMiddleware, *hitl.InterruptRequest)
	}{
		{"policy disabled", func(mw *HITLMiddleware, _ *hitl.InterruptRequest) { mw.policyEnabled = false }},
		{"foreign session", func(mw *HITLMiddleware, _ *hitl.InterruptRequest) {
			mw.autoIdentity = func(context.Context) (string, string, bool) { return "other", "run-1", true }
		}},
		{"missing run", func(mw *HITLMiddleware, _ *hitl.InterruptRequest) {
			mw.autoIdentity = func(context.Context) (string, string, bool) { return "session-1", "", true }
		}},
		{"invalid command", func(_ *HITLMiddleware, req *hitl.InterruptRequest) { req.Command = "" }},
		{"unknown effects", func(_ *HITLMiddleware, req *hitl.InterruptRequest) { req.Effects = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: "normal"})
			mw, _, _ := withTestSessionPolicy(t, NewHITLMiddleware(*cfg, nil))
			input := *req
			tc.change(mw, &input)
			if err := mw.addRunGrant(context.Background(), &input, stored); err == nil {
				t.Fatal("invalid grant was accepted")
			}
			if len(mw.runGrants) != 0 {
				t.Fatalf("invalid grant changed run grants: %+v", mw.runGrants)
			}
		})
	}
}
