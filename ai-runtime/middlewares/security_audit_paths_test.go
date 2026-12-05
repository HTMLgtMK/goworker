package middlewares

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestSessionAuditReviewerAndExternalEdit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reviewer   *fakeAutoReviewer
		mode       sandbox.ApprovalMode
		external   bool
		wantReason string
		wantUser   string
		wantResult string
	}{
		{name: "reviewer deny", mode: sandbox.ApprovalModeAuto, reviewer: &fakeAutoReviewer{verdict: reviewer.VerdictDeny}, wantReason: "reviewer_deny", wantResult: "blocked"},
		{name: "reviewer error", mode: sandbox.ApprovalModeAuto, reviewer: &fakeAutoReviewer{err: context.DeadlineExceeded}, wantReason: "reviewer_error", wantResult: "blocked"},
		{name: "external edit", mode: sandbox.ApprovalModeManual, external: true, wantReason: "declared_permission_required", wantUser: string(hitl.DecisionEdit), wantResult: "executed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logger, err := sandbox.OpenAudit(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer logger.Close()
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddlewareWithAudit(t, sandbox.ModeNormal, tc.mode, decisions, logger, tc.reviewer)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
			ev.ToolDef = &bash
			if tc.external {
				ev.Tool.Function.Name = "sys_test"
				ev.ToolDef = &core.Tool{Name: "sys_test", Metadata: map[string]string{"requires_permission": "true", "risk_level": "critical"}}
				pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionEdit})
			}
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var entry sandbox.SecurityAuditEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatalf("audit %q: %v", data, err)
			}
			if entry.ReasonCode != tc.wantReason || entry.UserDecision != tc.wantUser || entry.Outcome != tc.wantResult {
				t.Fatalf("audit = %+v", entry)
			}
		})
	}
}

func TestAcceptEditsEditedCommandAuditIsRetained(t *testing.T) {
	for _, tc := range []struct {
		command, outcome string
	}{
		{"printf edited", "executed"},
		{"rm -rf /", "blocked"},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			dir := t.TempDir()
			logger, err := sandbox.OpenAudit(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer logger.Close()
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddlewareWithAudit(t, sandbox.ModeNormal, sandbox.ApprovalModeAcceptEdits, decisions, logger, nil)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "chmod 600 file"})
			ev.ToolDef = &bash
			pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionEdit, Command: tc.command})
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var entry sandbox.SecurityAuditEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatalf("audit %q: %v", data, err)
			}
			if entry.UserDecision != string(hitl.DecisionEdit) || entry.Outcome != tc.outcome {
				t.Fatalf("audit = %+v", entry)
			}
		})
	}
}

func TestSessionAuditWriteFailureLogsWarningWithoutChangingDecision(t *testing.T) {
	logger, err := sandbox.OpenAudit(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	mw, bash := newSessionPolicyMiddlewareWithAudit(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, make(chan hitl.Decision), logger, nil)
	ev, _ := newToolEvent("bash", map[string]any{"command": "printf safe"})
	ev.ToolDef = &bash
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)
	if ev.Abort != nil || !strings.Contains(logs.String(), "security audit write failed") {
		t.Fatalf("abort = %+v, logs = %q", ev.Abort, logs.String())
	}
}

func TestSessionAuditFailurePathsAndExternalTool(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setup      func(*HITLMiddleware, *core.BeforeToolEvent)
		wantReason string
	}{
		{name: "missing identity", wantReason: "missing_run_identity", setup: func(mw *HITLMiddleware, _ *core.BeforeToolEvent) {
			mw.autoIdentity = func(context.Context) (string, string, bool) { return "untrusted", "untrusted", false }
		}},
		{name: "missing provider", wantReason: "approval_required", setup: func(mw *HITLMiddleware, _ *core.BeforeToolEvent) { mw.decisionProvider = nil }},
		{name: "external tool", wantReason: "declared_permission_required", setup: func(mw *HITLMiddleware, ev *core.BeforeToolEvent) {
			mw.decisionProvider = nil
			ev.Tool.Function.Name = "sys_test"
			ev.ToolDef = &core.Tool{Name: "sys_test", Metadata: map[string]string{"requires_permission": "true", "risk_level": "critical"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logger, err := sandbox.OpenAudit(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer logger.Close()
			mw, bash := newSessionPolicyMiddlewareWithAudit(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, make(chan hitl.Decision), logger, nil)
			ev, _ := newToolEvent("bash", map[string]any{"command": "touch secret-value"})
			ev.ToolDef = &bash
			tc.setup(mw, ev)
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if ev.Abort == nil {
				t.Fatal("expected blocked tool")
			}
			data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var entry sandbox.SecurityAuditEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			if entry.ReasonCode != tc.wantReason || entry.Outcome != "blocked" {
				t.Fatalf("audit = %+v", entry)
			}
			if strings.Contains(string(data), "secret-value") || strings.Contains(string(data), "untrusted") {
				t.Fatalf("audit leaked input or untrusted identity: %s", data)
			}
		})
	}
}
