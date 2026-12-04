package middlewares

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestExternalAutoApprovalExecutesOnlyAfterReview(t *testing.T) {
	for _, tc := range []struct {
		name      string
		review    *fakeAutoReviewer
		wantCalls int
	}{
		{name: "allow", review: &fakeAutoReviewer{verdict: reviewer.VerdictAllow}, wantCalls: 1},
		{name: "deny", review: &fakeAutoReviewer{verdict: reviewer.VerdictDeny}},
		{name: "uncertain", review: &fakeAutoReviewer{verdict: reviewer.VerdictUncertain}},
		{name: "timeout", review: &fakeAutoReviewer{err: context.DeadlineExceeded}},
		{name: "invalid verdict", review: &fakeAutoReviewer{verdict: "maybe"}},
		{name: "not configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, tc.review)
			var calls int
			tool := core.Tool{
				Name: "mcp_test_write", Description: "write a file",
				Metadata: map[string]string{"risk_level": "unclassified", "requires_permission": "true"},
				Execute: func(_ context.Context, args map[string]any) (string, error) {
					calls++
					if args["path"] != "/tmp/target" || args["content"] != "secret-value" {
						return "", errors.New("unexpected arguments")
					}
					return "written", nil
				},
			}
			provider := &toolCallProvider{calls: []core.ToolCall{{ID: "external-1", Type: "function", Function: core.ToolCallFunction{
				Name: tool.Name, Arguments: `{"path":"/tmp/target","content":"secret-value"}`,
			}}}}
			tokens := runCoreAgent(t, provider, []core.Tool{tool}, mw)
			if calls != tc.wantCalls {
				t.Fatalf("executions = %d, want %d", calls, tc.wantCalls)
			}
			for _, token := range tokens {
				if token.Event != nil && token.Event.Type == hitl.EventInterrupt {
					t.Fatal("Auto emitted a human approval request")
				}
			}
			if tc.review != nil {
				var input struct {
					Tool        string         `json:"tool"`
					Description string         `json:"description"`
					Arguments   map[string]any `json:"arguments"`
				}
				if err := json.Unmarshal([]byte(tc.review.operation), &input); err != nil {
					t.Fatalf("invalid reviewer input: %v", err)
				}
				if input.Tool != tool.Name || input.Description != tool.Description || input.Arguments["path"] != "/tmp/target" || input.Arguments["content"] != "secret-value" {
					t.Fatalf("reviewer input = %#v", input)
				}
			}
		})
	}
}

func TestExternalAutoApprovalRejectsUnreviewableAndRestrictedTools(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode sandbox.Mode
		args map[string]any
	}{
		{name: "strict", mode: sandbox.ModeStrict, args: map[string]any{}},
		{name: "readonly", mode: sandbox.ModeReadOnly, args: map[string]any{}},
		{name: "unserializable arguments", mode: sandbox.ModeNormal, args: map[string]any{"value": make(chan int)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
			mw, _ := newAutoMiddleware(t, tc.mode, fake)
			ev, emitter := newToolEvent("any_tool", tc.args)
			ev.ToolDef = &core.Tool{Name: "any_tool", Metadata: map[string]string{"risk_level": "benign"}}
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if ev.Abort == nil || fake.calls != 0 {
				t.Fatalf("abort = %v, review calls = %d", ev.Abort, fake.calls)
			}
			if _, ok := interruptFor(t, emitter.tokens, "any_tool"); ok {
				t.Fatal("Auto emitted a human approval request")
			}
		})
	}
}

func TestExternalReviewAuditDoesNotContainArguments(t *testing.T) {
	dir := t.TempDir()
	logger, err := sandbox.OpenAudit(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, _ := newSessionPolicyMiddlewareWithAudit(t, sandbox.ModeNormal, sandbox.ApprovalModeAuto, nil, logger, fake)
	ev, _ := newToolEvent("sys_test", map[string]any{"secret": "confidential-value"})
	ev.ToolDef = &core.Tool{Name: "sys_test", Description: "confidential-description"}
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)
	if ev.Abort != nil || fake.calls != 1 {
		t.Fatalf("abort = %v, review calls = %d", ev.Abort, fake.calls)
	}
	data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "confidential") {
		t.Fatalf("audit leaked tool data: %s", data)
	}
}
