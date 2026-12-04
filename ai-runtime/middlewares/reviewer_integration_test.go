package middlewares

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

type decisionProvider struct {
	response *core.ChatResponse
	calls    int
}

func (*decisionProvider) Name() string  { return "decision-test" }
func (*decisionProvider) Model() string { return "decision-test" }
func (p *decisionProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	return p.response, nil
}
func (*decisionProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("unexpected streaming call")
}

func TestAutoApprovalWithDecisionToolReviewer(t *testing.T) {
	for _, tc := range []struct {
		name, command, arguments, toolName string
		plain, abort                       bool
		calls                              int
	}{
		{"allow", "python -c 'print(1)'", `{"verdict":"allow"}`, "submit_review", false, false, 1},
		{"deny", "python -c 'print(1)'", `{"verdict":"deny"}`, "submit_review", false, true, 1},
		{"uncertain", "python -c 'print(1)'", `{"verdict":"uncertain"}`, "submit_review", false, true, 1},
		{"invalid arguments", "python -c 'print(1)'", `{"verdict":"allow","extra":true}`, "submit_review", false, true, 1},
		{"wrong tool", "python -c 'print(1)'", `{"verdict":"allow"}`, "other", false, true, 1},
		{"plain text", "python -c 'print(1)'", `{"verdict":"allow"}`, "", true, true, 1},
		{"hard deny", "rm -rf /", `{"verdict":"allow"}`, "submit_review", false, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{Type: "function", Function: core.ToolCallFunction{Name: tc.toolName, Arguments: tc.arguments}}}}
			finish := "tool_calls"
			if tc.plain {
				msg.ToolCalls = nil
				msg.Content = tc.arguments
				finish = "stop"
			}
			provider := &decisionProvider{response: &core.ChatResponse{Choices: []core.ResponseChoice{{Message: msg, FinishReason: finish}}}}
			r, err := reviewer.New(reviewer.Config{MaxInputBytes: 1024, MaxOutputBytes: 128, Timeout: time.Second, MaxConcurrent: 1}, provider)
			if err != nil {
				t.Fatal(err)
			}
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, nil)
			mw.autoReviewer = r
			ev, emitter := newToolEvent("bash", map[string]any{"command": tc.command})
			ev.ToolDef = &bash
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if (ev.Abort != nil) != tc.abort || provider.calls != tc.calls {
				t.Fatalf("abort=%v provider calls=%d; want abort=%v calls=%d", ev.Abort, provider.calls, tc.abort, tc.calls)
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("Auto emitted a HITL interrupt")
			}
		})
	}
}
