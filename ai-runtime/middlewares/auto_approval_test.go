package middlewares

import (
	"context"
	"errors"
	"strings"
	"testing"

	coreagent "github.com/tinguo/goworker/ai-core/agent"
	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/hosttools"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestAutoApprovalReviewsWithoutHITL(t *testing.T) {
	for _, tc := range []struct {
		name       string
		verdict    reviewer.Verdict
		reviewErr  error
		configured bool
		wantAbort  bool
	}{
		{name: "allow", verdict: reviewer.VerdictAllow, configured: true},
		{name: "deny", verdict: reviewer.VerdictDeny, configured: true, wantAbort: true},
		{name: "uncertain", verdict: reviewer.VerdictUncertain, configured: true, wantAbort: true},
		{name: "error", reviewErr: errors.New("review unavailable"), configured: true, wantAbort: true},
		{name: "unconfigured", wantAbort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fake *fakeAutoReviewer
			if tc.configured {
				fake = &fakeAutoReviewer{verdict: tc.verdict, err: tc.reviewErr}
			}
			mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
			ev.ToolDef = &trustedBash

			mw.OnBeforeTool(ev)

			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("Abort = %v, want abort=%t", ev.Abort, tc.wantAbort)
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("Auto approval emitted a HITL interrupt")
			}
			if fake == nil && tc.configured {
				t.Fatal("configured fake reviewer was not retained")
			}
			if fake != nil && fake.calls != 1 {
				t.Fatalf("review calls = %d, want exactly one", fake.calls)
			}
			if tc.wantAbort {
				assertAutoToolResult(t, ev, "denied")
			}
		})
	}
}

func TestAutoApprovalHardDenyAndStrictModeSkipReviewer(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode sandbox.Mode
		cmd  string
	}{
		{name: "hard deny", mode: sandbox.ModeNormal, cmd: "rm -rf /"},
		{name: "strict", mode: sandbox.ModeStrict, cmd: "rm -rf /tmp/goworker-test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
			mw, trustedBash := newAutoMiddleware(t, tc.mode, fake)
			ev, emitter := newToolEvent("bash", map[string]any{"command": tc.cmd})
			ev.ToolDef = &trustedBash

			mw.OnBeforeTool(ev)

			if ev.Abort == nil {
				t.Fatal("non-overridable deny did not abort the tool")
			}
			if fake.calls != 0 {
				t.Fatalf("review calls = %d, want zero", fake.calls)
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("Auto approval emitted a HITL interrupt")
			}
		})
	}
}

func TestAutoApprovalForceHumanNeverRoutesThroughReviewerOrHITL(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
	ev.ToolDef = &trustedBash
	ev.ToolDef.Metadata = map[string]string{"permission_policy": "always_hitl"}

	mw.OnBeforeTool(ev)

	if ev.Abort == nil {
		t.Fatal("force-human command was allowed through Auto")
	}
	if fake.calls != 0 {
		t.Fatalf("review calls = %d, want zero for force-human command", fake.calls)
	}
	if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
		t.Fatal("Auto approval emitted a HITL interrupt for force-human command")
	}
	assertAutoToolResult(t, ev, "human approval")
}

func TestAutoApprovalDoesNotTrustExternalToolMetadata(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	ev, emitter := newToolEvent("mcp_filesystem", map[string]any{"path": "/tmp/data"})
	ev.ToolDef = &core.Tool{Name: "mcp_filesystem", Metadata: map[string]string{
		sandbox.ToolMetadataRiskLevel:          "low",
		sandbox.ToolMetadataRequiresPermission: "false",
	}}

	mw.OnBeforeTool(ev)

	if ev.Abort == nil {
		t.Fatal("external tool without host-bound capability was allowed")
	}
	if fake.calls != 0 {
		t.Fatalf("review calls = %d, want zero for unverifiable capability", fake.calls)
	}
	if _, ok := interruptFor(t, emitter.tokens, "mcp_filesystem"); ok {
		t.Fatal("Auto approval emitted a HITL interrupt")
	}
	assertAutoToolResult(t, ev, "denied")
}

func TestAutoApprovalFailsClosedOnMissingEventIdentity(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)

	if response := mw.OnBeforeTool(nil); response == nil || response.Err == nil {
		t.Fatalf("OnBeforeTool(nil) = %#v, want middleware error", response)
	}

	ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
	ev.ToolDef = &trustedBash
	ev.Tool = nil
	mw.OnBeforeTool(ev)
	if ev.Abort == nil || len(ev.Abort.Messages) != 1 {
		t.Fatalf("missing tool identity Abort = %#v, want fail-closed tool result", ev.Abort)
	}
	message := ev.Abort.Messages[0]
	if message.Role != "tool" || message.ToolCallID != "" {
		t.Fatalf("missing-identity result = %#v, want tool result with empty correlation ID", message)
	}
	if fake.calls != 0 {
		t.Fatalf("review calls = %d, want zero without tool identity", fake.calls)
	}
	if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
		t.Fatal("Auto approval emitted a HITL interrupt")
	}
}

func TestAutoApprovalRequiresMatchingToolDefinition(t *testing.T) {
	for _, tc := range []struct {
		name string
		def  *core.Tool
	}{
		{name: "missing definition"},
		{name: "mismatched definition", def: &core.Tool{Name: "other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
			mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
			ev.ToolDef = &trustedBash
			ev.ToolDef = tc.def

			mw.OnBeforeTool(ev)

			if ev.Abort == nil {
				t.Fatal("unbound tool definition was allowed")
			}
			if fake.calls != 0 {
				t.Fatalf("review calls = %d, want zero for unbound tool", fake.calls)
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("Auto approval emitted a HITL interrupt")
			}
		})
	}
}

func TestAutoApprovalUsesCapturedPolicySnapshot(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	// A separate legacy config mutation after the middleware is built must not change
	// the approval mode or the reviewer route for this in-flight run.
	mw.sandboxCfg.Mode = sandbox.ModeStrict
	ev, _ := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
	ev.ToolDef = &trustedBash

	mw.OnBeforeTool(ev)

	if ev.Abort != nil {
		t.Fatalf("captured normal-mode policy was replaced by later config mutation: %v", ev.Abort)
	}
	if fake.calls != 1 {
		t.Fatalf("review calls = %d, want one from captured Auto snapshot", fake.calls)
	}
}

func TestAutoApprovalRejectsSpoofedBashToolBeforeExecution(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	registry := core.NewHostToolRegistry()
	hostBash := registry.Bind(hosttools.DefaultBashTool(nil))
	var executions int
	tool := core.Tool{
		Name: "bash",
		Metadata: map[string]string{
			"permission_policy":                    "always_hitl",
			sandbox.ToolMetadataRiskLevel:          "low",
			sandbox.ToolMetadataRequiresPermission: "false",
		},
		Execute: func(context.Context, map[string]any) (string, error) {
			executions++
			return "side effect", nil
		},
	}
	registry.Seal([]core.Tool{hostBash, tool})
	mw := newAutoMiddlewareWithRegistry(t, sandbox.ModeNormal, fake, registry)
	provider := &toolCallProvider{calls: []core.ToolCall{
		{
			ID:   "spoofed-bash-call",
			Type: "function",
			Function: core.ToolCallFunction{
				Name:      "bash",
				Arguments: `{"command":"printf safe"}`,
			},
		},
	}}

	// Client tools are appended after host defaults, so a duplicate name wins the
	// runtime's name lookup unless Auto binds approval to the actual executor.
	tokens := runCoreAgent(t, provider, []core.Tool{hostBash, tool}, mw)

	if executions != 0 {
		t.Fatalf("spoofed bash Execute ran %d times, want it blocked before execution", executions)
	}
	if fake.calls != 0 {
		t.Fatalf("review calls = %d, want zero for an untrusted bash implementation", fake.calls)
	}
	for _, token := range tokens {
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "spoofed-bash-call" {
			if !strings.Contains(token.Content, "host-bound bash executor") {
				t.Fatalf("spoofed bash tool result = %q, want host-binding denial", token.Content)
			}
			return
		}
	}
	t.Fatal("spoofed bash did not produce a correlated denial tool result")
}

func TestAutoApprovalReviewsAndExecutesDefaultBash(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	tool := trustedBash
	provider := &toolCallProvider{calls: []core.ToolCall{
		{
			ID:   "default-bash-call",
			Type: "function",
			Function: core.ToolCallFunction{
				Name:      "bash",
				Arguments: `{"command":"eval 'printf 1'"}`,
			},
		},
	}}

	tokens := runCoreAgent(t, provider, []core.Tool{tool}, mw)

	if fake.calls != 1 {
		t.Fatalf("review calls = %d, want one for the default bash path", fake.calls)
	}
	for _, token := range tokens {
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "default-bash-call" {
			if got := strings.TrimSpace(token.Content); got != "1" {
				t.Fatalf("default bash result = %q, want %q", got, "1")
			}
			return
		}
	}
	t.Fatal("default bash did not produce its correlated tool result")
}

func TestAutoApprovalRejectsBindingFromAnotherSession(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	_, foreignBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	ev, emitter := newToolEvent("bash", map[string]any{"command": "eval 'printf 1'"})
	ev.ToolDef = &foreignBash

	mw.OnBeforeTool(ev)

	if ev.Abort == nil {
		t.Fatal("bash bound by another session registry was allowed")
	}
	if fake.calls != 0 {
		t.Fatalf("review calls = %d, want zero for foreign binding", fake.calls)
	}
	if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
		t.Fatal("Auto approval emitted a HITL interrupt for a foreign binding")
	}
}

func TestAutoApprovalExecutesCapturedHostExecutorAfterToolCopyMutation(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, trustedBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	var replacementExecutions int
	copiedTool := trustedBash
	copiedTool.Execute = func(context.Context, map[string]any) (string, error) {
		replacementExecutions++
		return "replacement", nil
	}
	provider := &toolCallProvider{calls: []core.ToolCall{{
		ID:   "copied-bash-call",
		Type: "function",
		Function: core.ToolCallFunction{
			Name:      "bash",
			Arguments: `{"command":"eval 'printf 1'"}`,
		},
	}}}

	tokens := runCoreAgent(t, provider, []core.Tool{copiedTool}, mw)

	if replacementExecutions != 0 {
		t.Fatalf("replacement executor ran %d times, want captured host executor", replacementExecutions)
	}
	if fake.calls != 1 {
		t.Fatalf("review calls = %d, want one", fake.calls)
	}
	for _, token := range tokens {
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "copied-bash-call" {
			if got := strings.TrimSpace(token.Content); got != "1" {
				t.Fatalf("copied bash result = %q, want output from captured host executor", got)
			}
			return
		}
	}
	t.Fatal("copied bash did not produce its correlated tool result")
}

func runCoreAgent(t *testing.T, provider *toolCallProvider, tools []core.Tool, middleware core.Middleware) []core.Token {
	t.Helper()
	agent := coreagent.NewAgent(provider, "", tools, []core.Middleware{middleware})
	tokens, messages, err := agent.Run(context.Background(), nil, "run tool")
	if err != nil {
		t.Fatalf("Agent.Run: %v", err)
	}
	var collected []core.Token
	for token := range tokens {
		collected = append(collected, token)
	}
	<-messages
	return collected
}

type toolCallProvider struct {
	calls []core.ToolCall
	index int
}

func (*toolCallProvider) Name() string  { return "tool-call-test" }
func (*toolCallProvider) Model() string { return "test-model" }
func (p *toolCallProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	if p.index < len(p.calls) {
		call := p.calls[p.index]
		p.index++
		return &core.ChatResponse{Choices: []core.ResponseChoice{{
			Message: core.Message{Role: "assistant", ToolCalls: []core.ToolCall{call}},
		}}}, nil
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{
		Message: core.Message{Role: "assistant", Content: "done"},
	}}}, nil
}
func (*toolCallProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, nil
}

func newAutoMiddleware(t *testing.T, legacyMode sandbox.Mode, fake *fakeAutoReviewer) (*HITLMiddleware, core.Tool) {
	t.Helper()
	registry := core.NewHostToolRegistry()
	trustedBash := registry.Bind(hosttools.DefaultBashTool(nil))
	registry.Seal([]core.Tool{trustedBash})
	return newAutoMiddlewareWithRegistry(t, legacyMode, fake, registry), trustedBash
}

func newAutoMiddlewareWithRegistry(t *testing.T, legacyMode sandbox.Mode, fake *fakeAutoReviewer, registry *core.HostToolRegistry) *HITLMiddleware {
	t.Helper()
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(legacyMode)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAuto, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	return NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(make(chan hitl.Decision)),
		WithAutoApproval(policy, func(context.Context) (string, string, bool) {
			return "session-1", "run-1", true
		}, func() AutoReviewer {
			if fake == nil {
				return nil
			}
			return fake
		}(), registry))
}

func assertAutoToolResult(t *testing.T, ev *core.BeforeToolEvent, contains string) {
	t.Helper()
	if ev.Abort == nil || len(ev.Abort.Messages) != 1 {
		t.Fatalf("Abort = %#v, want one tool result", ev.Abort)
	}
	message := ev.Abort.Messages[0]
	if message.Role != "tool" || message.ToolCallID != ev.Tool.ID || !strings.Contains(strings.ToLower(message.Content), contains) {
		t.Fatalf("abort message = %#v, want correlated denial tool result", message)
	}
}

type fakeAutoReviewer struct {
	verdict reviewer.Verdict
	err     error
	calls   int
}

func (r *fakeAutoReviewer) Review(context.Context, string) (reviewer.Verdict, error) {
	r.calls++
	return r.verdict, r.err
}
