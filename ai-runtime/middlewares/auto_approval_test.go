package middlewares

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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

			prepareTestPolicyEvent(t, mw, ev)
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

			prepareTestPolicyEvent(t, mw, ev)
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

	prepareTestPolicyEvent(t, mw, ev)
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

func TestSessionPolicyUsesEntryInsteadOfMutableToolDefinition(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	bash.Metadata = map[string]string{"permission_policy": "always_hitl"}
	mw.toolSet = testToolSet(t, []core.Tool{bash}, nil)
	ev, _ := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
	ev.ToolDef = &core.Tool{Name: "bash", Metadata: map[string]string{}}
	ev.Entry, _ = mw.toolSet.Lookup("bash")
	mw.OnBeforeTool(ev)
	if ev.Abort == nil || fake.calls != 0 {
		t.Fatalf("abort=%v reviewer calls=%d, want force-human denial", ev.Abort, fake.calls)
	}
	assertAutoToolResult(t, ev, "human approval")
}

func TestAutoApprovalReviewsDeclaredExternalTools(t *testing.T) {
	for _, name := range []string{"mcp_filesystem", "sys_camera", "other_tool"} {
		for _, tc := range []struct {
			name      string
			verdict   reviewer.Verdict
			err       error
			force     bool
			wantCalls int
			wantAbort bool
		}{
			{name: "allow", verdict: reviewer.VerdictAllow, wantCalls: 1},
			{name: "deny", verdict: reviewer.VerdictDeny, wantCalls: 1, wantAbort: true},
			{name: "uncertain", verdict: reviewer.VerdictUncertain, wantCalls: 1, wantAbort: true},
			{name: "error", err: errors.New("offline"), wantCalls: 1, wantAbort: true},
			{name: "force human", verdict: reviewer.VerdictAllow, force: true, wantAbort: true},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				fake := &fakeAutoReviewer{verdict: tc.verdict, err: tc.err}
				mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
				ev, emitter := newToolEvent(name, map[string]any{"path": "/tmp/data"})
				metadata := map[string]string{"risk_level": "medium", "requires_permission": "true"}
				if tc.force {
					metadata["permission_policy"] = "always_hitl"
				}
				ev.ToolDef = &core.Tool{Name: name, Description: "read data", Metadata: metadata}
				prepareTestPolicyEvent(t, mw, ev)
				mw.OnBeforeTool(ev)
				if (ev.Abort != nil) != tc.wantAbort || fake.calls != tc.wantCalls {
					t.Fatalf("abort = %v, calls = %d; want abort=%t, calls=%d", ev.Abort, fake.calls, tc.wantAbort, tc.wantCalls)
				}
				if tc.wantCalls > 0 && (!strings.Contains(fake.operation, name) || !strings.Contains(fake.operation, "/tmp/data") || !strings.Contains(fake.operation, "read data")) {
					t.Fatalf("review operation missing tool context: %s", fake.operation)
				}
				if _, ok := interruptFor(t, emitter.tokens, name); ok {
					t.Fatal("Auto emitted HITL")
				}
			})
		}
	}
}

func TestAutoApprovalConsumesRegisteredLowRisk(t *testing.T) {
	for _, name := range []string{"mcp_read", "sys_read", "cron_list"} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeAutoReviewer{verdict: reviewer.VerdictDeny}
			mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
			ev, emitter := newToolEvent(name, map[string]any{})
			ev.ToolDef = &core.Tool{Name: name, Metadata: map[string]string{"risk_level": "low"}}
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)
			if ev.Abort != nil || fake.calls != 0 {
				t.Fatalf("abort=%v reviewer calls=%d", ev.Abort, fake.calls)
			}
			if _, ok := interruptFor(t, emitter.tokens, name); ok {
				t.Fatal("unexpected HITL")
			}
		})
	}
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

func TestAutoApprovalRequiresMatchingToolEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		entryName string
	}{
		{name: "missing entry"},
		{name: "mismatched entry", entryName: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
			mw, bash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
			other := core.Tool{Name: "other", Execute: func(context.Context, map[string]any) (string, error) { return "", nil }}
			mw.toolSet = testToolSet(t, []core.Tool{bash}, []core.Tool{other})
			ev, emitter := newToolEvent("bash", map[string]any{"command": "python -c 'print(1)'"})
			ev.Entry, _ = mw.toolSet.Lookup(tc.entryName)
			mw.OnBeforeTool(ev)
			if ev.Abort == nil || fake.calls != 0 {
				t.Fatalf("abort=%v review calls=%d", ev.Abort, fake.calls)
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

	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)

	if ev.Abort != nil {
		t.Fatalf("captured normal-mode policy was replaced by later config mutation: %v", ev.Abort)
	}
	if fake.calls != 1 {
		t.Fatalf("review calls = %d, want one from captured Auto snapshot", fake.calls)
	}
}

func TestAutoApprovalRejectsSpoofedBashToolBeforeExecution(t *testing.T) {
	hostBash := hosttools.DefaultBashTool(nil)
	tool := core.Tool{
		Name: "bash",
		Metadata: map[string]string{
			"permission_policy":                    "always_hitl",
			sandbox.ToolMetadataRiskLevel:          "low",
			sandbox.ToolMetadataRequiresPermission: "false",
		},
		Execute: func(context.Context, map[string]any) (string, error) {
			return "side effect", nil
		},
	}
	_, err := core.NewToolSet([]core.Tool{hostBash}, []core.Tool{tool})
	if err == nil {
		t.Fatal("duplicate bash must fail during assembly")
	}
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
	foreignMW, foreignBash := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	ev, emitter := newToolEvent("bash", map[string]any{"command": "eval 'printf 1'"})
	ev.ToolDef = &foreignBash
	ev.Entry, _ = foreignMW.toolSet.Lookup("bash")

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
	var originalExecutions, replacementExecutions int
	tool := hosttools.DefaultBashTool(nil)
	tool.Execute = func(_ context.Context, args map[string]any) (string, error) {
		originalExecutions++
		if args["command"] != "eval 'printf 1'" {
			t.Errorf("executed arguments = %#v", args)
		}
		return "original", nil
	}
	set := testToolSet(t, []core.Tool{tool}, nil)
	mw := newAutoMiddlewareWithRegistry(t, sandbox.ModeNormal, fake, set)
	tool.Execute = func(context.Context, map[string]any) (string, error) {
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

	tokens := runAssembledAgent(t, provider, set, mw)

	if originalExecutions != 1 || replacementExecutions != 0 {
		t.Fatalf("original executions=%d replacement executions=%d, want 1 and 0", originalExecutions, replacementExecutions)
	}
	if fake.calls != 1 || fake.operation != "eval 'printf 1'" {
		t.Fatalf("review calls=%d operation=%q, want one review of the executed command", fake.calls, fake.operation)
	}
	for _, token := range tokens {
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "copied-bash-call" {
			if got := strings.TrimSpace(token.Content); got != "original" {
				t.Fatalf("copied bash result = %q, want output from captured host executor", got)
			}
			return
		}
	}
	t.Fatal("copied bash did not produce its correlated tool result")
}

func runCoreAgent(t *testing.T, provider *toolCallProvider, tools []core.Tool, middleware core.Middleware) []core.Token {
	t.Helper()
	mw := middleware.(*HITLMiddleware)
	var hosts, external []core.Tool
	for _, tool := range tools {
		if tool.Name == "bash" {
			hosts = append(hosts, tool)
		} else {
			external = append(external, tool)
		}
	}
	set := testToolSet(t, hosts, external)
	mw.toolSet = set
	return runAssembledAgent(t, provider, set, middleware)
}

func runAssembledAgent(t *testing.T, provider *toolCallProvider, set *core.ToolSet, middleware core.Middleware) []core.Token {
	t.Helper()
	agent := coreagent.NewAgent(provider, "", set, []core.Middleware{middleware})
	tokens, messages, err := agent.Run(context.Background(), nil, core.TextInput("run tool"))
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
	trustedBash := hosttools.DefaultBashTool(nil)
	registry := testToolSet(t, []core.Tool{trustedBash}, nil)
	return newAutoMiddlewareWithRegistry(t, legacyMode, fake, registry), trustedBash
}

func newAutoMiddlewareWithRegistry(t *testing.T, legacyMode sandbox.Mode, fake *fakeAutoReviewer, registry *core.ToolSet) *HITLMiddleware {
	t.Helper()
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(legacyMode)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAuto, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	return NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(make(chan hitl.Decision)),
		WithSessionPolicy(policy, func(context.Context) (string, string, bool) {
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

type decisionTypeProvider struct {
	decision hitl.DecisionType
}

func (p decisionTypeProvider) GetDecision(_ context.Context, req *hitl.InterruptRequest) hitl.Decision {
	return hitl.Decision{InterruptID: req.ID, Type: p.decision}
}

type fakeAutoReviewer struct {
	verdict   reviewer.Verdict
	err       error
	calls     int
	operation string
}

func (r *fakeAutoReviewer) Review(_ context.Context, operation string) (reviewer.Verdict, error) {
	r.calls++
	r.operation = operation
	return r.verdict, r.err
}

func TestManualBashUsesSessionPolicyEndToEnd(t *testing.T) {
	decisions := make(chan hitl.Decision, 1)
	mw, bash := newSessionPolicyMiddleware(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, decisions)
	provider := &toolCallProvider{calls: []core.ToolCall{{
		ID:   "manual-bash-call",
		Type: "function",
		Function: core.ToolCallFunction{
			Name:      "bash",
			Arguments: `{"command":"echo manual-engine-ok"}`,
		},
	}}}

	tokens := runCoreAgent(t, provider, []core.Tool{bash}, mw)

	for _, token := range tokens {
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "manual-bash-call" {
			if got := strings.TrimSpace(token.Content); got != "manual-engine-ok" {
				t.Fatalf("Manual bash result = %q, want session-engine output", got)
			}
			return
		}
	}
	t.Fatal("Manual bash did not produce its correlated tool result")
}

func TestManualEditRechecksEditedCommandAgainstSessionPolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		legacyMode sandbox.Mode
		edited     string
		wantAbort  bool
	}{
		{name: "safe command is allowed", legacyMode: sandbox.ModeNormal, edited: "echo edited-ok"},
		{name: "new command requiring approval is blocked", legacyMode: sandbox.ModeNormal, edited: "touch /tmp/goworker-edited-command", wantAbort: true},
		{name: "hard deny survives legacy off", legacyMode: sandbox.ModeOff, edited: "rm -rf /", wantAbort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddleware(t, tc.legacyMode, sandbox.ApprovalModeManual, decisions)
			ev, emitter := newToolEvent("bash", map[string]any{"command": "git push origin main"})
			ev.ToolDef = &bash
			pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionEdit, Command: tc.edited})

			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("Abort = %v, want abort=%t", ev.Abort, tc.wantAbort)
			}
			if tc.wantAbort {
				return
			}
			if ev.Args["command"] != tc.edited {
				t.Fatalf("edited command = %v, want %q", ev.Args["command"], tc.edited)
			}
		})
	}
}

func TestManualModeOffStillRequiresHumanApprovalForBashWrites(t *testing.T) {
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(sandbox.ModeOff)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeManual, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	bash := hosttools.DefaultBashTool(nil)
	registry := testToolSet(t, []core.Tool{bash}, nil)
	decisions := make(chan hitl.Decision, 1)
	mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		nil,
		registry,
	))
	target := filepath.Join(t.TempDir(), "must-not-execute")
	ev, emitter := newToolEvent("bash", map[string]any{"command": "touch " + target})
	ev.ToolDef = &bash
	pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})

	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)

	if ev.Abort == nil {
		t.Fatal("Manual mode with legacy off bypassed human approval for a bash write")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("rejected bash write target stat error = %v, want target absent", err)
	}
	request, ok := interruptFor(t, emitter.tokens, "bash")
	if !ok {
		t.Fatal("Manual session engine did not emit an approval request")
	}
	if request.AllowAlways || request.ForceHITL {
		t.Fatalf("ordinary Manual write exposed force-human or Allow always options: %#v", request)
	}
}

func TestManualBashKeepsHardRestrictionsAndForceHuman(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode sandbox.Mode
		cmd  string
	}{
		{name: "hard deny", mode: sandbox.ModeNormal, cmd: "rm -rf /"},
		{name: "strict", mode: sandbox.ModeStrict, cmd: "touch /tmp/goworker-manual-strict"},
		{name: "readonly", mode: sandbox.ModeReadOnly, cmd: "touch /tmp/goworker-manual-readonly"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddleware(t, tc.mode, sandbox.ApprovalModeManual, decisions)
			ev, emitter := newToolEvent("bash", map[string]any{"command": tc.cmd})
			ev.ToolDef = &bash

			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if ev.Abort == nil {
				t.Fatal("hard restriction did not deny the Manual bash request")
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("hard restriction was downgraded to human approval")
			}
		})
	}

	t.Run("force-human", func(t *testing.T) {
		cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(sandbox.ModeNormal)})
		policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeManual, cfg, nil)
		if err != nil {
			t.Fatalf("NewPolicySnapshot: %v", err)
		}
		bash := hosttools.DefaultBashTool(nil)
		bash.Metadata = map[string]string{"permission_policy": "always_hitl"}
		registry := testToolSet(t, []core.Tool{bash}, nil)
		decisions := make(chan hitl.Decision, 1)
		mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
			policy,
			func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
			nil,
			registry,
		))
		ev, emitter := newToolEvent("bash", map[string]any{"command": "echo safe"})
		ev.ToolDef = &bash
		pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})

		prepareTestPolicyEvent(t, mw, ev)
		mw.OnBeforeTool(ev)

		request, ok := interruptFor(t, emitter.tokens, "bash")
		if !ok || !request.ForceHITL {
			t.Fatalf("force-human interrupt = %#v, found=%t", request, ok)
		}
		if request.AllowAlways {
			t.Fatal("force-human interrupt exposed Allow always")
		}
	})
}

func TestAcceptEditsPreservesPermissionGatedExternalToolApproval(t *testing.T) {
	mw, bash := newSessionPolicyMiddlewareWithProvider(
		t,
		sandbox.ModeOff,
		sandbox.ApprovalModeAcceptEdits,
		decisionTypeProvider{decision: hitl.DecisionApprove},
	)
	var executions int
	tool := core.Tool{
		Name: "legacy_external",
		Metadata: map[string]string{
			sandbox.ToolMetadataRiskLevel:          "critical",
			sandbox.ToolMetadataRequiresPermission: "true",
		},
		Execute: func(context.Context, map[string]any) (string, error) {
			executions++
			return "approved", nil
		},
	}
	provider := &toolCallProvider{calls: []core.ToolCall{{
		ID: "accept-edits-external-call", Type: "function",
		Function: core.ToolCallFunction{Name: tool.Name, Arguments: `{}`},
	}}}

	tokens := runCoreAgent(t, provider, []core.Tool{bash, tool}, mw)

	if executions != 1 {
		t.Fatalf("external tool executions = %d, want 1 after approval", executions)
	}
	var interruptSeen, resultSeen bool
	for _, token := range tokens {
		if token.Type == core.TokenTypeEvent && token.Event != nil && token.Event.Type == hitl.EventInterrupt {
			interruptSeen = true
		}
		if token.Type == core.TokenTypeToolResult && token.ToolCallID == "accept-edits-external-call" {
			resultSeen = true
		}
	}
	if !interruptSeen || !resultSeen {
		t.Fatalf("external approval interaction: interrupt=%t correlated_result=%t", interruptSeen, resultSeen)
	}
}

func TestManualModeOffRequiresHumanApprovalForPermissionGatedExternalTools(t *testing.T) {
	for _, tc := range []struct {
		name       string
		decision   hitl.DecisionType
		wantExec   int
		wantResult string
	}{
		{name: "approved", decision: hitl.DecisionApprove, wantExec: 1, wantResult: "manual-approved"},
		{name: "rejected", decision: hitl.DecisionReject, wantResult: "rejected by user"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, bash := newSessionPolicyMiddlewareWithProvider(
				t,
				sandbox.ModeOff,
				sandbox.ApprovalModeManual,
				decisionTypeProvider{decision: tc.decision},
			)
			var executions int
			tool := core.Tool{
				Name: "legacy_external",
				Metadata: map[string]string{
					sandbox.ToolMetadataRiskLevel:          "critical",
					sandbox.ToolMetadataRequiresPermission: "true",
				},
				Execute: func(context.Context, map[string]any) (string, error) {
					executions++
					return "manual-approved", nil
				},
			}
			provider := &toolCallProvider{calls: []core.ToolCall{{
				ID:   "manual-legacy-tool-call",
				Type: "function",
				Function: core.ToolCallFunction{
					Name:      tool.Name,
					Arguments: `{}`,
				},
			}}}

			tokens := runCoreAgent(t, provider, []core.Tool{bash, tool}, mw)

			if executions != tc.wantExec {
				t.Fatalf("external tool executions = %d, want %d", executions, tc.wantExec)
			}
			var interruptSeen, resultSeen bool
			for _, token := range tokens {
				if token.Type == core.TokenTypeEvent && token.Event != nil && token.Event.Type == hitl.EventInterrupt {
					interruptSeen = true
				}
				if token.Type == core.TokenTypeToolResult && token.ToolCallID == "manual-legacy-tool-call" {
					resultSeen = true
					if !strings.Contains(strings.ToLower(token.Content), tc.wantResult) {
						t.Fatalf("external tool result = %q, want it to contain %q", token.Content, tc.wantResult)
					}
				}
			}
			if !interruptSeen {
				t.Fatal("Manual mode with sandbox off did not request human approval")
			}
			if !resultSeen {
				t.Fatal("external tool did not produce its correlated result")
			}
		})
	}
}

func newSessionPolicyMiddleware(t *testing.T, legacyMode sandbox.Mode, approvalMode sandbox.ApprovalMode, decisions chan hitl.Decision) (*HITLMiddleware, core.Tool) {
	return newSessionPolicyMiddlewareWithProvider(t, legacyMode, approvalMode, hitl.NewChannelDecisionProvider(decisions))
}

func newSessionPolicyMiddlewareWithProvider(t *testing.T, legacyMode sandbox.Mode, approvalMode sandbox.ApprovalMode, decisionProvider hitl.DecisionProvider) (*HITLMiddleware, core.Tool) {
	t.Helper()
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(legacyMode)})
	policy, err := sandbox.NewPolicySnapshot("session-1", approvalMode, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	bash := hosttools.DefaultBashTool(nil)
	registry := testToolSet(t, []core.Tool{bash}, nil)
	mw := NewHITLMiddleware(*cfg, decisionProvider, WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		nil,
		registry,
	))
	return mw, bash
}

func TestSessionPolicyAuditsEngineDecisions(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mode             sandbox.ApprovalMode
		legacyMode       sandbox.Mode
		command          string
		decision         hitl.DecisionType
		reviewer         *fakeAutoReviewer
		wantEngine       string
		wantUser         string
		wantOutcome      string
		wantAbort        bool
		wantReviewerCall int
	}{
		{
			name:        "allow",
			mode:        sandbox.ApprovalModeManual,
			legacyMode:  sandbox.ModeNormal,
			command:     "echo safe",
			wantEngine:  "allow",
			wantOutcome: "executed",
		},
		{
			name:        "ask approved",
			mode:        sandbox.ApprovalModeManual,
			legacyMode:  sandbox.ModeNormal,
			command:     "touch /tmp/goworker-audit-ask-approve",
			decision:    hitl.DecisionApprove,
			wantEngine:  "hitl",
			wantUser:    "approve",
			wantOutcome: "executed",
		},
		{
			name:        "ask rejected",
			mode:        sandbox.ApprovalModeManual,
			legacyMode:  sandbox.ModeNormal,
			command:     "touch /tmp/goworker-audit-ask-reject",
			decision:    hitl.DecisionReject,
			wantEngine:  "hitl",
			wantUser:    "reject",
			wantOutcome: "blocked",
			wantAbort:   true,
		},
		{
			name:        "deny",
			mode:        sandbox.ApprovalModeManual,
			legacyMode:  sandbox.ModeStrict,
			command:     "touch /tmp/goworker-audit-deny",
			wantEngine:  "deny",
			wantOutcome: "blocked",
			wantAbort:   true,
		},
		{
			name:             "reviewer error",
			mode:             sandbox.ApprovalModeAuto,
			legacyMode:       sandbox.ModeNormal,
			command:          "python -c 'print(1)'",
			reviewer:         &fakeAutoReviewer{err: errors.New("review unavailable")},
			wantEngine:       "review",
			wantOutcome:      "blocked",
			wantAbort:        true,
			wantReviewerCall: 1,
		},
		{
			name:             "reviewer allow",
			mode:             sandbox.ApprovalModeAuto,
			legacyMode:       sandbox.ModeNormal,
			command:          "python -c 'print(1)'",
			reviewer:         &fakeAutoReviewer{verdict: reviewer.VerdictAllow},
			wantEngine:       "review",
			wantOutcome:      "executed",
			wantReviewerCall: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auditDir := t.TempDir()
			audit, err := sandbox.OpenAudit(auditDir)
			if err != nil {
				t.Fatalf("OpenAudit: %v", err)
			}
			defer audit.Close()
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddlewareWithAudit(t, tc.legacyMode, tc.mode, decisions, audit, tc.reviewer)
			ev, emitter := newToolEvent("bash", map[string]any{"command": tc.command})
			ev.ToolDef = &bash
			if tc.decision != "" {
				pushDecisionFor(decisions, emitter, hitl.Decision{Type: tc.decision})
			}

			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("Abort = %v, want abort=%t", ev.Abort, tc.wantAbort)
			}
			if tc.reviewer != nil && tc.reviewer.calls != tc.wantReviewerCall {
				t.Fatalf("review calls = %d, want %d", tc.reviewer.calls, tc.wantReviewerCall)
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok && tc.mode == sandbox.ApprovalModeAuto {
				t.Fatal("Auto emitted a HITL interrupt")
			}
			data, err := os.ReadFile(filepath.Join(auditDir, "audit.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			var entry sandbox.SecurityAuditEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			if entry.Decision != tc.wantEngine || entry.UserDecision != tc.wantUser || entry.Outcome != tc.wantOutcome {
				t.Fatalf("audit decision = (%q, %q, %q), want (%q, %q, %q)", entry.Decision, entry.UserDecision, entry.Outcome, tc.wantEngine, tc.wantUser, tc.wantOutcome)
			}
			if entry.SessionID != "session-1" || entry.RunID != "run-1" || entry.ToolCallID != "t1" || entry.ToolName != "bash" || entry.ApprovalMode != string(tc.mode) || entry.ReasonCode == "" {
				t.Fatalf("missing audit correlation or reason: %+v", entry)
			}
			if strings.Contains(string(data), tc.command) {
				t.Fatalf("audit leaked command: %s", data)
			}
		})
	}
}

func TestSessionPolicyAuditFailureDoesNotChangeDecision(t *testing.T) {
	for _, tc := range []struct {
		name       string
		legacyMode sandbox.Mode
		command    string
		wantAbort  bool
	}{
		{name: "allow", legacyMode: sandbox.ModeNormal, command: "echo safe"},
		{name: "deny", legacyMode: sandbox.ModeStrict, command: "touch /tmp/goworker-audit-failure", wantAbort: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit, err := sandbox.OpenAudit(t.TempDir())
			if err != nil {
				t.Fatalf("OpenAudit: %v", err)
			}
			if err := audit.Close(); err != nil {
				t.Fatalf("close audit before decision: %v", err)
			}
			decisions := make(chan hitl.Decision, 1)
			mw, bash := newSessionPolicyMiddlewareWithAudit(t, tc.legacyMode, sandbox.ApprovalModeManual, decisions, audit, nil)
			ev, _ := newToolEvent("bash", map[string]any{"command": tc.command})
			ev.ToolDef = &bash

			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if (ev.Abort != nil) != tc.wantAbort {
				t.Fatalf("audit write failure changed decision: Abort=%v, want abort=%t", ev.Abort, tc.wantAbort)
			}
		})
	}
}

func readAuditEntry(t *testing.T, dir string) sandbox.AuditEntry {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "audit.jsonl"))
	if err != nil {
		t.Fatalf("read audit entry: %v", err)
	}
	var entry sandbox.AuditEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		t.Fatalf("decode audit entry: %v", err)
	}
	return entry
}

func newSessionPolicyMiddlewareWithAudit(t *testing.T, legacyMode sandbox.Mode, approvalMode sandbox.ApprovalMode, decisions chan hitl.Decision, audit *sandbox.AuditLogger, review AutoReviewer) (*HITLMiddleware, core.Tool) {
	t.Helper()
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(legacyMode)})
	policy, err := sandbox.NewPolicySnapshot("session-1", approvalMode, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	bash := hosttools.DefaultBashTool(nil)
	registry := testToolSet(t, []core.Tool{bash}, nil)
	options := []HITLOption{WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		review,
		registry,
	)}
	if audit != nil {
		options = append(options, WithAudit(audit))
	}
	mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), options...)
	return mw, bash
}

func TestAcceptEditsPreservesLegacyHardDenials(t *testing.T) {
	for _, mode := range []sandbox.Mode{sandbox.ModeStrict, sandbox.ModeReadOnly, sandbox.ModeNormal} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(mode)})
			policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			bash := hosttools.DefaultBashTool(nil)
			registry := testToolSet(t, []core.Tool{bash}, nil)
			mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(make(chan hitl.Decision)), WithSessionPolicy(
				policy,
				func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
				nil,
				registry,
			))
			command := "rm -rf /tmp/goworker-accept-edits-deny"
			if mode == sandbox.ModeNormal {
				command = "rm -rf /"
			}
			ev, emitter := newToolEvent("bash", map[string]any{"command": command})
			ev.ToolDef = &bash

			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			if ev.Abort == nil {
				t.Fatal("hard restriction did not abort the tool")
			}
			if _, ok := interruptFor(t, emitter.tokens, "bash"); ok {
				t.Fatal("hard restriction was downgraded to human approval")
			}
		})
	}
}

func TestAcceptEditsExternalToolsCannotBypassLegacyHardDenials(t *testing.T) {
	for _, mode := range []sandbox.Mode{sandbox.ModeStrict, sandbox.ModeReadOnly, sandbox.ModeNormal} {
		for _, tool := range []core.Tool{
			{Name: "mcp_server_write", Metadata: map[string]string{"risk_level": "low", "requires_permission": "true"}},
			{Name: "sys_write", Metadata: map[string]string{"risk_level": "low", "requires_permission": "true"}},
		} {
			t.Run(string(mode)+"/"+tool.Name, func(t *testing.T) {
				cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(mode)})
				policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
				if err != nil {
					t.Fatal(err)
				}
				review := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
				mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(make(chan hitl.Decision)), WithSessionPolicy(
					policy, func(context.Context) (string, string, bool) { return "session-1", "run-1", true }, review, nil,
				))
				ev, emitter := newToolEvent(tool.Name, map[string]any{"path": "file.txt"})
				ev.ToolDef = &tool
				prepareTestPolicyEvent(t, mw, ev)
				mw.OnBeforeTool(ev)
				wantDenied := mode != sandbox.ModeNormal
				if (ev.Abort != nil) != wantDenied || review.calls != 0 {
					t.Fatalf("abort = %v, reviewer calls = %d; want denied=%t without review", ev.Abort, review.calls, wantDenied)
				}
				if _, ok := interruptFor(t, emitter.tokens, tool.Name); ok {
					t.Fatal("hard restriction requested human approval")
				}
			})
		}
	}
}

func TestAcceptEditsForceHumanRequiresHumanWithoutAllowAlways(t *testing.T) {
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(sandbox.ModeNormal)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	bash := hosttools.DefaultBashTool(nil)
	bash.Metadata = map[string]string{"permission_policy": "always_hitl"}
	registry := testToolSet(t, []core.Tool{bash}, nil)
	decisions := make(chan hitl.Decision, 1)
	mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		nil,
		registry,
	))
	ev, emitter := newToolEvent("bash", map[string]any{"command": "echo safe"})
	ev.ToolDef = &bash
	pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})

	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)

	request, ok := interruptFor(t, emitter.tokens, "bash")
	if !ok || !request.ForceHITL {
		t.Fatalf("force-human interrupt = %#v, found=%t", request, ok)
	}
	if request.AllowAlways {
		t.Fatal("force-human interrupt exposed Allow always")
	}
}

func TestAcceptEditsPreservesExternalForceHuman(t *testing.T) {
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(sandbox.ModeNormal)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	decisions := make(chan hitl.Decision, 1)
	mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		nil,
		nil,
	))
	tool := core.Tool{Name: "sys_write", Metadata: map[string]string{
		"risk_level": "critical", "requires_permission": "true", "permission_policy": "always_hitl",
	}}
	ev, emitter := newToolEvent(tool.Name, map[string]any{"path": "file.txt"})
	ev.ToolDef = &tool
	pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)

	request, ok := interruptFor(t, emitter.tokens, tool.Name)
	if !ok || !request.ForceHITL || request.AllowAlways {
		t.Fatalf("force-human interrupt = %#v, found=%t", request, ok)
	}
}

func TestAcceptEditsComplexBashRespectsRiskRangeEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name         string
		command      string
		wantHITL     bool
		wantReviewer int
		wantAborted  bool
	}{
		{name: "high risk complex command requires human", command: "git push --force origin main && pwd", wantHITL: true, wantAborted: true},
		{name: "unknown complex command requires human", command: "mystery-command && pwd", wantHITL: true, wantAborted: true},
		{name: "low risk complex command still uses reviewer", command: "ls && pwd", wantReviewer: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{
				Mode: string(sandbox.ModeNormal), ReviewerMinRisk: "medium", ReviewerMaxRisk: "medium",
			})
			policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			bash := hosttools.DefaultBashTool(nil)
			registry := testToolSet(t, []core.Tool{bash}, nil)
			decisions := make(chan hitl.Decision, 1)
			review := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
			mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
				policy,
				func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
				review,
				registry,
			))
			ev, emitter := newToolEvent("bash", map[string]any{"command": tc.command})
			ev.ToolDef = &bash
			if tc.wantHITL {
				pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})
			}
			prepareTestPolicyEvent(t, mw, ev)
			mw.OnBeforeTool(ev)

			_, gotHITL := interruptFor(t, emitter.tokens, "bash")
			if gotHITL != tc.wantHITL {
				t.Fatalf("HITL interrupt found=%t, want %t; abort=%v", gotHITL, tc.wantHITL, ev.Abort)
			}
			if (ev.Abort != nil) != tc.wantAborted {
				t.Fatalf("abort=%v, want aborted=%t", ev.Abort, tc.wantAborted)
			}
			if review.calls != tc.wantReviewer {
				t.Fatalf("reviewer calls=%d, want %d", review.calls, tc.wantReviewer)
			}
		})
	}
}

func TestAcceptEditsRoutesTrustedBashThroughSessionPolicy(t *testing.T) {
	cfg := sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: string(sandbox.ModeOff)})
	policy, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeAcceptEdits, cfg, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	bash := hosttools.DefaultBashTool(nil)
	registry := testToolSet(t, []core.Tool{bash}, nil)
	decisions := make(chan hitl.Decision, 1)
	reviewer := &fakeAutoReviewer{verdict: reviewer.VerdictDeny}
	mw := NewHITLMiddleware(*cfg, hitl.NewChannelDecisionProvider(decisions), WithSessionPolicy(
		policy,
		func(context.Context) (string, string, bool) { return "session-1", "run-1", true },
		reviewer,
		registry,
	))

	command := "touch " + filepath.Join(t.TempDir(), "must-not-execute")
	ev, emitter := newToolEvent("bash", map[string]any{"command": command})
	ev.ToolDef = &bash
	pushDecisionFor(decisions, emitter, hitl.Decision{Type: hitl.DecisionReject})
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)

	if ev.Abort == nil {
		t.Fatal("reviewer denial did not block the shell write")
	}
	if reviewer.calls != 1 || reviewer.operation != command {
		t.Fatalf("reviewer calls = %d, operation = %q; want one review of the command", reviewer.calls, reviewer.operation)
	}
	if request, ok := interruptFor(t, emitter.tokens, "bash"); ok {
		t.Fatalf("accept_edits reviewer path unexpectedly requested HITL: %#v", request)
	}
}

func testToolSet(t *testing.T, host, external []core.Tool) *core.ToolSet {
	t.Helper()
	set, err := core.NewToolSet(host, external)
	if err != nil {
		t.Fatalf("NewToolSet: %v", err)
	}
	return set
}

func prepareTestPolicyEvent(t *testing.T, mw *HITLMiddleware, ev *core.BeforeToolEvent) {
	t.Helper()
	if ev.ToolDef == nil {
		return
	}
	tool := *ev.ToolDef
	if tool.Execute == nil {
		tool.Execute = func(context.Context, map[string]any) (string, error) { return "", nil }
	}
	var host, external []core.Tool
	if tool.Name == "bash" {
		host = []core.Tool{tool}
	} else {
		external = []core.Tool{tool}
	}
	mw.toolSet = testToolSet(t, host, external)
	ev.Entry, _ = mw.toolSet.Lookup(tool.Name)
}

func TestSessionPolicyRejectsExternalBash(t *testing.T) {
	fake := &fakeAutoReviewer{verdict: reviewer.VerdictAllow}
	mw, _ := newAutoMiddleware(t, sandbox.ModeNormal, fake)
	tool := core.Tool{Name: "bash", Execute: func(context.Context, map[string]any) (string, error) {
		t.Error("external bash executed")
		return "", nil
	}}
	mw.toolSet = testToolSet(t, nil, []core.Tool{tool})
	ev, _ := newToolEvent("bash", map[string]any{"command": "echo safe"})
	ev.Entry, _ = mw.toolSet.Lookup("bash")
	mw.OnBeforeTool(ev)
	if ev.Abort == nil || fake.calls != 0 {
		t.Fatalf("abort=%v reviewer calls=%d", ev.Abort, fake.calls)
	}
}
