package acpworker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	runtimesession "github.com/tinguo/goworker/ai-runtime/session"
)

// cannedProvider 返回固定回复的 LLM provider，用于无 LLM 端点的 worker 测试。
type cannedProvider struct {
	mu    sync.Mutex
	calls int
}

func (p *cannedProvider) Name() string  { return "canned" }
func (p *cannedProvider) Model() string { return "mock" }
func (p *cannedProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return &core.ChatResponse{Choices: []core.ResponseChoice{{
		Message: core.Message{Role: "assistant", Content: "worker reply"},
	}}}, nil
}
func (p *cannedProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errNotStreamed{}
}

type errNotStreamed struct{}

func (errNotStreamed) Error() string { return "not implemented" }

// deadLLMConfig 返回端点必然拒绝连接的 LLM 配置。测试要的是「provider 出错」
// 这个结果，不能依赖「默认端点恰好不可达」——localhost:8000 被本机其它进程
// 占用时 DefaultLLM() 的假设就破产了（accept 慢响应/5xx 重试都会拖过测试窗口）。
// 127.0.0.1:1 在所有平台即时 ECONNREFUSED。
func deadLLMConfig() runtimeconfig.LLMConfig {
	cfg := runtimeconfig.DefaultLLM()
	for name, p := range cfg.Providers {
		p.Endpoint = "http://127.0.0.1:1"
		cfg.Providers[name] = p
	}
	return cfg
}

func TestACPWorker_ServesSessionOverACP(t *testing.T) {
	clientEnd, agentEnd := net.Pipe()

	runtimeCfg := &runtimeconfig.Config{
		Dispatch: runtimeconfig.DispatchConfig{},
		LLM:      deadLLMConfig(),
	}
	server := ServeACPWorker(agentEnd, ACPWorkerDeps{Config: runtimeCfg})
	t.Cleanup(func() { _ = server.Close() })

	// fake ACP client
	conn := protocol.NewConn(clientEnd)
	var mu sync.Mutex
	var chunks []string
	updates := make(chan struct{}, 1)
	conn.HandleNotification(protocol.MethodSessionUpdate, func(params json.RawMessage) {
		var u protocol.SessionUpdate
		if err := json.Unmarshal(params, &u); err != nil {
			return
		}
		if u.Update.Content != nil && strings.Contains(u.Update.Content.Text, "agent error") {
			mu.Lock()
			chunks = append(chunks, u.Update.Content.Text)
			mu.Unlock()
			select {
			case updates <- struct{}{}:
			default:
			}
		}
	})
	go func() { _ = conn.Serve() }()
	t.Cleanup(func() { _ = conn.Close() })

	var initResp protocol.InitializeResponse
	if err := conn.Call(context.Background(), protocol.MethodInitialize,
		protocol.InitializeRequest{ProtocolVersion: protocol.Version}, &initResp); err != nil {
		t.Fatalf("initialize: %v", err)
	}

	var newResp protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/tmp"}, &newResp); err != nil {
		t.Fatalf("session/new: %v", err)
	}

	// 默认 LLM 端点不可达 → Session.Run 的错误经 cb.Write 回流为
	// agent_message_chunk（worker 协议行为验证点：错误不吞、不崩连接）
	var promptResp protocol.PromptResponse
	err := conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: newResp.SessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("hello")},
	}, &promptResp)
	if err != nil {
		t.Fatalf("session/prompt: %v", err)
	}
	if promptResp.StopReason != protocol.StopEndTurn {
		t.Errorf("stopReason = %q", promptResp.StopReason)
	}
	select {
	case <-updates:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for provider error update")
	}

	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(chunks, "")
	if !strings.Contains(joined, "agent error") {
		t.Errorf("chunks = %v, want provider error surfaced to client", chunks)
	}
}

// TestACPWorker_UnknownSession 测试未开 session 直接 prompt 的错误回传。
func TestACPWorker_UnknownSession(t *testing.T) {
	clientEnd, agentEnd := net.Pipe()
	server := ServeACPWorker(agentEnd, ACPWorkerDeps{Config: &runtimeconfig.Config{LLM: deadLLMConfig()}})
	t.Cleanup(func() { _ = server.Close() })

	conn := protocol.NewConn(clientEnd)
	go func() { _ = conn.Serve() }()
	t.Cleanup(func() { _ = conn.Close() })

	err := conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: "sess_missing",
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("hi")},
	}, nil)
	var rpcErr protocol.RPCError
	if err == nil || !strings.Contains(err.Error(), "unknown session") {
		t.Fatalf("err = %v, want unknown session RPC error", err)
	}
	if !errorsAsRPC(err, &rpcErr) {
		t.Fatalf("err = %v, want *RPCError", err)
	}
}

func errorsAsRPC(err error, target *protocol.RPCError) bool {
	if e, ok := err.(*protocol.RPCError); ok {
		*target = *e
		return true
	}
	return false
}

func TestTokenToUpdate_PreservesToolCallCorrelation(t *testing.T) {
	call := TokenToUpdate(core.Token{
		Type:    core.TokenTypeToolCall,
		Content: "bash(\"echo ok\")",
		ToolCall: core.ToolCall{
			ID:       "call_1",
			Function: core.ToolCallFunction{Name: "bash", Arguments: `{"command":"echo ok"}`},
		},
	})
	result := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolResult, Content: "ok", ToolCallID: "call_1",
	})

	callFields := decodeUpdateFields(t, call)
	resultFields := decodeUpdateFields(t, result)
	if callFields["toolCallId"] != "call_1" {
		t.Errorf("tool call ID = %v, want call_1", callFields["toolCallId"])
	}
	if resultFields["toolCallId"] != callFields["toolCallId"] {
		t.Errorf("tool result ID = %v, want %v", resultFields["toolCallId"], callFields["toolCallId"])
	}
}

func TestTokenToUpdate_ToolCallFields(t *testing.T) {
	call := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolCall,
		ToolCall: core.ToolCall{
			ID:       "call_poi",
			Function: core.ToolCallFunction{Name: "sys_search_poi", Arguments: `{"keyword":"咖啡"}`},
		},
	})
	fields := decodeUpdateFields(t, call)
	if fields["sessionUpdate"] != protocol.UpdateToolCall {
		t.Errorf("sessionUpdate = %v, want %s", fields["sessionUpdate"], protocol.UpdateToolCall)
	}
	if fields["toolCallId"] != "call_poi" {
		t.Errorf("toolCallId = %v, want call_poi", fields["toolCallId"])
	}
	if fields["title"] != "sys_search_poi" {
		t.Errorf("title = %v, want bare tool name sys_search_poi", fields["title"])
	}
	if fields["status"] != "in_progress" {
		t.Errorf("status = %v, want in_progress", fields["status"])
	}
	input, ok := fields["rawInput"].(map[string]any)
	if !ok || input["keyword"] != "咖啡" {
		t.Errorf("rawInput = %v, want object {keyword: 咖啡}", fields["rawInput"])
	}

	result := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolResult, Content: `{"reference":"poi-1"}`, ToolCallID: "call_poi",
	})
	resultFields := decodeUpdateFields(t, result)
	if resultFields["sessionUpdate"] != protocol.UpdateToolCallUpdate {
		t.Errorf("sessionUpdate = %v, want %s", resultFields["sessionUpdate"], protocol.UpdateToolCallUpdate)
	}
	if _, has := resultFields["title"]; has {
		t.Errorf("tool result carries title %v, want none", resultFields["title"])
	}
	if resultFields["rawOutput"] != `{"reference":"poi-1"}` {
		t.Errorf("rawOutput = %v, want raw result text", resultFields["rawOutput"])
	}
	if resultFields["status"] != "completed" {
		t.Errorf("status = %v, want completed", resultFields["status"])
	}
}

func TestTokenToUpdate_RawInputFallbacks(t *testing.T) {
	cases := []struct {
		name string
		args string
		want any
	}{
		{"json object", `{"path":"a.go"}`, map[string]any{"path": "a.go"}},
		{"invalid json", "not-json", "not-json"},
		{"json scalar", "42", "42"},
		{"empty", "  ", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fields := decodeUpdateFields(t, TokenToUpdate(core.Token{
				Type: core.TokenTypeToolCall,
				ToolCall: core.ToolCall{
					ID:       "call_1",
					Function: core.ToolCallFunction{Name: "tool", Arguments: tc.args},
				},
			}))
			got, has := fields["rawInput"]
			if tc.want == nil {
				if has {
					t.Fatalf("rawInput = %v, want omitted", got)
				}
				return
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("rawInput = %v, want %v", got, tc.want)
			}
		})
	}
}

func decodeUpdateFields(t *testing.T, body protocol.SessionUpdateBody) map[string]any {
	t.Helper()
	if len(body.Raw) == 0 {
		t.Fatalf("update body has no Raw payload: %+v", body)
	}
	var fields map[string]any
	if err := json.Unmarshal(body.Raw, &fields); err != nil {
		t.Fatalf("unmarshal update raw: %v", err)
	}
	return fields
}

func TestACPWorker_SessionSecurityStoreFactoryPersistsScopedRules(t *testing.T) {
	store, err := runtimesession.Open(t.TempDir())
	if err != nil {
		t.Fatalf("session.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	var gotSessionID string
	worker := &acpWorker{
		deps: ACPWorkerDeps{SecurityStoreForSession: func(sessionID string) runtimeagent.SecurityStateStore {
			gotSessionID = sessionID
			return store
		}},
		sessions: make(map[string]*runtimeagent.Session),
	}
	worker.SetSession("acp-session-1", t.TempDir())

	rule := runtimesession.ScopedRule{
		ID: "rule-1", ToolID: "bash",
		Scope: json.RawMessage(`{"kind":"command_tokens","tokens":["echo","ok"]}`),
		Risk:  "low", Effects: []string{"file_read"},
	}
	if err := worker.sessions["acp-session-1"].AddScopedRule(rule); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	state := store.SecurityState()
	if gotSessionID != "acp-session-1" {
		t.Fatalf("security store requested for session %q, want acp-session-1", gotSessionID)
	}
	if len(state.Rules) != 1 || state.Rules[0].ID != rule.ID {
		t.Fatalf("persisted security state = %+v, want scoped rule %q", state, rule.ID)
	}
}

func TestACPWorker_DefaultApprovalMode(t *testing.T) {
	for _, tc := range []struct {
		configured string
		want       runtimesession.ApprovalMode
	}{
		{"", runtimesession.ApprovalModeManual},
		{"manual", runtimesession.ApprovalModeManual},
		{"auto", runtimesession.ApprovalModeAuto},
		{"accept_edits", runtimesession.ApprovalModeAcceptEdits},
	} {
		t.Run(tc.configured, func(t *testing.T) {
			cfg := runtimeconfig.Default()
			cfg.Session.DefaultApprovalMode = tc.configured
			worker := &acpWorker{deps: ACPWorkerDeps{Config: cfg}, sessions: make(map[string]*runtimeagent.Session)}
			worker.SetSession("session", t.TempDir())
			if got := worker.sessions["session"].SecurityState().ApprovalMode; got != tc.want {
				t.Fatalf("mode = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestACPWorker_StoredApprovalModeOverridesDefault(t *testing.T) {
	store, err := runtimesession.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := runtimeconfig.Default()
	cfg.Session.DefaultApprovalMode = "auto"
	worker := &acpWorker{deps: ACPWorkerDeps{Config: cfg, SecurityStoreForSession: func(string) runtimeagent.SecurityStateStore { return store }}, sessions: make(map[string]*runtimeagent.Session)}
	worker.SetSession("session", t.TempDir())
	if got := worker.sessions["session"].SecurityState().ApprovalMode; got != runtimesession.ApprovalModeManual {
		t.Fatalf("stored mode = %q, want manual", got)
	}
}

func TestACPWorker_WithoutSecurityStoreDoesNotPersistAllowAlways(t *testing.T) {
	runtimeCfg := &runtimeconfig.Config{}
	worker := &acpWorker{
		deps:     ACPWorkerDeps{Config: runtimeCfg},
		sessions: make(map[string]*runtimeagent.Session),
	}
	worker.SetSession("acp-session-1", t.TempDir())

	err := worker.sessions["acp-session-1"].AddScopedRule(runtimesession.ScopedRule{
		ID: "rule-1", ToolID: "bash",
		Scope: json.RawMessage(`{"kind":"command_tokens","tokens":["echo","ok"]}`),
		Risk:  "low", Effects: []string{"file_read"},
	})
	if !errors.Is(err, runtimeagent.ErrSecurityPersistenceUnavailable) {
		t.Fatalf("AddScopedRule error = %v, want persistence unavailable", err)
	}
	if len(runtimeCfg.Sandbox.AllowRules) != 0 || len(runtimeCfg.Sandbox.ToolAllowRules) != 0 {
		t.Fatalf("worker wrote process-local config instead of session storage: %+v", runtimeCfg.Sandbox)
	}
}

// Compile-time alignment: every user-visible core token maps to an ACP update.
func TestTokenToUpdate_Types(t *testing.T) {
	cases := map[string]string{
		core.TokenTypeText:       protocol.UpdateAgentMessageChunk,
		core.TokenTypeThinking:   protocol.UpdateAgentThoughtChunk,
		core.TokenTypeToolCall:   protocol.UpdateToolCall,
		core.TokenTypeToolResult: protocol.UpdateToolCallUpdate,
	}
	for tokenType, want := range cases {
		body := TokenToUpdate(core.Token{Type: tokenType, Content: "x"})
		got := body.SessionUpdate
		if len(body.Raw) > 0 {
			kind, _ := decodeUpdateFields(t, body)["sessionUpdate"].(string)
			got = kind
		}
		if got != want {
			t.Errorf("token type %s → %q, want %q", tokenType, got, want)
		}
	}
}
