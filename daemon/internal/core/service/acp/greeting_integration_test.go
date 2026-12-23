package acp

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	agentplugin "github.com/tinguo/goworker/daemon/internal/plugins/agent"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestGreetingWireLifecycle(t *testing.T) {
	ctx := context.Background()
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req core.ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Stream || len(req.Tools) != 0 || len(req.Messages) != 2 {
			t.Errorf("unexpected greeting request: %+v", req)
		}
		_ = json.NewEncoder(w).Encode(core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: `{"text":"Welcome GT","suggestions":["Continue"]}`}}}})
	}))
	defer llm.Close()
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	provider.Endpoint = llm.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = provider
	plugin := agentplugin.NewPlugin(cfg, runtimeconfig.Paths{})
	hub := &model.Hub{Config: cfg, RegisterCommand: func(model.Command) error { return nil }, SetFallbackHandler: func(func(*model.Context) error) {}, Tools: func() []model.Tool { return nil }, RegisterCapability: func(string, any) error { return nil }, UnregisterCapability: func(string) {}}
	if err := plugin.Init(hub); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.Stop() })
	serverEnd, clientEnd := net.Pipe()
	h := NewFrontendHandlerFactory(nil, nil, plugin, NewSessionGate())().(*FrontendHandler)
	server, err := aiacp.NewServer(serverEnd, h, frontendSessionLifecycleOptions(h)...)
	if err != nil {
		t.Fatal(err)
	}
	registerXGWMethods(server, h)
	server.Start()
	t.Cleanup(func() { h.Close(); _ = server.Close() })
	client, err := aiacp.NewClient("test", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var caps struct {
		Methods []string `json:"methods"`
	}
	if err := client.Call(ctx, xgw.MethodCapabilities, map[string]any{}, &caps); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(caps.Methods, xgw.MethodGreetingGenerate) || !slices.Contains(caps.Methods, xgw.MethodSessionGreetingGet) {
		t.Fatalf("missing greeting capability: %+v", caps)
	}
	count := len(plugin.ListSessions())
	var draft xgw.XGreetingGenerateResult
	params := xgw.XGreetingGenerateParams{DraftID: "draft-1", CWD: cfg.Sandbox.AllowedWorkDir, Locale: "en", Timezone: "Asia/Shanghai"}
	if err := client.Call(ctx, xgw.MethodGreetingGenerate, params, &draft); err != nil {
		t.Fatal(err)
	}
	if draft.Greeting.Text != "Welcome GT" || draft.Greeting.Source != "llm_greeting_api" {
		t.Fatalf("draft: %+v", draft)
	}
	if len(plugin.ListSessions()) != count {
		t.Fatal("generation created session")
	}
	var again xgw.XGreetingGenerateResult
	if err := client.Call(ctx, xgw.MethodGreetingGenerate, params, &again); err != nil || again.GreetingID != draft.GreetingID {
		t.Fatalf("draft retry = %+v, %v", again, err)
	}
	var created struct {
		SessionID string `json:"sessionId"`
	}
	createParams := map[string]any{"cwd": params.CWD, "mcpServers": []any{}, "_meta": map[string]any{xgw.SessionGreetingKey: xgw.XSessionGreetingOptions{Version: 1, GreetingID: draft.GreetingID}}}
	if err := client.Call(ctx, "session/new", createParams, &created); err != nil {
		t.Fatal(err)
	}
	var got xgw.XSessionGreetingGetResult
	if err := client.Call(ctx, xgw.MethodSessionGreetingGet, xgw.XSessionGreetingGetParams{SessionID: created.SessionID}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting == nil || got.Greeting.Text != draft.Greeting.Text {
		t.Fatalf("persisted: %+v", got)
	}
	if messages, err := plugin.SessionHistory(created.SessionID); err != nil || len(messages) != 0 {
		t.Fatalf("greeting appears in session history: %+v %v", messages, err)
	}
	// A legacy client or an expired credential starts a normal conversation.
	delete(createParams, "_meta")
	if err := client.Call(ctx, "session/new", createParams, &created); err != nil {
		t.Fatal(err)
	}
	got = xgw.XSessionGreetingGetResult{}
	if err := client.Call(ctx, xgw.MethodSessionGreetingGet, xgw.XSessionGreetingGetParams{SessionID: created.SessionID}, &got); err != nil || got.Greeting != nil {
		t.Fatalf("legacy greeting: %+v %v", got, err)
	}
}
