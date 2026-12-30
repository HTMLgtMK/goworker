package acp

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/greeting"
	agentplugin "github.com/tinguo/goworker/daemon/internal/plugins/agent"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestGreetingWireLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	captured := make(chan greeting.Context, 4)
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			core.ChatRequest
			ResponseFormat struct {
				Type string `json:"type"`
			} `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Stream || len(req.Tools) != 0 || len(req.Messages) != 2 || req.ResponseFormat.Type != "json_object" {
			t.Errorf("unexpected greeting request: %+v", req)
			return
		}
		var material greeting.Context
		if err := json.Unmarshal([]byte(req.Messages[1].Content), &material); err != nil {
			t.Error(err)
			return
		}
		captured <- material
		// A deterministic provider synthesizes different welcomes from the actual
		// wire context, not from caller test state or the draft ID.
		reply := fmt.Sprintf(`{"text":"Welcome %s","suggestions":["Continue"]}`, material.Profile)
		_ = json.NewEncoder(w).Encode(core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: reply}}}})
	}))
	defer llm.Close()
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = true
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	cfg.Memory.Dir = t.TempDir()
	parent := t.TempDir()
	cfg.Sandbox.AllowedWorkDir = filepath.Join(parent, "allowed")
	if err := os.Mkdir(cfg.Sandbox.AllowedWorkDir, 0700); err != nil {
		t.Fatal(err)
	}
	configDir := t.TempDir()
	write := func(path, text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	user := filepath.Join(configDir, "USER.md")
	globalAgent := filepath.Join(configDir, "AGENTS.md")
	projectAgent := filepath.Join(cfg.Sandbox.AllowedWorkDir, "AGENTS.md")
	write(user, "stale-profile")
	write(globalAgent, "stale-agent")
	write(projectAgent, "project-agent")
	mem, err := memory.NewClient(cfg.Memory.Dir, cfg.Memory.TaskKeep)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.AddFact(&memory.Fact{Content: "prefers Android", Topic: "preference"}); err != nil {
		t.Fatal(err)
	}
	for _, task := range []memory.Task{
		{Title: "other project", Cwd: t.TempDir(), Status: "open"},
		{Title: "global task", Status: "open"},
		{Title: "current project", Cwd: cfg.Sandbox.AllowedWorkDir, Status: "open"},
	} {
		if err := mem.UpsertTask(&task); err != nil {
			t.Fatal(err)
		}
	}
	if err := mem.Close(); err != nil {
		t.Fatal(err)
	}
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	provider.Endpoint = llm.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = provider
	plugin := agentplugin.NewPlugin(cfg, runtimeconfig.Paths{ConfigDir: configDir})
	hub := &model.Hub{Config: cfg, RegisterCommand: func(model.Command) error { return nil }, SetFallbackHandler: func(func(*model.Context) error) {}, Tools: func() []model.Tool { return nil }, RegisterCapability: func(string, any) error { return nil }, UnregisterCapability: func(string) {}}
	if err := plugin.Init(hub); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.Stop() })
	// Simulate the mobile client editing files after the already-running Host
	// loaded its ordinary Session resource snapshot.
	write(user, "GT")
	write(globalAgent, "fresh-global-agent")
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
	first := <-captured
	if first.Profile != "GT" || first.AgentInstructions != "fresh-global-agent\n\nproject-agent" ||
		strings.Join(first.Facts, "|") != "preference: prefers Android" ||
		strings.Join(first.OpenTasks, "|") != "current project|global task" {
		t.Fatalf("incorrect personalized context on real provider request: %+v", first)
	}
	if len(plugin.ListSessions()) != count {
		t.Fatal("generation created session")
	}
	var again xgw.XGreetingGenerateResult
	if err := client.Call(ctx, xgw.MethodGreetingGenerate, params, &again); err != nil || again.GreetingID != draft.GreetingID {
		t.Fatalf("draft retry = %+v, %v", again, err)
	}
	select {
	case unexpected := <-captured:
		t.Fatalf("same draft was regenerated: %+v", unexpected)
	default:
	}
	write(user, "GT-new")
	write(globalAgent, "new-global-agent")
	var fresh xgw.XGreetingGenerateResult
	newDraft := xgw.XGreetingGenerateParams{DraftID: "draft-2", Locale: "en", Timezone: "Asia/Shanghai"}
	if err := client.Call(ctx, xgw.MethodGreetingGenerate, newDraft, &fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.GreetingID == draft.GreetingID || fresh.Greeting.Text != "Welcome GT-new" || fresh.Greeting.Source != "llm_greeting_api" {
		t.Fatalf("new draft did not receive fresh context: %+v", fresh)
	}
	second := <-captured
	if second.Profile != "GT-new" || second.AgentInstructions != "new-global-agent" ||
		strings.Join(second.OpenTasks, "|") != "global task" || strings.Join(second.Facts, "|") != "preference: prefers Android" {
		t.Fatalf("new unscoped draft material: %+v", second)
	}
	if len(plugin.ListSessions()) != count {
		t.Fatal("new draft generation created session")
	}
	// Every new draft must confine fresh project reads to the same sandbox
	// as cwd validation. Verify the actual provider input, not only a helper.
	outside := filepath.Join(parent, "AGENTS.md")
	write(outside, "SYNTHETIC_OUTSIDE_MARKER")
	if err := os.Remove(projectAgent); err != nil {
		t.Fatal(err)
	}
	checkBoundary := func(id string) {
		t.Helper()
		request := params
		request.DraftID = id
		var got xgw.XGreetingGenerateResult
		if err := client.Call(ctx, xgw.MethodGreetingGenerate, request, &got); err != nil {
			t.Fatal(err)
		}
		if material := <-captured; material.AgentInstructions != "new-global-agent" {
			t.Fatalf("unexpected project context: %+v", material)
		}
	}
	checkBoundary("outside-parent")
	if err := os.Symlink(outside, projectAgent); err == nil {
		checkBoundary("outside-link")
		if err := os.Remove(projectAgent); err != nil {
			t.Fatal(err)
		}
	}
	// Restore ordinary project instructions for Session creation below.
	write(projectAgent, "project-agent")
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
