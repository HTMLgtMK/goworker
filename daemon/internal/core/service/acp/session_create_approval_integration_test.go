package acp

import (
	"context"
	"encoding/json"
	"net"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	agentplugin "github.com/tinguo/goworker/daemon/internal/plugins/agent"
)

func TestSessionNewApprovalModeWire(t *testing.T) {
	for _, tc := range []struct{ defaultMode, override, want string }{
		{"manual", "auto", "auto"},
		{"auto", "manual", "manual"},
		{"auto", "", "auto"},
		{"manual", "accept_edits", "accept_edits"},
		{"accept_edits", "", "accept_edits"},
	} {
		t.Run(tc.defaultMode+"_"+tc.override, func(t *testing.T) {
			cfg := runtimeconfig.Default()
			cfg.Session.Enabled = true
			cfg.Session.Dir = t.TempDir()
			cfg.Session.DefaultApprovalMode = tc.defaultMode
			cfg.Memory.Enabled = false
			cfg.Sandbox.AllowedWorkDir = t.TempDir()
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
			server.Start()
			t.Cleanup(func() { h.Close(); _ = server.Close() })
			client, err := aiacp.NewClient("test", clientEnd, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			init, err := client.Initialize(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !init.AgentCapabilities.Has("x-goworker.session-create") {
				t.Fatal("missing session-create capability")
			}
			capability, _ := init.AgentCapabilities.Get("x-goworker.session-create")
			encoded, err := json.Marshal(capability)
			if err != nil || string(encoded) != `{"version":1}` {
				t.Fatalf("capability = %s, %v", encoded, err)
			}
			params := map[string]any{"cwd": cfg.Sandbox.AllowedWorkDir, "mcpServers": []any{}}
			if tc.override != "" {
				params["_meta"] = map[string]any{"x-goworker.session-create": map[string]any{"version": 1, "approvalMode": tc.override}}
			}
			var result struct {
				SessionID string `json:"sessionId"`
			}
			if err := client.Call(context.Background(), "session/new", params, &result); err != nil {
				t.Fatal(err)
			}
			rt := plugin.RouteSession(result.SessionID)
			if rt == nil || string(rt.Session().SecurityState().ApprovalMode) != tc.want {
				t.Fatalf("initial mode is wrong for %s", result.SessionID)
			}
			before := len(plugin.ListSessions())
			for _, invalid := range []any{nil, "auto", map[string]any{}, map[string]any{"version": 1, "approvalMode": ""}, map[string]any{"version": 1, "approvalMode": 1}, map[string]any{"version": 1, "approvalMode": "unknown"}, map[string]any{"version": 2, "approvalMode": "manual"}, map[string]any{"version": 1, "approvalMode": nil}} {
				params["_meta"] = map[string]any{"x-goworker.session-create": invalid}
				if err := client.Call(context.Background(), "session/new", params, &result); err == nil {
					t.Fatalf("accepted invalid extension: %#v", invalid)
				}
			}
			if after := len(plugin.ListSessions()); after != before {
				t.Fatalf("invalid requests created sessions: before %d, after %d", before, after)
			}
		})
	}
}
