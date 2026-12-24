package acp

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	appconfig "github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	agentservice "github.com/tinguo/goworker/daemon/internal/plugins/agent"
)

func TestRegisteredLocalCommandsAreNotAdvertisedOverACP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	t.Setenv("GOWORKER_CONFIG_DIR", t.TempDir())
	cfg := appconfig.Default()
	cfg.Memory.Enabled = false
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	e := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := e.Register(agentservice.NewPlugin(cfg.ToRuntime(), runtimeconfig.Paths{ConfigDir: t.TempDir()})); err != nil {
		t.Fatalf("register agent: %v", err)
	}
	e.RegisterBuiltinCommands()
	t.Cleanup(e.StopAll)

	// TUI builds completion candidates from Engine.Commands; local commands
	// must remain registered and discoverable there, and in its /help.
	localCommands := []string{"/greeting", "/resume", "/cron", "/security"}
	for _, name := range localCommands {
		if !slices.ContainsFunc(e.Commands(), func(cmd model.Command) bool {
			return cmd.Name == name && cmd.LocalOnly
		}) {
			t.Fatalf("missing local command %s", name)
		}
	}
	localCtx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(ctx, &agentcontrol.SessionBinding{}), "tui")
	var localOut strings.Builder
	if err := e.Eval(model.NewContext(localCtx, func(out string) { localOut.WriteString(out) }, nil, nil), "/help"); err != nil {
		t.Fatal(err)
	}
	for _, name := range localCommands {
		if !strings.Contains(localOut.String(), name+"  —") {
			t.Fatalf("local help omitted %s: %s", name, localOut.String())
		}
	}
	localOut.Reset()
	if err := e.Eval(model.NewContext(localCtx, func(out string) { localOut.WriteString(out) }, nil, nil), "/greeting help"); err != nil || !strings.Contains(localOut.String(), "Usage:") {
		t.Fatalf("local greeting help: %s (%v)", localOut.String(), err)
	}

	// Exercise real ACP discovery over the same Engine registry, including
	// session/new push notifications (which arrive asynchronously).
	source, ok := e.Capability(model.SessionSourceCapability)
	if !ok {
		t.Fatal("missing session source")
	}
	serverEnd, clientEnd := net.Pipe()
	handler := NewFrontendHandlerFactory(e.Eval, e.Commands, source.(model.SessionSource), NewSessionGate())().(*FrontendHandler)
	server, err := aiacp.NewServer(serverEnd, handler, frontendSessionLifecycleOptions(handler)...)
	if err != nil {
		t.Fatal(err)
	}
	registerXGWMethods(server, handler)
	server.Start()
	t.Cleanup(func() { handler.Close(); _ = server.Close() })
	client, err := aiacp.NewClient("command-visibility", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	commandUpdates := make(chan protocol.SessionUpdate, 8)
	textUpdates := make(chan string, 128)
	client.SetCallbacks(aiacp.ClientCallbacks{OnUpdate: func(update protocol.SessionUpdate) {
		switch update.Update.SessionUpdate {
		case protocol.UpdateAvailableCommands:
			commandUpdates <- update
		case protocol.UpdateAgentMessageChunk:
			if update.Update.Content != nil {
				textUpdates <- update.Update.Content.Text
			}
		}
	}})
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var discovered XCommandsResult
	if err := client.Call(ctx, XMethodCommandsList, nil, &discovered); err != nil {
		t.Fatal(err)
	}

	names := func(commands []XCommand) []string {
		out := make([]string, 0, len(commands))
		for _, cmd := range commands {
			out = append(out, cmd.Name)
		}
		slices.Sort(out)
		return out
	}
	draftNames := names(discovered.Commands)
	for _, name := range localCommands {
		if slices.Contains(draftNames, strings.TrimPrefix(name, "/")) {
			t.Fatalf("ACP draft discovery leaked %s: %v", name, draftNames)
		}
	}
	for _, name := range []string{"agent", "help", "model", "llm"} {
		if !slices.Contains(draftNames, name) {
			t.Fatalf("public command or alias %s missing: %v", name, draftNames)
		}
	}

	sid, err := client.NewSession(ctx, cfg.Sandbox.AllowedWorkDir)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case update := <-commandUpdates:
		if update.SessionID != sid {
			t.Fatalf("commands update belongs to %s, want %s", update.SessionID, sid)
		}
		var pushed availableCommandsUpdate
		if err := json.Unmarshal(update.Update.Raw, &pushed); err != nil {
			t.Fatal(err)
		}
		if got := names(pushed.AvailableCommands); !slices.Equal(got, draftNames) {
			t.Fatalf("session discovery %v != draft discovery %v", got, draftNames)
		}
	case <-ctx.Done():
		t.Fatal("no available_commands_update", ctx.Err())
	}

	// A user may still type an unadvertised command manually; the original
	// context checks must reject it rather than opening access via ACP.
	if _, err := client.Prompt(ctx, sid, []protocol.ContentBlock{protocol.TextBlock("/greeting")}); err == nil || !strings.Contains(err.Error(), "local CLI context required") {
		t.Fatalf("direct ACP greeting command: %v", err)
	}
	if _, err := client.Prompt(ctx, sid, []protocol.ContentBlock{protocol.TextBlock("/help")}); err != nil {
		t.Fatal(err)
	}
	var remoteOut strings.Builder
	for fences := 0; fences < 2; {
		select {
		case text := <-textUpdates:
			remoteOut.WriteString(text)
			if text == commandFence+"\n" {
				fences++
			}
		case <-ctx.Done():
			t.Fatalf("incomplete remote help: %s (%v)", remoteOut.String(), ctx.Err())
		}
	}
	for _, name := range localCommands {
		if strings.Contains(remoteOut.String(), name+"  —") {
			t.Fatalf("remote help leaked %s: %s", name, remoteOut.String())
		}
	}
	if !strings.Contains(remoteOut.String(), "/model  —") {
		t.Fatalf("remote help omitted public command: %s", remoteOut.String())
	}
}
