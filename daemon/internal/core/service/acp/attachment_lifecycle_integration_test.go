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

func TestAttachRetainsRealSessionAfterCreatorDisconnects(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	plugin := agentplugin.NewPlugin(cfg, runtimeconfig.Paths{})
	hub := &model.Hub{
		Config: cfg, RegisterCommand: func(model.Command) error { return nil },
		SetFallbackHandler: func(func(*model.Context) error) {}, Tools: func() []model.Tool { return nil },
		RegisterCapability: func(string, any) error { return nil }, UnregisterCapability: func(string) {},
	}
	if err := plugin.Init(hub); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.Stop() })
	gate := NewSessionGate()
	newClient := func() (*aiacp.Client, *FrontendHandler) {
		serverEnd, clientEnd := net.Pipe()
		h := NewFrontendHandlerFactory(func(*model.Context, string) error { return nil }, nil, plugin, gate)().(*FrontendHandler)
		server, err := aiacp.NewServer(serverEnd, h, frontendSessionLifecycleOptions(h)...)
		if err != nil {
			t.Fatal(err)
		}
		registerXGWMethods(server, h)
		server.Start()
		t.Cleanup(func() { _ = server.Close() })
		client, err := aiacp.NewClient("attachment-test", clientEnd, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		if _, err := client.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		return client, h
	}
	a, handlerA := newClient()
	b, handlerB := newClient()
	sid, err := a.NewSession(context.Background(), cfg.Sandbox.AllowedWorkDir)
	if err != nil {
		t.Fatal(err)
	}
	var result json.RawMessage
	if err := b.Call(context.Background(), XMethodSessionAttach, XSessionAttachParams{SessionID: sid}, &result); err != nil {
		t.Fatal(err)
	}
	handlerA.Close()
	if plugin.RouteSession(sid) == nil {
		t.Fatal("attached session was retired when creator disconnected")
	}
	if err := b.Call(context.Background(), XMethodRunStart, XRunStartParams{SessionID: sid, Input: "hello", RequestID: "attached-only"}, &result); err != nil {
		t.Fatalf("start with only an attachment reference: %v", err)
	}
	waitFor(t, "attached run to finish", func() bool {
		rt := plugin.RouteSession(sid)
		return rt != nil && rt.Active() == nil
	})
	if _, err := b.SessionLoad(context.Background(), sid, cfg.Sandbox.AllowedWorkDir); err != nil {
		t.Fatalf("load attached session: %v", err)
	}
	if err := b.Call(context.Background(), XMethodSessionDetach, XSessionDetachParams{SessionID: sid}, &result); err != nil {
		t.Fatal(err)
	}
	if plugin.RouteSession(sid) == nil {
		t.Fatal("detach released the independent load reference")
	}
	if err := b.Call(context.Background(), XMethodRunStart, XRunStartParams{SessionID: sid, Input: "hello", RequestID: "after-disconnect"}, &result); err != nil {
		t.Fatalf("start after detach: %v", err)
	}

	c, handlerC := newClient()
	sid2, err := c.NewSession(context.Background(), cfg.Sandbox.AllowedWorkDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Call(context.Background(), XMethodSessionAttach, XSessionAttachParams{SessionID: sid2}, &result); err != nil {
		t.Fatal(err)
	}
	handlerC.Close()
	if plugin.RouteSession(sid2) == nil {
		t.Fatal("subscription did not retain second session")
	}
	if err := b.Call(context.Background(), XMethodSessionDetach, XSessionDetachParams{SessionID: sid2}, &result); err != nil {
		t.Fatal(err)
	}
	if plugin.RouteSession(sid2) != nil {
		t.Fatal("session retained after final reference detached")
	}

	d, handlerD := newClient()
	sid3, err := d.NewSession(context.Background(), cfg.Sandbox.AllowedWorkDir)
	if err != nil {
		t.Fatal(err)
	}
	handlerB.preCommitHook = handlerD.Close
	err = b.Call(context.Background(), XMethodSessionAttach, XSessionAttachParams{SessionID: sid3}, &result)
	handlerB.preCommitHook = nil
	if err == nil {
		t.Fatal("attach succeeded after session was retired before commit")
	}
	if plugin.RouteSession(sid3) != nil {
		t.Fatal("failed attach revived retired session")
	}

	e, handlerE := newClient()
	f, _ := newClient()
	sid4, err := e.NewSession(context.Background(), cfg.Sandbox.AllowedWorkDir)
	if err != nil {
		t.Fatal(err)
	}
	oldRuntime := plugin.RouteSession(sid4)
	var loadErr error
	handlerB.preCommitHook = func() {
		handlerE.Close()
		_, loadErr = f.SessionLoad(context.Background(), sid4, cfg.Sandbox.AllowedWorkDir)
	}
	err = b.Call(context.Background(), XMethodSessionAttach, XSessionAttachParams{SessionID: sid4}, &result)
	handlerB.preCommitHook = nil
	if loadErr != nil {
		t.Fatalf("reopen session during attach: %v", loadErr)
	}
	if current := plugin.RouteSession(sid4); current == nil || current == oldRuntime {
		t.Fatal("session was not reopened with a new runtime")
	}
	if err == nil {
		t.Fatal("attach succeeded with a subscription to a retired runtime")
	}
	if err := b.Call(context.Background(), XMethodSessionAttach, XSessionAttachParams{SessionID: sid4}, &result); err != nil {
		t.Fatalf("attach to reopened session: %v", err)
	}
}
