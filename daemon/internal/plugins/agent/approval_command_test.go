package service

import (
	"context"
	"strings"
	"testing"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestApprovalCommandsDraftAndSession(t *testing.T) {
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := manager.Register(runtimeagent.NewSessionRuntime("one", runtimeagent.NewSession(runtimeagent.SessionDeps{SecurityStore: store}))); err != nil {
		t.Fatal(err)
	}
	p := &AgentPlugin{manager: manager}
	p.control = agentcontrol.NewService(manager, p, p)
	binding := &agentcontrol.SessionBinding{}
	var output strings.Builder
	ctx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(context.Background(), binding), "cli")
	invoke := func(mode session.ApprovalMode) error {
		return p.handleApprovalMode(model.NewContext(ctx, func(s string) { output.WriteString(s) }, nil, nil), mode)
	}
	if err := invoke(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	if binding.Get() != "" || binding.Draft().ApprovalMode != session.ApprovalModeAuto {
		t.Fatal("draft mode did not remain pending")
	}
	binding.Set("one")
	if err := invoke(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	if got := store.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("mode = %q", got)
	}
	p.AcquireControl("one", "other")
	if err := invoke(session.ApprovalModeManual); err == nil {
		t.Fatal("command stole another client's lease")
	}
	if got := store.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("mode changed: %q", got)
	}
	p.ReleaseControl("one", "other")
	if err := invoke(session.ApprovalModeManual); err != nil {
		t.Fatal(err)
	}
	if got := store.SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("mode = %q", got)
	}
}

func TestApprovalCommandsMemorySession(t *testing.T) {
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	sess := runtimeagent.NewSession(runtimeagent.SessionDeps{})
	if err := manager.Register(runtimeagent.NewSessionRuntime("memory", sess)); err != nil {
		t.Fatal(err)
	}
	p := &AgentPlugin{manager: manager}
	p.control = agentcontrol.NewService(manager, p, p)
	binding := &agentcontrol.SessionBinding{}
	binding.Set("memory")
	ctx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(context.Background(), binding), "cli")
	for _, mode := range []session.ApprovalMode{session.ApprovalModeAuto, session.ApprovalModeManual} {
		if err := p.handleApprovalMode(model.NewContext(ctx, func(string) {}, nil, nil), mode); err != nil {
			t.Fatalf("set %s: %v", mode, err)
		}
		if got := sess.SecurityState().ApprovalMode; got != mode {
			t.Fatalf("mode = %q, want %q", got, mode)
		}
	}
}

func TestApprovalCommandACPRequiresRealConnectionLease(t *testing.T) {
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := manager.Register(runtimeagent.NewSessionRuntime("one", runtimeagent.NewSession(runtimeagent.SessionDeps{SecurityStore: store}))); err != nil {
		t.Fatal(err)
	}
	p := &AgentPlugin{manager: manager}
	p.control = agentcontrol.NewService(manager, p, p)
	binding := &agentcontrol.SessionBinding{}
	binding.Set("one")
	base := agentcontrol.WithClientID(agentcontrol.WithBinding(context.Background(), binding), "request-local")
	ctx := agentcontrol.WithSecurityClientID(base, "real-connection")
	if got := agentcontrol.CLISecurityClientIDFromCtx(ctx); got != "" {
		t.Fatalf("ACP identity exposed to CLI security: %q", got)
	}
	invoke := func(mode session.ApprovalMode) error {
		return p.handleApprovalMode(model.NewContext(ctx, func(string) {}, nil, nil), mode)
	}
	if err := invoke(session.ApprovalModeAuto); err == nil {
		t.Fatal("uncontrolled ACP command succeeded")
	}
	p.AcquireControl("one", "request-local")
	if err := invoke(session.ApprovalModeAuto); err == nil {
		t.Fatal("request-local identity granted control")
	}
	p.AcquireControl("one", "real-connection")
	if err := invoke(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	if got := store.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("mode = %q", got)
	}
	p.AcquireControl("one", "other")
	if err := invoke(session.ApprovalModeManual); err == nil {
		t.Fatal("command stole control")
	}
	if got := store.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("mode = %q", got)
	}
}
