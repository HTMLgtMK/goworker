package service

import (
	"context"
	"fmt"
	"strings"
	"testing"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestSecurityCommandSessionRules(t *testing.T) {
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	for _, id := range []string{"one", "two"} {
		store, err := session.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := manager.Register(runtimeagent.NewSessionRuntime(id, runtimeagent.NewSession(runtimeagent.SessionDeps{SecurityStore: store}))); err != nil {
			t.Fatal(err)
		}
	}
	p := &AgentPlugin{manager: manager, cfg: &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{AllowRules: []sandbox.AllowRuleConfig{{Match: "git status", MaxRisk: "low", Effects: []string{"file_read"}}}}}}
	p.control = agentcontrol.NewService(manager, p, p)
	binding := &agentcontrol.SessionBinding{}
	binding.Set("one")
	var output strings.Builder
	invoke := func(id string, args ...string) error {
		ctx := agentcontrol.WithBinding(context.Background(), binding)
		ctx = agentcontrol.WithCLISecurityClientID(ctx, id)
		return p.handleSecurity(model.NewContext(ctx, func(s string) { output.WriteString(s) }, nil, args))
	}
	if err := invoke("cli", "status"); err != nil {
		t.Fatal(err)
	}
	if err := invoke("cli", "take-control"); err != nil {
		t.Fatal(err)
	}
	if err := invoke("cli", "status"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "manual") || !strings.Contains(output.String(), "one") {
		t.Fatalf("status output: %s", output.String())
	}
	if err := invoke("cli", "mode", "auto", "0"); err != nil {
		t.Fatal(err)
	}
	if err := invoke("cli", "mode", "manual", "0"); err == nil {
		t.Fatal("stale revision succeeded")
	}
	if err := invoke("cli", "mode", "accept_edits", "1"); err != nil {
		t.Fatalf("accept_edits mode update: %v", err)
	}
	state, err := p.GetSecurityState("one", "cli")
	if err != nil || state.ApprovalMode != session.ApprovalModeAcceptEdits || state.Revision != 2 {
		t.Fatalf("accept_edits state = %+v, err = %v", state, err)
	}
	if err := invoke("cli", "legacy"); err != nil {
		t.Fatal(err)
	}
	candidates, err := p.PreviewLegacyRules("one", "cli")
	if err != nil || len(candidates) != 1 {
		t.Fatalf("candidates = %+v, err = %v", candidates, err)
	}
	if !strings.Contains(output.String(), candidates[0].ID) {
		t.Fatalf("preview omitted candidate: %s", output.String())
	}
	if err := invoke("cli", "import", "2", candidates[0].ID); err != nil {
		t.Fatal(err)
	}
	state, err = p.GetSecurityState("one", "cli")
	if err != nil || len(state.Rules) != 1 {
		t.Fatalf("state = %+v, err = %v", state, err)
	}
	if err := invoke("cli", "rules"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), state.Rules[0].ID) {
		t.Fatalf("rules omitted ID: %s", output.String())
	}
	if err := invoke("cli", "revoke", state.Rules[0].ID, fmt.Sprint(state.Revision)); err != nil {
		t.Fatal(err)
	}
	binding.Set("two")
	if err := invoke("cli", "status"); err != nil {
		t.Fatal(err)
	}
	if err := invoke("cli", "take-control"); err != nil {
		t.Fatal(err)
	}
	state, err = p.GetSecurityState("two", "cli")
	if err != nil || state.ApprovalMode != session.ApprovalModeManual || len(state.Rules) != 0 {
		t.Fatalf("other session state = %+v, err = %v", state, err)
	}
	if err := invoke("cli", "release"); err != nil {
		t.Fatal(err)
	}
	if err := invoke("cli", "status"); err != nil {
		t.Fatalf("release must not prevent subsequent operations: %v", err)
	}
	for _, args := range [][]string{{"mode"}, {"mode", "auto", "bad"}, {"import", "0"}, {"revoke", "x"}, {"status", "extra"}, {"unknown"}} {
		if err := invoke("cli", args...); err == nil {
			t.Errorf("invalid args %v succeeded", args)
		}
	}
	binding.Set("")
	if err := invoke("cli", "mode", "accept_edits"); err != nil {
		t.Fatalf("select draft approval mode: %v", err)
	}
	if binding.Draft().ApprovalMode != session.ApprovalModeAcceptEdits {
		t.Fatalf("draft mode = %q", binding.Draft().ApprovalMode)
	}
	if err := invoke("cli", "take-control"); err == nil {
		t.Fatal("draft acquired control")
	}
	binding.Set("one")
	if err := invoke("", "take-control"); err == nil {
		t.Fatal("missing CLI identity acquired control")
	}
}
