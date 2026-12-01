package service

import (
	"reflect"
	"testing"
	"time"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestPreviewLegacyRulesIsStableReadOnlyAndFailClosed(t *testing.T) {
	cfg := &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{
		AllowRules: []sandbox.AllowRuleConfig{{
			Match: "git status", MaxRisk: "medium", Effects: []string{"file_read", "network"}, Desc: "inspect repo",
		}, {
			Match: "sh -c 'rm -rf /'", MaxRisk: "high", Effects: []string{"destructive"},
		}, {
			Match: "", MaxRisk: "bogus", Effects: []string{"unknown"},
		}},
		ToolAllowRules: []sandbox.ToolAllowRuleConfig{{Key: "workspace.write", MaxRisk: "low", Desc: "client declaration"}},
	}}

	got := previewLegacyRules(cfg)
	if len(got) != 4 {
		t.Fatalf("preview returned %d candidates, want 4", len(got))
	}
	for i, candidate := range got {
		if candidate.ID == "" || candidate.Importable {
			t.Fatalf("candidate %d = %+v, want stable ID and import disabled", i, candidate)
		}
	}

	command := got[0]
	if command.Source != xgwprotocol.LegacyRuleSourceSandboxAllow || command.Risk != "medium" ||
		!reflect.DeepEqual(command.CommandPrefix, []string{"git", "status"}) ||
		!reflect.DeepEqual(command.Effects, []string{"file_read", "network"}) {
		t.Fatalf("command candidate lost legacy scope/risk/effects: %+v", command)
	}
	if command.ToolID != "" || command.Reason == "" {
		t.Fatalf("command rule claimed an unproven tool binding: %+v", command)
	}

	if got[1].Reason != "complex shell command scope cannot be imported" {
		t.Fatalf("shell command preview reason = %q", got[1].Reason)
	}

	tool := got[3]
	if tool.Source != xgwprotocol.LegacyRuleSourceSandboxToolAllow || tool.ToolID != "" || tool.Risk != "low" || tool.Reason == "" {
		t.Fatalf("tool candidate inferred a host tool identity: %+v", tool)
	}

	repeated := previewLegacyRules(cfg)
	if !reflect.DeepEqual(got, repeated) {
		t.Fatalf("preview IDs/results changed for unchanged config:\nfirst: %+v\nagain: %+v", got, repeated)
	}

	cfg.Sandbox.AllowRules[0].Match = "git log"
	changed := previewLegacyRules(cfg)
	if got[0].ID == changed[0].ID {
		t.Fatal("candidate ID did not change when its source rule changed")
	}
}

func TestPreviewLegacyRulesFencesTakeoverUntilConfigSnapshotCompletes(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	manager := runtimeagent.NewSessionManager()
	rt := runtimeagent.NewSessionRuntime("security-test-session", runtimeagent.NewSession(runtimeagent.SessionDeps{
		SecurityStore: previewSecurityStore{},
	}))
	if err := manager.Register(rt); err != nil {
		t.Fatalf("register test runtime: %v", err)
	}
	p := &AgentPlugin{hub: hub, cfg: cfg, manager: manager}
	p.control = agentcontrol.NewService(manager, p, p)
	sessionID := rt.ID
	const originalClient = "preview-client"
	const nextClient = "takeover-client"
	if p.control.AcquireControl(sessionID, originalClient) {
		t.Fatal("initial acquire unexpectedly took over a lease")
	}

	snapshotEntered := make(chan struct{})
	releaseSnapshot := make(chan struct{})
	hub.ConfigSnapshot = func() *runtimeconfig.Config {
		close(snapshotEntered)
		<-releaseSnapshot
		return cfg
	}

	previewDone := make(chan error, 1)
	go func() {
		_, err := p.PreviewLegacyRules(sessionID, originalClient)
		previewDone <- err
	}()
	select {
	case <-snapshotEntered:
	case <-time.After(time.Second):
		t.Fatal("preview did not reach its config snapshot")
	}

	takeoverStarted := make(chan struct{})
	takeoverDone := make(chan struct{})
	go func() {
		close(takeoverStarted)
		p.control.AcquireControl(sessionID, nextClient)
		close(takeoverDone)
	}()
	<-takeoverStarted
	select {
	case <-takeoverDone:
		t.Fatal("takeover completed while preview still held its lease")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseSnapshot)
	select {
	case err := <-previewDone:
		if err != nil {
			t.Fatalf("preview failed before takeover: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("preview did not complete after releasing the snapshot")
	}
	select {
	case <-takeoverDone:
	case <-time.After(time.Second):
		t.Fatal("takeover did not complete after preview released its lease")
	}
	if _, err := p.PreviewLegacyRules(sessionID, originalClient); err == nil {
		t.Fatal("preview succeeded for the former lease holder")
	}
}

func TestPreviewLegacyRulesReturnsDetachedCopies(t *testing.T) {
	cfg := &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{
		AllowRules: []sandbox.AllowRuleConfig{{Match: "cat README", MaxRisk: "low", Effects: []string{"file_read"}}},
	}}
	got := previewLegacyRules(cfg)
	got[0].CommandPrefix[0] = "mutated"
	got[0].Effects[0] = "mutated"
	got[0].Scope[0] = 'x'

	again := previewLegacyRules(cfg)
	if again[0].CommandPrefix[0] != "cat" || again[0].Effects[0] != "file_read" || again[0].Scope[0] == 'x' {
		t.Fatalf("preview exposed mutable source data: %+v", again[0])
	}
}

type previewSecurityStore struct {
	runtimeagent.SecurityStateStore
}

func (previewSecurityStore) SecurityState() session.SecurityState {
	return session.SecurityState{ApprovalMode: session.ApprovalModeManual}
}

func TestPreviewLegacyRulesNilConfig(t *testing.T) {
	if got := previewLegacyRules(nil); len(got) != 0 {
		t.Fatalf("preview(nil) = %+v, want empty", got)
	}
}
