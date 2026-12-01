package service

import (
	"encoding/json"
	"reflect"
	"strings"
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
		if candidate.ID == "" {
			t.Fatalf("candidate %d = %+v, want stable ID", i, candidate)
		}
	}

	command := got[0]
	if command.Source != xgwprotocol.LegacyRuleSourceSandboxAllow || command.Risk != "medium" ||
		!reflect.DeepEqual(command.CommandPrefix, []string{"git", "status"}) ||
		!reflect.DeepEqual(command.Effects, []string{"file_read", "network"}) {
		t.Fatalf("command candidate lost legacy scope/risk/effects: %+v", command)
	}
	if command.ToolID != "bash" || !command.Importable || !strings.Contains(command.Reason, "exact") {
		t.Fatalf("command candidate did not describe its narrowed exact scope: %+v", command)
	}
	var exactScope struct {
		Kind   string   `json:"kind"`
		Tokens []string `json:"tokens"`
	}
	if err := json.Unmarshal(command.Scope, &exactScope); err != nil || exactScope.Kind != "command_tokens" ||
		!reflect.DeepEqual(exactScope.Tokens, command.CommandPrefix) {
		t.Fatalf("command candidate scope = %s, want exact token scope: %v", command.Scope, err)
	}

	if got[1].Importable || got[1].Reason != "complex shell command scope cannot be imported" {
		t.Fatalf("shell command candidate = %+v, want non-importable", got[1])
	}
	if got[2].Importable || got[2].Reason == "" {
		t.Fatalf("invalid command candidate = %+v, want fail-closed reason", got[2])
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

func TestImportLegacyRulesPersistsOnlySelectedRuleAndDeduplicates(t *testing.T) {
	cfg := &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{AllowRules: []sandbox.AllowRuleConfig{
		{Match: "git status", MaxRisk: "medium", Effects: []string{"file_read", "network"}},
		{Match: "git log", MaxRisk: "low", Effects: []string{"file_read"}},
		{Match: "sh -c 'rm -rf /'", MaxRisk: "high", Effects: []string{"destructive"}},
		{Match: "git diff", MaxRisk: "bogus", Effects: []string{"file_read"}},
		{Match: "git show", MaxRisk: "low", Effects: []string{"unknown"}},
	}}}
	storeDir := t.TempDir()
	store, err := session.Open(storeDir)
	if err != nil {
		t.Fatalf("open session store: %v", err)
	}
	manager := runtimeagent.NewSessionManager()
	const sessionID = "legacy-import-session"
	rt := runtimeagent.NewSessionRuntime(sessionID, runtimeagent.NewSession(runtimeagent.SessionDeps{SecurityStore: store}))
	if err := manager.Register(rt); err != nil {
		t.Fatalf("register runtime: %v", err)
	}
	p := &AgentPlugin{cfg: cfg, manager: manager}
	p.control = agentcontrol.NewService(manager, p, p)
	const clientID = "legacy-import-client"
	if p.control.AcquireControl(sessionID, clientID) {
		t.Fatal("initial control acquisition unexpectedly took over a lease")
	}

	candidates, err := p.PreviewLegacyRules(sessionID, clientID)
	if err != nil {
		t.Fatalf("PreviewLegacyRules: %v", err)
	}
	if len(candidates) != 5 || !candidates[0].Importable || candidates[2].Importable || candidates[3].Importable || candidates[4].Importable {
		t.Fatalf("preview candidates = %+v, want importable rules and rejected shell/risk/effects rules", candidates)
	}

	state, results, err := p.ImportLegacyRules(sessionID, clientID, 0, []string{candidates[0].ID})
	if err != nil {
		t.Fatalf("ImportLegacyRules: %v", err)
	}
	if state.Revision != 1 || len(state.Rules) != 1 || len(results) != 1 {
		t.Fatalf("import result state=%+v results=%+v, want one persisted rule", state, results)
	}
	imported := state.Rules[0]
	if imported.Origin != session.ScopedRuleOriginLegacyImport || imported.SourceRuleID != candidates[0].ID ||
		imported.ToolID != "bash" || results[0].SourceRuleID != candidates[0].ID || results[0].RuleID != imported.ID {
		t.Fatalf("persisted import metadata = %+v result=%+v", imported, results[0])
	}
	var scope struct {
		Kind   string   `json:"kind"`
		Tokens []string `json:"tokens"`
	}
	if err := json.Unmarshal(imported.Scope, &scope); err != nil || scope.Kind != "command_tokens" ||
		!reflect.DeepEqual(scope.Tokens, []string{"git", "status"}) {
		t.Fatalf("persisted scope = %s, want exact command tokens: %v", imported.Scope, err)
	}

	retried, duplicateResults, err := p.ImportLegacyRules(sessionID, clientID, state.Revision, []string{candidates[0].ID})
	if err != nil {
		t.Fatalf("repeated ImportLegacyRules: %v", err)
	}
	if retried.Revision != state.Revision || len(retried.Rules) != 1 || len(duplicateResults) != 1 || !duplicateResults[0].Deduplicated {
		t.Fatalf("duplicate import changed state: state=%+v results=%+v", retried, duplicateResults)
	}
	for _, ruleID := range []string{candidates[2].ID, candidates[3].ID, candidates[4].ID, "missing-rule"} {
		if _, _, err := p.ImportLegacyRules(sessionID, clientID, retried.Revision, []string{ruleID}); err == nil {
			t.Errorf("import of rejected legacy rule %q succeeded", ruleID)
		}
		unchanged, err := rt.SecurityState()
		if err != nil || unchanged.Revision != retried.Revision || len(unchanged.Rules) != 1 {
			t.Fatalf("rejected import %q changed persisted state: state=%+v err=%v", ruleID, unchanged, err)
		}
	}
	if _, _, err := p.ImportLegacyRules(sessionID, clientID, retried.Revision, []string{candidates[1].ID, candidates[2].ID}); err == nil {
		t.Fatal("batch containing a non-importable rule succeeded")
	}
	unchanged, err := rt.SecurityState()
	if err != nil || unchanged.Revision != retried.Revision || len(unchanged.Rules) != 1 {
		t.Fatalf("rejected batch partially changed persisted state: state=%+v err=%v", unchanged, err)
	}
	if _, _, err := p.ImportLegacyRules(sessionID, clientID, 0, []string{candidates[1].ID}); err == nil {
		t.Fatal("stale revision import succeeded")
	}
	revoked, err := rt.RevokeScopedRuleAtRevision(imported.ID, retried.Revision)
	if err != nil || revoked.Revision != retried.Revision+1 || len(revoked.Rules) != 0 {
		t.Fatalf("revoke imported rule = %+v err=%v", revoked, err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close session store: %v", err)
	}
	reopened, err := session.Open(storeDir)
	if err != nil {
		t.Fatalf("reopen session store: %v", err)
	}
	defer reopened.Close()
	recovered := reopened.SecurityState()
	if recovered.Revision != 2 || len(recovered.Rules) != 0 {
		t.Fatalf("recovered state after revoking imported rule = %+v", recovered)
	}
}

func TestPreviewLegacyRulesNilConfig(t *testing.T) {
	if got := previewLegacyRules(nil); len(got) != 0 {
		t.Fatalf("preview(nil) = %+v, want empty", got)
	}
}
