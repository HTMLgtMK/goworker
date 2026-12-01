package sandbox

import (
	"regexp"
	"testing"
)

func TestPolicySnapshotRejectsInvalidApprovalMode(t *testing.T) {
	_, err := NewPolicySnapshot("session-1", ApprovalMode("silent"), nil, nil)
	if err == nil {
		t.Fatal("NewPolicySnapshot accepted an invalid approval mode")
	}
}

func TestPolicySnapshotRejectsEmptySessionID(t *testing.T) {
	_, err := NewPolicySnapshot(" ", ApprovalModeManual, nil, nil)
	if err == nil {
		t.Fatal("NewPolicySnapshot accepted an empty session ID")
	}
}

func TestRequestValidationRequiresSessionAndToolIdentity(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}

	cases := []struct {
		name string
		req  Request
	}{
		{name: "missing session", req: Request{RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "git status"}},
		{name: "missing run", req: Request{SessionID: "session-1", ToolCallID: "call-1", ToolName: "bash", Command: "git status"}},
		{name: "missing tool call", req: Request{SessionID: "session-1", RunID: "run-1", ToolName: "bash", Command: "git status"}},
		{name: "missing tool name", req: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", Command: "git status"}},
		{name: "missing command", req: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.req.Validate(snapshot); err == nil {
				t.Fatal("Request.Validate returned nil for an incomplete request")
			}
		})
	}
}

func TestRequestValidationRejectsSessionMismatch(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:  "session-2",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "git status",
	}
	if err := request.Validate(snapshot); err == nil {
		t.Fatal("Request.Validate accepted a request from another session")
	}
}

func TestPolicySnapshotOwnsDetachedConfigAndRules(t *testing.T) {
	config := &Config{
		Mode:           ModeNormal,
		AllowRules:     []AllowRule{{MatchTokens: []string{"git", "push"}, MaxRisk: RiskHigh}},
		SafeCommands:   map[string]bool{"git": true},
		PatternDescs:   map[string]string{"pattern": "original"},
		DeniedPatterns: []*regexp.Regexp{regexp.MustCompile(`rm\s+-rf`)},
	}
	rules := []SessionAllowRule{{
		ID:           "rule-1",
		SessionID:    "session-1",
		ToolIdentity: "filesystem.write",
		MaxRisk:      RiskMedium,
		Effects:      Effects(EffectFileWrite),
	}}

	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, config, rules)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}

	config.AllowRules[0].MatchTokens[0] = "curl"
	config.SafeCommands["git"] = false
	config.PatternDescs["pattern"] = "changed"
	rules[0].ToolIdentity = "filesystem.delete"

	gotConfig := snapshot.SandboxConfig()
	if gotConfig.AllowRules[0].MatchTokens[0] != "git" {
		t.Fatalf("snapshot allow rule changed with source config: %+v", gotConfig.AllowRules[0])
	}
	if !gotConfig.SafeCommands["git"] {
		t.Fatal("snapshot safe commands changed with source config")
	}
	if gotConfig.PatternDescs["pattern"] != "original" {
		t.Fatal("snapshot pattern descriptions changed with source config")
	}
	gotRules := snapshot.SessionRules()
	if gotRules[0].ToolIdentity != "filesystem.write" {
		t.Fatalf("snapshot session rule changed with source slice: %+v", gotRules[0])
	}

	gotConfig.AllowRules[0].MatchTokens[0] = "mutated-copy"
	gotConfig.SafeCommands["new"] = true
	gotRules[0].ToolIdentity = "mutated-copy"
	if snapshot.SandboxConfig().AllowRules[0].MatchTokens[0] != "git" || snapshot.SandboxConfig().SafeCommands["new"] {
		t.Fatal("mutating accessor results changed the policy snapshot")
	}
	if snapshot.SessionRules()[0].ToolIdentity != "filesystem.write" {
		t.Fatal("mutating returned session rules changed the policy snapshot")
	}
}

func TestEngineHardDenyPrecedesApprovalModeAndLegacyOff(t *testing.T) {
	engine := NewEngine()
	request := Request{
		SessionID:  "session-1",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "rm -rf /",
	}

	for _, approvalMode := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits, ApprovalModeAuto} {
		t.Run(string(approvalMode), func(t *testing.T) {
			config := &Config{Mode: ModeOff}
			snapshot, err := NewPolicySnapshot("session-1", approvalMode, config, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			outcome, err := engine.Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != EngineDeny || !outcome.Assessment.HardDeny {
				t.Fatalf("Engine.Decide = %+v, want hard deny", outcome)
			}
		})
	}
}

func TestEngineRejectsUntrustedExternalMetadataWithoutHostCapability(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:        "session-1",
		RunID:            "run-1",
		ToolCallID:       "call-1",
		ToolName:         "external.read",
		DeclaredMetadata: map[string]string{ToolMetadataRiskLevel: "benign"},
	}

	if _, err := NewEngine().Decide(request, snapshot); err == nil {
		t.Fatal("Engine.Decide accepted client metadata without a host-trusted capability")
	}
}

func TestEngineExternalMetadataCannotLowerHostRisk(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	scope, err := NewToolScope()
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("external.read", scope, RiskHigh, 0, false)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          capability.Identity(),
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "benign"},
		TrustedCapability: capability,
	}

	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineAsk || outcome.Assessment.Level != RiskHigh {
		t.Fatalf("Engine.Decide = %+v, want host risk preserved and human approval", outcome)
	}
}

func TestEngineUnknownExternalMetadataDoesNotAutoAllow(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	scope, err := NewToolScope()
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("legacy.internal.read", scope, RiskBenign, 0, false)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          capability.Identity(),
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "forged"},
		TrustedCapability: capability,
	}

	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineReview || outcome.Assessment.Source != SourceUnclassified {
		t.Fatalf("Engine.Decide = %+v, want unclassified request routed to review", outcome)
	}
}

func TestEngineExternalPermissionDeclarationCannotBeIgnoredOrGrantTrust(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         ApprovalMode
		metadata     map[string]string
		wantDecision EngineDecision
		wantReason   string
	}{
		{
			name:         "requires permission in manual mode",
			mode:         ApprovalModeManual,
			metadata:     map[string]string{ToolMetadataRiskLevel: "benign", ToolMetadataRequiresPermission: "true"},
			wantDecision: EngineAsk,
			wantReason:   "declared_permission_required",
		},
		{
			name:         "force human in auto mode",
			mode:         ApprovalModeAuto,
			metadata:     map[string]string{ToolMetadataRiskLevel: "benign", "permission_policy": "always_hitl"},
			wantDecision: EngineDeny,
			wantReason:   "force_human_auto_denied",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session-1", tc.mode, nil, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			scope, err := NewToolScope()
			if err != nil {
				t.Fatalf("NewToolScope: %v", err)
			}
			capability, err := NewTrustedToolCapability("external.read", scope, RiskBenign, 0, false)
			if err != nil {
				t.Fatalf("NewTrustedToolCapability: %v", err)
			}
			request := Request{
				SessionID:         "session-1",
				RunID:             "run-1",
				ToolCallID:        "call-1",
				ToolName:          capability.Identity(),
				DeclaredMetadata:  tc.metadata,
				TrustedCapability: capability,
			}

			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.wantDecision || outcome.ReasonCode != tc.wantReason {
				t.Fatalf("Engine.Decide = %+v, want decision %q reason %q", outcome, tc.wantDecision, tc.wantReason)
			}
		})
	}
}

func TestLegacyReadOnlyCapabilityRequiresExplicitHostAdapter(t *testing.T) {
	fileScope, err := NewFilesystemPathScope(t.TempDir())
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	if _, err := NewTrustedReadOnlyToolCapability("legacy.internal.read", scope, RiskLow, Effects(EffectFileRead)); err != nil {
		t.Fatalf("NewTrustedReadOnlyToolCapability: %v", err)
	}
	if _, err := NewTrustedReadOnlyToolCapability("legacy.internal.write", scope, RiskLow, Effects(EffectFileWrite)); err == nil {
		t.Fatal("NewTrustedReadOnlyToolCapability accepted write effects")
	}
}

func TestEngineRejectsUnknownApprovalModeInZeroValueSnapshot(t *testing.T) {
	engine := NewEngine()
	request := Request{
		SessionID:  "session-1",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "git status",
	}
	if _, err := engine.Decide(request, PolicySnapshot{}); err == nil {
		t.Fatal("Engine.Decide accepted an uninitialized policy snapshot")
	}
}
