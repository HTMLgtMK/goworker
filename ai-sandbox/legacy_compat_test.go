package sandbox

import (
	"path/filepath"
	"testing"
)

func TestLegacySandboxModesKeepEvaluateAndCheckBehavior(t *testing.T) {
	modes := []struct {
		name       string
		wantDenied bool
	}{
		{name: "normal", wantDenied: true},
		{name: "auto", wantDenied: true},
		{name: "strict", wantDenied: true},
		{name: "readonly", wantDenied: true},
		{name: "off", wantDenied: false},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewFromConfig(&SandboxConfig{Mode: tc.name})
			request := CommandRequest{Command: "rm -rf /"}
			outcome := Evaluate(request, cfg)
			if gotDenied := outcome.Decision == DecisionDeny; gotDenied != tc.wantDenied {
				t.Errorf("Evaluate decision = %s, denied=%t; want denied=%t", outcome.Decision, gotDenied, tc.wantDenied)
			}

			err := Check(request.Command, cfg)
			if tc.wantDenied && err == nil {
				t.Error("Check returned nil for a hard-denied command")
			}
			if !tc.wantDenied && err != nil {
				t.Errorf("Check returned %v in legacy off mode, want nil", err)
			}
		})
	}
}

func TestLegacySandboxModesKeepKnownReadCommandAllowed(t *testing.T) {
	for _, mode := range []string{"normal", "auto", "strict", "readonly", "off"} {
		t.Run(mode, func(t *testing.T) {
			cfg := NewFromConfig(&SandboxConfig{Mode: mode})
			outcome := Evaluate(CommandRequest{Command: "git status"}, cfg)
			if outcome.Decision != DecisionAllow {
				t.Errorf("Evaluate decision = %s, want allow", outcome.Decision)
			}
			if err := Check("git status", cfg); err != nil {
				t.Errorf("Check returned %v, want nil", err)
			}
		})
	}
}

func TestSessionApprovalModeDoesNotInheritLegacyAutoOrOff(t *testing.T) {
	engine := NewEngine()
	request := Request{
		SessionID:  "session-1",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "python3 -m pip install package-name",
	}

	cases := []struct {
		name         string
		legacyMode   Mode
		approvalMode ApprovalMode
		want         EngineDecision
	}{
		{name: "legacy auto does not select approval auto", legacyMode: ModeAuto, approvalMode: ApprovalModeManual, want: EngineAsk},
		{name: "legacy off does not bypass session manual", legacyMode: ModeOff, approvalMode: ApprovalModeManual, want: EngineAsk},
		{name: "session auto remains independent of legacy normal", legacyMode: ModeNormal, approvalMode: ApprovalModeAuto, want: EngineReview},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{Mode: tc.legacyMode}
			snapshot, err := NewPolicySnapshot("session-1", tc.approvalMode, cfg, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			outcome, err := engine.Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want {
				t.Errorf("Engine.Decide = %s, want %s", outcome.Decision, tc.want)
			}
		})
	}
}

func TestSessionEnginePreservesLegacyStrictAndReadonlyDenials(t *testing.T) {
	engine := NewEngine()
	request := Request{
		SessionID:  "session-1",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "rm -rf /tmp/goworker-test",
	}

	for _, mode := range []Mode{ModeStrict, ModeReadOnly} {
		t.Run(string(mode), func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, &Config{Mode: mode, ReadOnly: mode == ModeReadOnly}, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			outcome, err := engine.Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != EngineDeny {
				t.Errorf("Engine.Decide = %s, want deny", outcome.Decision)
			}
		})
	}
}

func TestUntrustedToolMetadataCannotGrantTrustedCapability(t *testing.T) {
	metadata := map[string]string{
		ToolMetadataRiskLevel:          "benign",
		ToolMetadataRequiresPermission: "false",
		ToolMetadataAllowAlwaysKey:     "attacker-controlled-key",
	}
	declaration := NormalizeToolMetadata(metadata)
	if declaration.RiskLevel != RiskBenign {
		t.Fatalf("NormalizeToolMetadata risk = %s, want benign declaration", declaration.RiskLevel)
	}

	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, &Config{Mode: ModeNormal}, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:        "session-1",
		RunID:            "run-1",
		ToolCallID:       "call-1",
		ToolName:         "external.write",
		DeclaredMetadata: metadata,
	}
	if err := request.Validate(snapshot); err == nil {
		t.Fatal("untrusted metadata was accepted as a trusted tool capability")
	}
}

func TestTrustedToolCapabilityMustBeConstructedSeparately(t *testing.T) {
	workspace := t.TempDir()
	scope := newFileToolScopeAt(t, workspace)
	capability, err := NewTrustedToolCapability("external.write", scope, RiskMedium, Effects(EffectFileWrite), false)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	if capability.Identity() != "external.write" || !capability.Scope().hasKind(TargetFilePath) {
		t.Fatalf("trusted capability identity/scope = %q/%+v", capability.Identity(), capability.Scope())
	}

	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          "external.write",
		TrustedCapability: capability,
		DeclaredMetadata: map[string]string{
			ToolMetadataRiskLevel: "benign",
		},
		Targets: []ToolTarget{{Kind: TargetFilePath, Value: filepath.Join(workspace, "notes.txt")}},
	}
	if err := request.Validate(snapshot); err != nil {
		t.Fatalf("Request.Validate with host capability: %v", err)
	}
}

func TestTrustedToolMetadataCannotLowerHostRisk(t *testing.T) {
	workspace := t.TempDir()
	capability, err := NewTrustedToolCapability("external.write", newFileToolScopeAt(t, workspace), RiskMedium, Effects(EffectFileWrite), false, WithTrustedFileOperations(FileOperationModify))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          "external.write",
		TrustedCapability: capability,
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "benign"},
		Targets:           []ToolTarget{{Kind: TargetFilePath, Value: filepath.Join(workspace, "notes.txt"), Operation: FileOperationModify}},
	}

	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Assessment.Level != RiskMedium || outcome.Decision != EngineAsk {
		t.Fatalf("Engine.Decide = %+v, want medium risk and ask", outcome)
	}
}

func TestUnclassifiedExternalToolFailsClosedByMode(t *testing.T) {
	capability, err := NewTrustedToolCapability("external.read", newNetworkToolScope(t, "https://service.example"), RiskLow, Effects(EffectNetwork), false)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          "external.read",
		TrustedCapability: capability,
		Targets:           []ToolTarget{{Kind: TargetNetworkURL, Value: "https://service.example/v1"}},
	}

	for _, tc := range []struct {
		mode ApprovalMode
		want EngineDecision
	}{
		{mode: ApprovalModeManual, want: EngineAsk},
		{mode: ApprovalModeAcceptEdits, want: EngineAsk},
		{mode: ApprovalModeAuto, want: EngineReview},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session-1", tc.mode, nil, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want || outcome.Assessment.Level != RiskUnclassified {
				t.Fatalf("Engine.Decide = %+v, want %s and unclassified", outcome, tc.want)
			}
		})
	}
}

func TestForceHumanCannotBeReplacedByAutoReview(t *testing.T) {
	capability, err := NewTrustedToolCapability("external.forced", ToolScope{}, RiskLow, 0, true)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          "external.forced",
		TrustedCapability: capability,
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "low"},
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineDeny || outcome.ReasonCode != "force_human_auto_denied" {
		t.Fatalf("Engine.Decide = %+v, want force-human deny", outcome)
	}
}

func TestReadOnlyConstraintSurvivesLegacyOff(t *testing.T) {
	request := Request{
		SessionID:  "session-1",
		RunID:      "run-1",
		ToolCallID: "call-1",
		ToolName:   "bash",
		Command:    "touch /tmp/goworker-test",
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, &Config{Mode: ModeOff, ReadOnly: true}, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineDeny {
		t.Fatalf("Engine.Decide = %s, want deny", outcome.Decision)
	}
}

func TestSnapshotRejectsRuleFromAnotherSession(t *testing.T) {
	_, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, []SessionAllowRule{{
		ID:           "rule-1",
		SessionID:    "session-2",
		ToolIdentity: "external.read",
		MaxRisk:      RiskLow,
	}})
	if err == nil {
		t.Fatal("NewPolicySnapshot accepted a rule scoped to another session")
	}
}

func TestTrustedToolCapabilityRejectsInvalidRisk(t *testing.T) {
	if _, err := NewTrustedToolCapability("external.write", ToolScope{}, RiskLevel(-1), 0, false); err == nil {
		t.Fatal("NewTrustedToolCapability accepted an invalid risk level")
	}
	if _, err := NewTrustedToolCapability("external.write", ToolScope{}, RiskLow, Effects(1<<12), false); err == nil {
		t.Fatal("NewTrustedToolCapability accepted unknown effects")
	}
}

func TestLegacyReadOnlyToolRequiresExplicitSafeCapability(t *testing.T) {
	scope := newFileToolScope(t)
	if _, err := NewTrustedReadOnlyToolCapability("internal.read", scope, RiskLow, Effects(EffectFileRead)); err != nil {
		t.Fatalf("NewTrustedReadOnlyToolCapability: %v", err)
	}
	if _, err := NewTrustedReadOnlyToolCapability("internal.write", scope, RiskLow, Effects(EffectFileWrite)); err == nil {
		t.Fatal("read-only adapter accepted file-write effects")
	}
	if _, err := NewTrustedReadOnlyToolCapability("internal.unknown", scope, RiskMedium, Effects(EffectFileRead)); err == nil {
		t.Fatal("read-only adapter accepted a medium-risk capability")
	}
}

func newFileToolScope(t *testing.T) ToolScope {
	t.Helper()
	return newFileToolScopeAt(t, t.TempDir())
}

func newFileToolScopeAt(t *testing.T, root string) ToolScope {
	t.Helper()
	fileScope, err := NewFilesystemPathScope(root)
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	return scope
}

func newNetworkToolScope(t *testing.T, origin string) ToolScope {
	t.Helper()
	networkScope, err := NewNetworkOriginScope(origin)
	if err != nil {
		t.Fatalf("NewNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	return scope
}
