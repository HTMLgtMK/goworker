package sandbox

import (
	"path/filepath"
	"testing"
)

func TestAcceptEditsAllowsOnlyTrustedWorkspaceCreateAndModify(t *testing.T) {
	workspace := t.TempDir()
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium,
		WithTrustedFileOperations(FileOperationCreate, FileOperationModify))

	for _, operation := range []FileOperation{FileOperationCreate, FileOperationModify} {
		t.Run(string(operation), func(t *testing.T) {
			request := fileOperationRequest(capability, filepath.Join(workspace, "notes.txt"), operation)
			outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
			if outcome.Decision != EngineReview || outcome.ReasonCode != "accept_edits_reviewer_required" {
				t.Fatalf("decision = %+v, want trusted workspace edit allow", outcome)
			}
		})
	}
}

func TestAcceptEditsDoesNotAutoAllowSensitiveOrUnclassifiedFileTargets(t *testing.T) {
	workspace := t.TempDir()
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium,
		WithTrustedFileOperations(FileOperationCreate, FileOperationModify))

	for _, target := range []string{
		filepath.Join(workspace, ".env"),
		filepath.Join(workspace, ".git", "config"),
		filepath.Join(workspace, ".ssh", "id_ed25519"),
	} {
		t.Run(target, func(t *testing.T) {
			request := fileOperationRequest(capability, target, FileOperationModify)
			outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
			if outcome.Decision != EngineAsk {
				t.Fatalf("decision = %+v, want human approval for sensitive target", outcome)
			}
		})
	}

	request := fileOperationRequest(capability, filepath.Join(workspace, "notes.txt"), FileOperation("unknown"))
	outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
	if outcome.Decision != EngineAsk || outcome.Assessment.Level != RiskUnclassified {
		t.Fatalf("decision = %+v, want human approval for unverified operation", outcome)
	}

	for _, tc := range []struct {
		name   string
		method HTTPMethod
		second string
	}{
		{name: "unexpected network method", method: HTTPMethodGET},
		{name: "unexpected secondary target", second: filepath.Join(workspace, "other.txt")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := fileOperationRequest(capability, filepath.Join(workspace, "notes.txt"), FileOperationCreate)
			request.Targets[0].Method = tc.method
			request.Targets[0].SecondaryValue = tc.second
			outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
			if outcome.Decision != EngineAsk || outcome.Assessment.Level != RiskUnclassified {
				t.Fatalf("decision = %+v, want human approval for mismatched target fields", outcome)
			}
		})
	}
}

func TestAcceptEditsNeverTreatsDeleteMoveOrChmodAsOrdinaryEdits(t *testing.T) {
	workspace := t.TempDir()
	operations := []FileOperation{FileOperationDelete, FileOperationMove, FileOperationChmod}
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite|EffectDestructive), RiskMedium,
		WithTrustedFileOperations(operations...))

	for _, operation := range operations {
		t.Run(string(operation), func(t *testing.T) {
			request := fileOperationRequest(capability, filepath.Join(workspace, "notes.txt"), operation)
			outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
			if outcome.Decision != EngineAsk {
				t.Fatalf("decision = %+v, want ask for non-edit operation", outcome)
			}
		})
	}
}

func TestNetworkReadAutoAllowRequiresPublicScopedDeclaredGETOrHEAD(t *testing.T) {
	for _, origin := range []string{"http://localhost", "http://127.0.0.1", "http://10.0.0.1", "http://[::1]"} {
		if _, err := NewPublicNetworkOriginScope(origin); err == nil {
			t.Errorf("NewPublicNetworkOriginScope(%q) accepted a local/non-routable origin", origin)
		}
	}

	networkScope, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewPublicNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability(
		"external.fetch", scope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET, HTTPMethodHEAD),
	)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}

	for _, method := range []HTTPMethod{HTTPMethodGET, HTTPMethodHEAD} {
		t.Run(string(method), func(t *testing.T) {
			request := networkOperationRequest(capability, "https://api.example/v1/data", method)
			outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
			if outcome.Decision != EngineAllow {
				t.Fatalf("decision = %+v, want public read allow", outcome)
			}
		})
	}
}

func TestNetworkWriteUnknownMethodAndUntrustedPublicScopeDoNotAutoAllow(t *testing.T) {
	publicScope, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewPublicNetworkOriginScope: %v", err)
	}
	publicToolScope, err := NewToolScope(publicScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability(
		"external.fetch", publicToolScope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET, HTTPMethodHEAD, HTTPMethodPOST),
	)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}

	for _, tc := range []struct {
		name   string
		method HTTPMethod
		mode   ApprovalMode
		want   EngineDecision
	}{
		{name: "post", method: HTTPMethodPOST, mode: ApprovalModeAcceptEdits, want: EngineReview},
		{name: "missing method", mode: ApprovalModeAcceptEdits, want: EngineAsk},
		{name: "unknown method", method: HTTPMethod("TRACE"), mode: ApprovalModeAuto, want: EngineReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := networkOperationRequest(capability, "https://api.example/v1/data", tc.method)
			outcome := decideResourceRequest(t, request, tc.mode, nil)
			if outcome.Decision != tc.want {
				t.Fatalf("decision = %+v, want %s", outcome, tc.want)
			}
		})
	}

	genericScope, err := NewNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewNetworkOriginScope: %v", err)
	}
	genericToolScope, err := NewToolScope(genericScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	genericCapability, err := NewTrustedToolCapability(
		"external.fetch", genericToolScope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET),
	)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := networkOperationRequest(genericCapability, "https://api.example/v1/data", HTTPMethodGET)
	outcome := decideResourceRequest(t, request, ApprovalModeAcceptEdits, nil)
	if outcome.Decision != EngineAsk {
		t.Fatalf("decision = %+v, want ask for unclassified network scope without trusted public declaration", outcome)
	}
}

func TestSessionResourceGrantMatchesExactTargetOperationAndBounds(t *testing.T) {
	workspace := t.TempDir()
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium,
		WithTrustedFileOperations(FileOperationCreate, FileOperationModify))
	sessionScope, err := NewFilesystemPathTargetScope(filepath.Join(workspace, "notes.txt"))
	if err != nil {
		t.Fatalf("NewFilesystemPathTargetScope: %v", err)
	}
	grantScope, err := NewSessionResourceScope(sessionScope, []FileOperation{FileOperationModify}, nil)
	if err != nil {
		t.Fatalf("NewSessionResourceScope: %v", err)
	}
	rule := SessionAllowRule{
		ID:             "rule-1",
		SessionID:      "session-1",
		ToolIdentity:   "filesystem.edit",
		MaxRisk:        RiskMedium,
		Effects:        Effects(EffectFileWrite),
		ResourceScopes: []SessionResourceScope{grantScope},
	}

	t.Run("matching exact path operation", func(t *testing.T) {
		request := fileOperationRequest(capability, filepath.Join(workspace, "notes.txt"), FileOperationModify)
		request.ToolName = "filesystem.edit"
		outcome := decideResourceRequest(t, request, ApprovalModeManual, []SessionAllowRule{rule})
		if outcome.Decision != EngineAllow || outcome.ReasonCode != "session_resource_grant" {
			t.Fatalf("decision = %+v, want matching session grant allow", outcome)
		}
	})

	for _, tc := range []struct {
		name      string
		target    string
		operation FileOperation
		maxRisk   RiskLevel
		effects   Effects
	}{
		{name: "different target", target: filepath.Join(workspace, "other.txt"), operation: FileOperationModify, maxRisk: RiskMedium, effects: Effects(EffectFileWrite)},
		{name: "different operation", target: filepath.Join(workspace, "notes.txt"), operation: FileOperationCreate, maxRisk: RiskMedium, effects: Effects(EffectFileWrite)},
		{name: "risk too high", target: filepath.Join(workspace, "notes.txt"), operation: FileOperationModify, maxRisk: RiskLow, effects: Effects(EffectFileWrite)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := fileOperationRequest(capability, tc.target, tc.operation)
			request.ToolName = "filesystem.edit"
			mismatched := rule
			mismatched.MaxRisk = tc.maxRisk
			mismatched.Effects = tc.effects
			outcome := decideResourceRequest(t, request, ApprovalModeManual, []SessionAllowRule{mismatched})
			if outcome.Decision != EngineAsk {
				t.Fatalf("decision = %+v, want ask for non-matching grant", outcome)
			}
		})
	}
}

func TestSessionGrantRejectsInsufficientEffects(t *testing.T) {
	workspace := t.TempDir()
	targetScope, err := NewFilesystemPathTargetScope(filepath.Join(workspace, "notes.txt"))
	if err != nil {
		t.Fatalf("NewFilesystemPathTargetScope: %v", err)
	}
	resourceScope, err := NewSessionResourceScope(targetScope, []FileOperation{FileOperationModify}, nil)
	if err != nil {
		t.Fatalf("NewSessionResourceScope: %v", err)
	}
	rule := SessionAllowRule{ID: "rule-1", SessionID: "session-1", ToolIdentity: "filesystem.edit", MaxRisk: RiskMedium, Effects: Effects(EffectFileRead), ResourceScopes: []SessionResourceScope{resourceScope}}
	if _, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, []SessionAllowRule{rule}); err == nil {
		t.Fatal("NewPolicySnapshot accepted a grant whose effects do not cover its operation")
	}
}

func TestTypedSessionGrantCannotOverrideHardDenyOrForceHuman(t *testing.T) {
	workspace := t.TempDir()
	for _, tc := range []struct {
		name       string
		options    []TrustedCapabilityOption
		forceHuman bool
		want       EngineDecision
		reason     string
	}{
		{name: "hard deny", options: []TrustedCapabilityOption{WithTrustedHardDeny()}, want: EngineDeny},
		{name: "force human", forceHuman: true, want: EngineAsk, reason: "force_human_required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := append([]TrustedCapabilityOption{WithTrustedFileOperations(FileOperationModify)}, tc.options...)
			capability := newFileOperationCapabilityWithForceHuman(t, workspace, Effects(EffectFileWrite), RiskMedium, tc.forceHuman, options...)
			target := filepath.Join(workspace, "notes.txt")
			grantTarget, err := NewFilesystemPathTargetScope(target)
			if err != nil {
				t.Fatalf("NewFilesystemPathTargetScope: %v", err)
			}
			grantScope, err := NewSessionResourceScope(grantTarget, []FileOperation{FileOperationModify}, nil)
			if err != nil {
				t.Fatalf("NewSessionResourceScope: %v", err)
			}
			rule := SessionAllowRule{
				ID: "rule-1", SessionID: "session-1", ToolIdentity: "filesystem.edit",
				MaxRisk: RiskMedium, Effects: Effects(EffectFileWrite),
				ResourceScopes: []SessionResourceScope{grantScope},
			}
			request := fileOperationRequest(capability, target, FileOperationModify)
			outcome := decideResourceRequest(t, request, ApprovalModeManual, []SessionAllowRule{rule})
			if outcome.Decision != tc.want || (tc.reason != "" && outcome.ReasonCode != tc.reason) {
				t.Fatalf("decision = %+v, want %s (%s)", outcome, tc.want, tc.reason)
			}
		})
	}
}

func TestSessionResourceGrantBindsNetworkMethod(t *testing.T) {
	networkScope, err := NewNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("external.fetch", scope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodPOST))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	grantScope, err := NewSessionResourceScope(networkScope, nil, []HTTPMethod{HTTPMethodPOST})
	if err != nil {
		t.Fatalf("NewSessionResourceScope: %v", err)
	}
	rule := SessionAllowRule{
		ID: "rule-1", SessionID: "session-1", ToolIdentity: "external.fetch",
		MaxRisk: RiskMedium, Effects: Effects(EffectNetwork),
		ResourceScopes: []SessionResourceScope{grantScope},
	}
	request := networkOperationRequest(capability, "https://api.example/v1/data", HTTPMethodPOST)
	outcome := decideResourceRequest(t, request, ApprovalModeManual, []SessionAllowRule{rule})
	if outcome.Decision != EngineAllow || outcome.ReasonCode != "session_resource_grant" {
		t.Fatalf("decision = %+v, want scoped POST grant allow", outcome)
	}

	mismatchedScope, err := NewSessionResourceScope(networkScope, nil, []HTTPMethod{HTTPMethodGET})
	if err != nil {
		t.Fatalf("NewSessionResourceScope: %v", err)
	}
	mismatched := rule
	mismatched.ResourceScopes = []SessionResourceScope{mismatchedScope}
	outcome = decideResourceRequest(t, request, ApprovalModeManual, []SessionAllowRule{mismatched})
	if outcome.Decision != EngineAsk {
		t.Fatalf("decision = %+v, want ask for method mismatch", outcome)
	}
}

func TestBashSessionCommandGrantCannotAuthorizeWithoutExecutionBoundTarget(t *testing.T) {
	rule := SessionAllowRule{
		ID:            "rule-1",
		SessionID:     "session-1",
		CommandTokens: []string{"touch", "notes.txt"},
		MaxRisk:       RiskMedium,
		Effects:       Effects(EffectFileWrite),
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, []SessionAllowRule{rule})
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "touch notes.txt"}
	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineAsk {
		t.Fatalf("decision = %+v, want ask without execution-bound target", outcome)
	}
}

func newFileOperationCapability(t *testing.T, root string, effects Effects, risk RiskLevel, options ...TrustedCapabilityOption) TrustedToolCapability {
	return newFileOperationCapabilityWithForceHuman(t, root, effects, risk, false, options...)
}

func newFileOperationCapabilityWithForceHuman(t *testing.T, root string, effects Effects, risk RiskLevel, forceHuman bool, options ...TrustedCapabilityOption) TrustedToolCapability {
	t.Helper()
	fileScope, err := NewFilesystemPathScope(root)
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("filesystem.edit", scope, risk, effects, forceHuman, options...)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	return capability
}

func fileOperationRequest(capability TrustedToolCapability, path string, operation FileOperation) Request {
	return Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          capability.Identity(),
		TrustedCapability: capability,
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "medium"},
		Targets:           []ToolTarget{{Kind: TargetFilePath, Value: path, Operation: operation}},
	}
}

func networkOperationRequest(capability TrustedToolCapability, target string, method HTTPMethod) Request {
	return Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          capability.Identity(),
		TrustedCapability: capability,
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "low"},
		Targets:           []ToolTarget{{Kind: TargetNetworkURL, Value: target, Method: method}},
	}
}

func decideResourceRequest(t *testing.T, request Request, mode ApprovalMode, rules []SessionAllowRule) EngineOutcome {
	t.Helper()
	snapshot, err := NewPolicySnapshot(request.SessionID, mode, nil, rules)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	return outcome
}
