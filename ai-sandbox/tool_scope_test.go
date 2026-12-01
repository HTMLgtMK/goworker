package sandbox

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNetworkCapabilityRequiresTargetWithinExactOrigin(t *testing.T) {
	networkScope, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewPublicNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("external.read", scope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	snapshot := newScopeTestSnapshot(t)

	for _, tc := range []struct {
		name     string
		targets  []ToolTarget
		wantDeny bool
	}{
		{name: "allowed origin", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://api.example/v1/data", Method: HTTPMethodGET}}},
		{name: "missing target", wantDeny: true},
		{name: "different host", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://evil.example/data"}}, wantDeny: true},
		{name: "host prefix confusion", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://api.example.evil.test/data"}}, wantDeny: true},
		{name: "different scheme", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "http://api.example/data"}}, wantDeny: true},
		{name: "different port", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://api.example:8443/data"}}, wantDeny: true},
		{name: "userinfo", targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://api.example@evil.example/data"}}, wantDeny: true},
		{name: "unknown target kind", targets: []ToolTarget{{Kind: TargetKind("unknown"), Value: "https://api.example/data"}}, wantDeny: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := scopeTestRequest(capability)
			request.Targets = tc.targets
			request.DeclaredMetadata = map[string]string{ToolMetadataRiskLevel: "low"}
			outcome, err := NewEngine().Decide(request, snapshot)
			assertScopeOutcome(t, outcome, err, tc.wantDeny)
		})
	}
}

func TestFileCapabilityRequiresCanonicalPathWithinRoot(t *testing.T) {
	base := t.TempDir()
	workspace := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	if err := os.Mkdir(workspace, 0o700); err != nil {
		t.Fatalf("Mkdir workspace: %v", err)
	}
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatalf("Mkdir outside: %v", err)
	}

	fileScope, err := NewFilesystemPathScope(workspace)
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("filesystem.read", scope, RiskLow, Effects(EffectFileRead), false,
		WithTrustedFileOperations(FileOperationRead))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	snapshot := newScopeTestSnapshot(t)

	for _, tc := range []struct {
		name     string
		target   ToolTarget
		wantDeny bool
	}{
		{name: "inside workspace", target: ToolTarget{Kind: TargetFilePath, Value: filepath.Join(workspace, "notes.txt"), Operation: FileOperationRead}},
		{name: "outside workspace", target: ToolTarget{Kind: TargetFilePath, Value: filepath.Join(outside, "secret.txt")}, wantDeny: true},
		{name: "sibling prefix is outside", target: ToolTarget{Kind: TargetFilePath, Value: filepath.Join(base, "workspace-other", "secret.txt")}, wantDeny: true},
		{name: "relative traversal is unverifiable", target: ToolTarget{Kind: TargetFilePath, Value: "../outside/secret.txt"}, wantDeny: true},
		{name: "target kind mismatch", target: ToolTarget{Kind: TargetNetworkURL, Value: "https://api.example/data"}, wantDeny: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := scopeTestRequest(capability)
			request.Targets = []ToolTarget{tc.target}
			request.DeclaredMetadata = map[string]string{ToolMetadataRiskLevel: "low"}
			outcome, err := NewEngine().Decide(request, snapshot)
			assertScopeOutcome(t, outcome, err, tc.wantDeny)
		})
	}
}

func TestFileCapabilityRejectsSymlinkEscape(t *testing.T) {
	base := t.TempDir()
	workspace := filepath.Join(base, "workspace")
	outside := filepath.Join(base, "outside")
	if err := os.Mkdir(workspace, 0o700); err != nil {
		t.Fatalf("Mkdir workspace: %v", err)
	}
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatalf("Mkdir outside: %v", err)
	}
	link := filepath.Join(workspace, "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	fileScope, err := NewFilesystemPathScope(workspace)
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("filesystem.read", scope, RiskLow, Effects(EffectFileRead), false,
		WithTrustedFileOperations(FileOperationRead))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := scopeTestRequest(capability)
	for _, target := range []string{
		filepath.Join(link, "secret.txt"),
		link + string(filepath.Separator) + ".." + string(filepath.Separator) + "secret.txt",
	} {
		request.Targets = []ToolTarget{{Kind: TargetFilePath, Value: target}}
		if err := request.Validate(newScopeTestSnapshot(t)); err == nil {
			t.Errorf("Request.Validate accepted a path escaping through symlink/traversal: %q", target)
		}
	}
}

func TestResourceEffectsRequireMatchingScopesAndTargets(t *testing.T) {
	fileScope, err := NewFilesystemPathScope(t.TempDir())
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	scope, err := NewToolScope(fileScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	if _, err := NewTrustedToolCapability("external.mixed", scope, RiskLow, Effects(EffectFileRead|EffectNetwork), false); err == nil {
		t.Fatal("NewTrustedToolCapability accepted network effects without a network scope")
	}

	capability, err := NewTrustedToolCapability("filesystem.read", scope, RiskLow, Effects(EffectFileRead), false,
		WithTrustedFileOperations(FileOperationRead))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := scopeTestRequest(capability)
	request.Targets = []ToolTarget{{Kind: TargetFilePath, Value: filepath.Join(t.TempDir(), "other.txt")}}
	if err := request.Validate(newScopeTestSnapshot(t)); err == nil {
		t.Fatal("Request.Validate accepted a resource target without a matching scope")
	}
}

func TestMixedResourceEffectsRequireBothScopedTargets(t *testing.T) {
	workspace := t.TempDir()
	fileScope, err := NewFilesystemPathScope(workspace)
	if err != nil {
		t.Fatalf("NewFilesystemPathScope: %v", err)
	}
	networkScope, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(fileScope, networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("external.fetch", scope, RiskLow, Effects(EffectFileRead|EffectNetwork), false,
		WithTrustedFileOperations(FileOperationRead), WithTrustedNetworkMethods(HTTPMethodGET))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	request := scopeTestRequest(capability)
	request.DeclaredMetadata = map[string]string{ToolMetadataRiskLevel: "low"}
	request.Targets = []ToolTarget{
		{Kind: TargetFilePath, Value: filepath.Join(workspace, "cache.json"), Operation: FileOperationRead},
		{Kind: TargetNetworkURL, Value: "https://api.example/v1/data", Method: HTTPMethodGET},
	}
	outcome, err := NewEngine().Decide(request, newScopeTestSnapshot(t))
	assertScopeOutcome(t, outcome, err, false)

	request.Targets = request.Targets[:1]
	outcome, err = NewEngine().Decide(request, newScopeTestSnapshot(t))
	assertScopeOutcome(t, outcome, err, true)
}

func assertScopeOutcome(t *testing.T, outcome EngineOutcome, err error, wantDeny bool) {
	t.Helper()
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if (outcome.Decision == EngineDeny) != wantDeny {
		t.Fatalf("Engine.Decide = %+v, wantDeny %t", outcome, wantDeny)
	}
	if wantDeny && outcome.ReasonCode == "" {
		t.Fatal("Engine.Decide denied an out-of-scope target without a reason code")
	}
	if !wantDeny && outcome.Decision != EngineAllow {
		t.Fatalf("Engine.Decide = %+v, want allow for an in-scope target", outcome)
	}
}

func newScopeTestSnapshot(t *testing.T) PolicySnapshot {
	t.Helper()
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	return snapshot
}

func scopeTestRequest(capability TrustedToolCapability) Request {
	return Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          capability.Identity(),
		TrustedCapability: capability,
	}
}
