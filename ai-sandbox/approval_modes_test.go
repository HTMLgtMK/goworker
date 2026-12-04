package sandbox

import (
	"path/filepath"
	"testing"
)

type approvalModeCase struct {
	name       string
	mode       ApprovalMode
	request    Request
	config     *Config
	want       EngineDecision
	wantReason string
}

func TestApprovalModeDecisionMatrix(t *testing.T) {
	workspace := t.TempDir()
	fileCapability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium,
		WithTrustedFileOperations(FileOperationCreate, FileOperationModify))
	destructiveCapability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite|EffectDestructive), RiskMedium,
		WithTrustedFileOperations(FileOperationDelete))
	forceHumanCapability := newFileOperationCapabilityWithForceHuman(t, workspace, Effects(EffectFileWrite), RiskMedium, true,
		WithTrustedFileOperations(FileOperationModify))
	networkOrigin, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewPublicNetworkOriginScope: %v", err)
	}
	networkScope, err := NewToolScope(networkOrigin)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	networkCapability, err := NewTrustedToolCapability("external.fetch", networkScope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET, HTTPMethodPOST))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}

	cases := []approvalModeCase{
		{
			name: "manual allows deterministic low risk command", mode: ApprovalModeManual,
			request: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "pwd"},
			want:    EngineAllow, wantReason: "deterministic_low_risk",
		},
		{
			name: "accept edits allows deterministic low risk command", mode: ApprovalModeAcceptEdits,
			request: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "pwd"},
			want:    EngineAllow, wantReason: "deterministic_low_risk",
		},
		{
			name: "manual asks on compound shell with unknown segment", mode: ApprovalModeManual,
			request: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "pwd && mystery-thing"},
			want:    EngineAsk, wantReason: "complex_command_requires_approval",
		},
		{
			name: "accept edits asks on compound shell with unknown segment", mode: ApprovalModeAcceptEdits,
			request: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "pwd && mystery-thing"},
			want:    EngineAsk, wantReason: "above_reviewer_max_risk",
		},
		{
			name: "manual allows verified public GET", mode: ApprovalModeManual,
			request: networkOperationRequest(networkCapability, "https://api.example/v1/data", HTTPMethodGET),
			want:    EngineAllow, wantReason: "deterministic_low_risk",
		},
		{
			name: "accept edits allows verified public GET", mode: ApprovalModeAcceptEdits,
			request: networkOperationRequest(networkCapability, "https://api.example/v1/data", HTTPMethodGET),
			want:    EngineAllow, wantReason: "deterministic_low_risk",
		},
		{
			name: "manual asks on network write", mode: ApprovalModeManual,
			request: networkOperationRequest(networkCapability, "https://api.example/v1/data", HTTPMethodPOST),
			want:    EngineAsk, wantReason: "approval_required",
		},
		{
			name: "accept edits reviews on network write", mode: ApprovalModeAcceptEdits,
			request: networkOperationRequest(networkCapability, "https://api.example/v1/data", HTTPMethodPOST),
			want:    EngineReview, wantReason: "accept_edits_reviewer_required",
		},
		{
			name: "manual asks on unclassified registered tool", mode: ApprovalModeManual,
			request: unclassifiedReadRequest(t), want: EngineAsk, wantReason: "approval_required",
		},
		{
			name: "accept edits asks on unclassified registered tool", mode: ApprovalModeAcceptEdits,
			request: unclassifiedReadRequest(t), want: EngineAsk, wantReason: "above_reviewer_max_risk",
		},
	}

	for _, operation := range []FileOperation{FileOperationCreate, FileOperationModify} {
		for _, mode := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits} {
			want, reason := EngineAsk, "approval_required"
			if mode == ApprovalModeAcceptEdits {
				want, reason = EngineReview, "accept_edits_reviewer_required"
			}
			cases = append(cases, approvalModeCase{
				name: string(mode) + " " + string(operation), mode: mode,
				request: fileOperationRequest(fileCapability, filepath.Join(workspace, "notes.txt"), operation),
				want:    want, wantReason: reason,
			})
		}
	}
	for _, mode := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits} {
		reason := "approval_required"
		if mode == ApprovalModeAcceptEdits {
			reason = "above_reviewer_max_risk"
		}
		cases = append(cases, approvalModeCase{
			name: string(mode) + " delete remains approval-gated", mode: mode,
			request: fileOperationRequest(destructiveCapability, filepath.Join(workspace, "notes.txt"), FileOperationDelete),
			want:    EngineAsk, wantReason: reason,
		})
		cases = append(cases, approvalModeCase{
			name: string(mode) + " force-human requires a person", mode: mode,
			request: fileOperationRequest(forceHumanCapability, filepath.Join(workspace, "notes.txt"), FileOperationModify),
			want:    EngineAsk, wantReason: "force_human_required",
		})
	}
	for _, legacyMode := range []Mode{ModeStrict, ModeReadOnly} {
		for _, mode := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits} {
			cases = append(cases, approvalModeCase{
				name:    string(mode) + " preserves legacy " + string(legacyMode) + " write restriction",
				mode:    mode,
				request: fileOperationRequest(fileCapability, filepath.Join(workspace, "notes.txt"), FileOperationModify),
				config:  &Config{Mode: legacyMode}, want: EngineDeny, wantReason: "legacy_mode_deny",
			})
		}
	}
	cases = append(cases,
		approvalModeCase{
			name: "hard deny overrides accept edits", mode: ApprovalModeAcceptEdits,
			request: Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "rm -rf /"},
			config:  &Config{Mode: ModeOff}, want: EngineDeny, wantReason: "deny_pattern",
		},
		approvalModeCase{
			name: "force-human is denied in auto", mode: ApprovalModeAuto,
			request: fileOperationRequest(forceHumanCapability, filepath.Join(workspace, "notes.txt"), FileOperationModify),
			want:    EngineDeny, wantReason: "force_human_auto_denied",
		},
	)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session-1", tc.mode, tc.config, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			outcome, err := NewEngine().Decide(tc.request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want || outcome.ReasonCode != tc.wantReason {
				t.Fatalf("Engine.Decide = %+v, want %s (%s)", outcome, tc.want, tc.wantReason)
			}
		})
	}
}

func unclassifiedReadRequest(t *testing.T) Request {
	t.Helper()
	networkScope, err := NewPublicNetworkOriginScope("https://api.example")
	if err != nil {
		t.Fatalf("NewPublicNetworkOriginScope: %v", err)
	}
	scope, err := NewToolScope(networkScope)
	if err != nil {
		t.Fatalf("NewToolScope: %v", err)
	}
	capability, err := NewTrustedToolCapability("registered.read", scope, RiskLow, Effects(EffectNetwork), false,
		WithTrustedNetworkMethods(HTTPMethodGET))
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	return Request{
		SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: capability.Identity(),
		TrustedCapability: capability, DeclaredMetadata: map[string]string{ToolMetadataRiskLevel: "mystery"},
		Targets: []ToolTarget{{Kind: TargetNetworkURL, Value: "https://api.example/v1/data", Method: HTTPMethodGET}},
	}
}
