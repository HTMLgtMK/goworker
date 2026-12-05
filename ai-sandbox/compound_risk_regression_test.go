package sandbox

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCompoundCommandRiskIncludesEverySegment(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: string(ModeNormal)})
	for _, tc := range []struct {
		command  string
		level    RiskLevel
		effects  Effects
		decision EngineDecision
	}{
		{"touch a && chmod 600 a", RiskHigh, Effects(EffectFileWrite | EffectPrivileged), EngineAsk},
		{"touch a && rm b", RiskElevated, Effects(EffectFileWrite | EffectDestructive), EngineAsk},
		{"touch a && mystery-command", RiskUnclassified, Effects(EffectFileWrite), EngineAsk},
		{"touch a && touch b", RiskMedium, Effects(EffectFileWrite), EngineReview},
		{"printf safe | mystery-command", RiskUnclassified, Effects(EffectFileRead), EngineAsk},
		{"touch a && env chmod 600 a", RiskUnclassified, Effects(EffectFileWrite), EngineAsk},
		{"touch a && bash -c 'rm b'", RiskUnclassified, Effects(EffectFileWrite | EffectCodeExecution), EngineAsk},
		{"touch a\nrm b", RiskElevated, Effects(EffectFileWrite | EffectDestructive), EngineAsk},
		{"touch a && printf '%s' 'x;y'", RiskMedium, Effects(EffectFileWrite | EffectFileRead), EngineReview},
		{"touch a && printf safe > file", RiskUnclassified, Effects(EffectFileWrite), EngineAsk},
		{"printf safe && rm -rf /", RiskCritical, 0, EngineDeny},
	} {
		t.Run(tc.command, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := NewEngine().Decide(Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "bash", Command: tc.command}, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if out.Assessment.Level != tc.level || out.Assessment.Effects&tc.effects != tc.effects || out.Decision != tc.decision {
				t.Fatalf("outcome = %+v; want level=%s effects=%v decision=%s", out, tc.level, tc.effects, tc.decision)
			}
		})
	}
}

func TestShellQuotingCannotHideRisk(t *testing.T) {
	for _, tc := range []struct {
		name, command string
		mode          Mode
		decision      EngineDecision
		minRisk       RiskLevel
	}{
		{"single-quoted backslash", `printf "%s" '\' ; chmod 600 a`, ModeNormal, EngineAsk, RiskHigh},
		{"strict single-quoted backslash", `printf "%s" '\' ; chmod 600 a`, ModeStrict, EngineDeny, RiskHigh},
		{"quoted flag", `find . '-exec' chmod 600 a ';'`, ModeNormal, EngineAsk, RiskUnclassified},
		{"strict quoted flag", `find . '-exec' chmod 600 a ';'`, ModeStrict, EngineDeny, RiskUnclassified},
		{"compound quoted flag", `touch a && find . '-exec' chmod 600 a ';'`, ModeNormal, EngineAsk, RiskUnclassified},
		{"escaped flag", `find . \-exec chmod 600 a \;`, ModeNormal, EngineAsk, RiskUnclassified},
		{"quoted env flag", `env find . '-exec' chmod 600 a ';'`, ModeNormal, EngineAsk, RiskUnclassified},
		{"quoted git subcommand", `git -C /tmp 'push'`, ModeNormal, EngineAsk, RiskUnclassified},
		{"quoted read-only URL", `curl -s "https://example.com/"`, ModeNormal, EngineAllow, RiskLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewFromConfig(&SandboxConfig{Mode: string(tc.mode)})
			snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := NewEngine().Decide(Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "bash", Command: tc.command}, snapshot)
			if err != nil || out.Decision != tc.decision || out.Assessment.Level < tc.minRisk {
				t.Fatalf("outcome=%+v err=%v; want decision=%s risk >= %s", out, err, tc.decision, tc.minRisk)
			}
		})
	}
}

func TestSensitiveFileWriteCannotBeOverriddenByGrant(t *testing.T) {
	workspace := t.TempDir()
	path := workspace + "/.env"
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium, WithTrustedFileOperations(FileOperationModify))
	target, err := NewFilesystemPathTargetScope(path)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := NewSessionResourceScope(target, []FileOperation{FileOperationModify}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rules := []SessionAllowRule{{ID: "rule", SessionID: "session-1", ToolIdentity: "filesystem.edit", MaxRisk: RiskMedium, Effects: Effects(EffectFileWrite), ResourceScopes: []SessionResourceScope{scope}}}
	for _, tc := range []struct {
		mode ApprovalMode
		want EngineDecision
	}{
		{ApprovalModeAcceptEdits, EngineAsk},
		{ApprovalModeManual, EngineAsk},
		{ApprovalModeAuto, EngineReview},
	} {
		snapshot, err := NewPolicySnapshot("session-1", tc.mode, &Config{ReviewerRisk: &ReviewerRiskRange{Min: RiskBenign, Max: RiskCritical}}, rules)
		if err != nil {
			t.Fatal(err)
		}
		out, err := NewEngine().Decide(fileOperationRequest(capability, path, FileOperationModify), snapshot)
		if err != nil || out.Decision != tc.want {
			t.Fatalf("mode=%s outcome=%+v err=%v", tc.mode, out, err)
		}
	}
}

func TestSensitiveSymlinkAliasesRequireHuman(t *testing.T) {
	workspace := t.TempDir()
	ordinary := filepath.Join(workspace, "ordinary")
	if err := os.WriteFile(ordinary, []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	sensitiveAlias := filepath.Join(workspace, ".env")
	if err := os.Symlink(ordinary, sensitiveAlias); err != nil {
		t.Fatal(err)
	}
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium, WithTrustedFileOperations(FileOperationModify))
	out := decideResourceRequest(t, fileOperationRequest(capability, sensitiveAlias, FileOperationModify), ApprovalModeAcceptEdits, nil)
	if out.Decision != EngineAsk || out.ReasonCode != "sensitive_file_requires_approval" {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestSensitiveMoveDestinationRequiresHuman(t *testing.T) {
	workspace := t.TempDir()
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite|EffectDestructive), RiskMedium, WithTrustedFileOperations(FileOperationMove))
	request := fileOperationRequest(capability, workspace+"/notes.txt", FileOperationMove)
	request.Targets[0].SecondaryValue = workspace + "/.env"
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAcceptEdits, &Config{ReviewerRisk: &ReviewerRiskRange{Min: RiskBenign, Max: RiskCritical}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewEngine().Decide(request, snapshot)
	if err != nil || out.Decision != EngineAsk || out.ReasonCode != "sensitive_file_requires_approval" {
		t.Fatalf("outcome=%+v err=%v", out, err)
	}
}
func TestAcceptEditsUnverifiedAndSensitiveResourcesRequireHuman(t *testing.T) {
	workspace := t.TempDir()
	capability := newFileOperationCapability(t, workspace, Effects(EffectFileWrite), RiskMedium, WithTrustedFileOperations(FileOperationModify))
	for _, tc := range []struct {
		name, path string
		operation  FileOperation
	}{
		{"sensitive", workspace + "/.env", FileOperationModify},
		{"unknown", workspace + "/notes.txt", FileOperation("unknown")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, r := range []ReviewerRiskRange{{Min: RiskMedium, Max: RiskMedium}, {Min: RiskElevated, Max: RiskCritical}} {
				snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAcceptEdits, &Config{ReviewerRisk: &r}, nil)
				if err != nil {
					t.Fatal(err)
				}
				out, err := NewEngine().Decide(fileOperationRequest(capability, tc.path, tc.operation), snapshot)
				if err != nil || out.Decision != EngineAsk {
					t.Fatalf("range=%+v outcome=%+v err=%v", r, out, err)
				}
			}
		})
	}
}
