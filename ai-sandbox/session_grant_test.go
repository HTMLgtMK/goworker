package sandbox

import "testing"

func TestSessionCommandGrantRequiresExactSimpleCommandAndBounds(t *testing.T) {
	cases := []struct {
		name           string
		mode           ApprovalMode
		command        string
		maxRisk        RiskLevel
		allowedEffects Effects
		want           EngineDecision
	}{
		{name: "exact command lacks resource scope", mode: ApprovalModeManual, command: "touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "accept edits exact command lacks resource scope", mode: ApprovalModeAcceptEdits, command: "touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineReview},
		{name: "additional argument", command: "touch notes.txt other.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "combined command", command: "touch notes.txt && rm other.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "redirect", command: "touch notes.txt > output", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "command substitution", command: "touch $(printf notes.txt)", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "environment assignment", command: "PATH=/tmp touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "environment wrapper", command: "env PATH=/tmp touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "newline command separator", command: "touch notes.txt\\nrm -rf /tmp/x", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "unicode whitespace", command: "touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "risk exceeds grant", command: "touch notes.txt", maxRisk: RiskLow, allowedEffects: Effects(EffectFileWrite), want: EngineAsk},
		{name: "effects exceed grant", command: "touch notes.txt", maxRisk: RiskMedium, allowedEffects: Effects(EffectDestructive), want: EngineAsk},
		{name: "empty effects grant", command: "touch notes.txt", maxRisk: RiskMedium, want: EngineAsk},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rule := SessionAllowRule{
				ID:            "grant-1",
				SessionID:     "session-1",
				CommandTokens: []string{"touch", "notes.txt"},
				MaxRisk:       tc.maxRisk,
				Effects:       tc.allowedEffects,
			}
			mode := tc.mode
			if mode == "" {
				mode = ApprovalModeManual
			}
			snapshot, err := NewPolicySnapshot("session-1", mode, nil, []SessionAllowRule{rule})
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			request := Request{
				SessionID:  "session-1",
				RunID:      "run-1",
				ToolCallID: "call-1",
				ToolName:   "bash",
				Command:    tc.command,
			}
			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want {
				t.Fatalf("Engine.Decide = %s, want %s (assessment: %+v)", outcome.Decision, tc.want, outcome.Assessment)
			}
		})
	}
}

func TestSessionCommandGrantAllowsOnlyExactScopedCommand(t *testing.T) {
	rule := SessionAllowRule{
		ID:            "grant-1",
		SessionID:     "session-1",
		ToolIdentity:  "bash",
		CommandTokens: []string{"touch", "notes.txt"},
		MaxRisk:       RiskMedium,
		Effects:       Effects(EffectFileWrite),
		Scope:         "command_tokens",
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, []SessionAllowRule{rule})
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}

	for _, tc := range []struct {
		command string
		want    EngineDecision
	}{
		{command: "touch notes.txt", want: EngineAllow},
		{command: "touch notes.txt other.txt", want: EngineAsk},
		{command: "touch notes.txt && echo done", want: EngineAsk},
	} {
		t.Run(tc.command, func(t *testing.T) {
			outcome, err := NewEngine().Decide(Request{
				SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
				ToolName: "bash", Command: tc.command,
			}, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want {
				t.Fatalf("Engine.Decide = %s, want %s", outcome.Decision, tc.want)
			}
		})
	}
}

func TestSessionToolGrantWithoutVerifiableResourceScopeDoesNotAllow(t *testing.T) {
	workspace := t.TempDir()
	capability, err := NewTrustedToolCapability("filesystem.write", newFileToolScopeAt(t, workspace), RiskMedium, Effects(EffectFileWrite), false)
	if err != nil {
		t.Fatalf("NewTrustedToolCapability: %v", err)
	}
	rule := SessionAllowRule{
		ID:           "grant-1",
		SessionID:    "session-1",
		ToolIdentity: "filesystem.write",
		MaxRisk:      RiskMedium,
		Effects:      Effects(EffectFileWrite),
	}
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAcceptEdits, nil, []SessionAllowRule{rule})
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID:         "session-1",
		RunID:             "run-1",
		ToolCallID:        "call-1",
		ToolName:          "filesystem.write",
		TrustedCapability: capability,
		DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "medium"},
		Targets:           []ToolTarget{{Kind: TargetFilePath, Value: workspace + "/notes.txt"}},
	}
	outcome, err := NewEngine().Decide(request, snapshot)
	if err != nil {
		t.Fatalf("Engine.Decide: %v", err)
	}
	if outcome.Decision != EngineAsk || outcome.Assessment.Level != RiskUnclassified {
		t.Fatalf("Engine.Decide = %+v, want human approval for an unverified operation", outcome)
	}
}

func TestSessionGrantCannotOverrideHardDenyOrForceHuman(t *testing.T) {
	t.Run("hard deny", func(t *testing.T) {
		rule := SessionAllowRule{
			ID:            "grant-1",
			SessionID:     "session-1",
			CommandTokens: []string{"rm", "-rf", "/"},
			MaxRisk:       RiskReserved,
			Effects:       Effects(EffectDestructive | EffectCodeExecution),
		}
		snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAcceptEdits, &Config{Mode: ModeOff}, []SessionAllowRule{rule})
		if err != nil {
			t.Fatalf("NewPolicySnapshot: %v", err)
		}
		request := Request{SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1", ToolName: "bash", Command: "rm -rf /"}
		outcome, err := NewEngine().Decide(request, snapshot)
		if err != nil {
			t.Fatalf("Engine.Decide: %v", err)
		}
		if outcome.Decision != EngineDeny {
			t.Fatalf("Engine.Decide = %s, want deny", outcome.Decision)
		}
	})

	t.Run("force human", func(t *testing.T) {
		capability, err := NewTrustedToolCapability("bash", newFileToolScopeAt(t, t.TempDir()), RiskMedium, Effects(EffectFileWrite), true)
		if err != nil {
			t.Fatalf("NewTrustedToolCapability: %v", err)
		}
		rule := SessionAllowRule{
			ID:            "grant-1",
			SessionID:     "session-1",
			CommandTokens: []string{"touch", "notes.txt"},
			MaxRisk:       RiskMedium,
			Effects:       Effects(EffectFileWrite),
		}
		snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, []SessionAllowRule{rule})
		if err != nil {
			t.Fatalf("NewPolicySnapshot: %v", err)
		}
		request := Request{
			SessionID:         "session-1",
			RunID:             "run-1",
			ToolCallID:        "call-1",
			ToolName:          "bash",
			Command:           "touch notes.txt",
			TrustedCapability: capability,
		}
		outcome, err := NewEngine().Decide(request, snapshot)
		if err != nil {
			t.Fatalf("Engine.Decide: %v", err)
		}
		if outcome.Decision != EngineAsk || outcome.ReasonCode != "force_human_required" {
			t.Fatalf("Engine.Decide = %+v, want force-human ask", outcome)
		}
	})
}
