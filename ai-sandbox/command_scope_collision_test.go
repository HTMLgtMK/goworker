package sandbox

import "testing"

func TestCommandGrantRejectsAmbiguousShellTokenization(t *testing.T) {
	for _, command := range []string{
		"touch 'a  b'",
		"touch \"a b\"",
		`touch a\ b`,
		"touch a b",
		"touch a\vb",
	} {
		t.Run(command, func(t *testing.T) {
			if _, ok := AllowRuleForCommand(command, RiskMedium, []string{"file_write"}); ok {
				t.Fatalf("ambiguous command %q was accepted for persistent authorization", command)
			}
		})
	}
}

func TestCommandGrantDoesNotOverridePolicyBoundaries(t *testing.T) {
	rule := SessionAllowRule{
		ID: "grant", SessionID: "session", ToolIdentity: "bash", Scope: "command_tokens",
		CommandTokens: []string{"touch", "notes.txt"}, MaxRisk: RiskMedium, Effects: Effects(EffectFileWrite),
	}
	for _, tc := range []struct {
		name     string
		config   *SandboxConfig
		command  string
		metadata map[string]string
		want     EngineDecision
	}{
		{name: "matching grant", command: "touch notes.txt", want: EngineAllow},
		{name: "different command", command: "touch other.txt", want: EngineAsk},
		{name: "force human", command: "touch notes.txt", metadata: map[string]string{"permission_policy": "always_hitl"}, want: EngineAsk},
		{name: "read only", command: "touch notes.txt", config: &SandboxConfig{Mode: "readonly"}, want: EngineDeny},
		{name: "hard deny", command: "touch notes.txt", config: &SandboxConfig{Mode: "normal", DeniedPatterns: []string{"touch"}}, want: EngineDeny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var config *Config
			if tc.config != nil {
				config = NewFromConfig(tc.config)
			}
			snapshot, err := NewPolicySnapshot("session", ApprovalModeManual, config, []SessionAllowRule{rule})
			if err != nil {
				t.Fatal(err)
			}
			request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "bash", Command: tc.command, DeclaredMetadata: tc.metadata}
			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil || outcome.Decision != tc.want {
				t.Fatalf("decision = %+v, error = %v, want %s", outcome, err, tc.want)
			}
		})
	}
}

func TestExistingCommandGrantDoesNotMatchAmbiguousCommand(t *testing.T) {
	rule := SessionAllowRule{
		ID: "grant", SessionID: "session", ToolIdentity: "bash", Scope: "command_tokens",
		CommandTokens: []string{"touch", "'a", "b'"}, MaxRisk: RiskMedium, Effects: Effects(EffectFileWrite),
	}
	snapshot, err := NewPolicySnapshot("session", ApprovalModeManual, nil, []SessionAllowRule{rule})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := NewEngine().Decide(Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "bash", Command: "touch 'a b'"}, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Decision != EngineAsk {
		t.Fatalf("ambiguous command decision = %s (%s), want ask", outcome.Decision, outcome.ReasonCode)
	}
}
