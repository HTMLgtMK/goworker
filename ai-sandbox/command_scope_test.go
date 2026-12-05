package sandbox

import "testing"

func TestAllowRuleForCommandRejectsComplexExpressions(t *testing.T) {
	for _, command := range []string{
		"pwd && mystery-command",
		"pwd; mystery-command",
		"pwd | mystery-command",
		"pwd > /tmp/output",
		"pwd $(touch /tmp/output)",
		"pwd `touch /tmp/output`",
		"env PATH=/tmp git push origin main",
		"PATH=/tmp git push origin main",
		"/tmp/git push origin main",
	} {
		t.Run(command, func(t *testing.T) {
			if _, ok := AllowRuleForCommand(command, RiskReserved, nil); ok {
				t.Fatalf("AllowRuleForCommand(%q) created an authorization for a compound command", command)
			}
		})
	}
}

func TestAllowRuleCannotExpandCommandEffectsOrRisk(t *testing.T) {
	rule, ok := AllowRuleForCommand("git push origin main", RiskMedium, []string{"network", "file_write"})
	if !ok {
		t.Fatal("AllowRuleForCommand rejected a simple git push command")
	}
	cfg := NewFromConfig(&SandboxConfig{Mode: string(ModeNormal)})
	cfg.AllowRules = []AllowRule{rule}
	for _, command := range []string{
		"git push origin main; git push origin main",
		"git push origin main > /tmp/output",
		"git push origin main $(touch /tmp/output)",
	} {
		t.Run(command, func(t *testing.T) {
			outcome := Evaluate(CommandRequest{Command: command}, cfg)
			if outcome.Decision == DecisionAllow {
				t.Fatalf("Evaluate(%q) matched a bounded command authorization: %+v", command, outcome)
			}
		})
	}
}

func TestEngineRoutesComplexShellCommandsByAcceptEditsRiskRange(t *testing.T) {
	for _, tc := range []struct {
		name      string
		command   string
		wantLevel RiskLevel
		want      EngineDecision
	}{
		{name: "high risk requires human", command: "git push --force origin main && pwd", wantLevel: RiskElevated, want: EngineAsk},
		{name: "unknown risk requires human", command: "mystery-command && pwd", wantLevel: RiskUnclassified, want: EngineAsk},
		{name: "low risk complex command still enters reviewer", command: "ls && pwd", wantLevel: RiskLow, want: EngineReview},
		{name: "medium risk in range is reviewed", command: "touch /tmp/goworker-review && pwd", wantLevel: RiskMedium, want: EngineReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{Mode: ModeNormal, ReviewerRisk: &ReviewerRiskRange{Min: RiskMedium, Max: RiskMedium}}
			snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAcceptEdits, config, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			request := Request{
				SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
				ToolName: "bash", Command: tc.command,
			}
			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Assessment.Level != tc.wantLevel {
				t.Fatalf("assessment level = %s, want %s", outcome.Assessment.Level, tc.wantLevel)
			}
			if outcome.Decision != tc.want {
				t.Fatalf("Engine.Decide = %+v, want %q", outcome, tc.want)
			}
		})
	}
}

func TestEngineRoutesComplexShellCommandsForApproval(t *testing.T) {
	for _, tc := range []struct {
		mode ApprovalMode
		want EngineDecision
	}{
		{mode: ApprovalModeManual, want: EngineAsk},
		{mode: ApprovalModeAuto, want: EngineReview},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session-1", tc.mode, nil, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}
			request := Request{
				SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
				ToolName: "bash", Command: "pwd && ls",
			}
			outcome, err := NewEngine().Decide(request, snapshot)
			if err != nil {
				t.Fatalf("Engine.Decide: %v", err)
			}
			if outcome.Decision != tc.want {
				t.Fatalf("Engine.Decide = %+v, want %q", outcome, tc.want)
			}
		})
	}
}

func TestAllowRuleRiskAndEffectsBoundPrefixedCommands(t *testing.T) {
	rule, ok := AllowRuleForCommand("git push origin main", RiskMedium, []string{"network", "file_write"})
	if !ok {
		t.Fatal("AllowRuleForCommand rejected a simple git push command")
	}
	cfg := NewFromConfig(&SandboxConfig{Mode: string(ModeNormal)})
	cfg.AllowRules = []AllowRule{rule}

	outcome := Evaluate(CommandRequest{Command: "git push origin main --force"}, cfg)
	if outcome.Decision == DecisionAllow {
		t.Fatalf("force push exceeded the rule's risk/effects bound: %+v", outcome)
	}

	outcome = Evaluate(CommandRequest{Command: "git push origin main extra"}, cfg)
	if outcome.Decision == DecisionAllow {
		t.Fatalf("a token-prefix match exceeded the exact command scope: %+v", outcome)
	}

	curlRule, ok := AllowRuleForCommand("curl -X POST https://example.com", RiskMedium, []string{"network"})
	if !ok {
		t.Fatal("AllowRuleForCommand rejected a simple curl command")
	}
	cfg.AllowRules = []AllowRule{curlRule}
	outcome = Evaluate(CommandRequest{Command: "curl -X POST https://example.com -o /tmp/output"}, cfg)
	if outcome.Decision == DecisionAllow {
		t.Fatalf("a command with additional file-write effects exceeded the rule: %+v", outcome)
	}
}
