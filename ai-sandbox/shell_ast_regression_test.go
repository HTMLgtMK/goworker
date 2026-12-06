package sandbox

import "testing"

func TestShellASTDenyPatternEveryCommand(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`^touch blocked\.txt$`}})
	for _, command := range []string{
		"touch blocked.txt", "touch blocked.txt && pwd", "pwd && touch blocked.txt && pwd", "pwd; touch blocked.txt", "touch blocked.txt; pwd", "touch blocked.txt;",
		"touch blocked.txt & pwd", "touch blocked.txt | pwd", "touch blocked.txt\npwd",
	} {
		t.Run(command, func(t *testing.T) {
			assessment := Assess(command, cfg)
			if !assessment.HardDeny {
				t.Fatalf("Assess(%q) = %+v, want hard deny", command, assessment)
			}
		})
	}
}

func TestShellASTRedirectPreservesInvocationRisk(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, tc := range []struct {
		command string
		level   RiskLevel
		effects Effects
	}{
		{"chmod 600 a > out", RiskHigh, Effects(EffectPrivileged).Add(EffectFileWrite)},
		{"rm file > out", RiskElevated, Effects(EffectDestructive).Add(EffectFileWrite)},
		{"echo ok > /dev/null > out", RiskMedium, Effects(EffectFileWrite)},
		{"echo $value > out", RiskUnclassified, Effects(EffectFileWrite)},
		{"(echo hi) > out", RiskUnclassified, Effects(EffectFileWrite)},
		{`env --split-string="echo safe"`, RiskUnclassified, 0},
		{`git branch -D "main"`, RiskMedium, Effects(EffectFileWrite)},
		{`git log --output="out"`, RiskMedium, Effects(EffectFileWrite)},
	} {
		t.Run(tc.command, func(t *testing.T) {
			got := Assess(tc.command, cfg)
			if got.Level < tc.level || got.Effects&tc.effects != tc.effects {
				t.Fatalf("Assess(%q) = %+v, want risk >= %v and effects %v", tc.command, got, tc.level, tc.effects)
			}
		})
	}
}

func TestShellASTRedirectionAndQuotedArguments(t *testing.T) {
	for _, tc := range []struct {
		command  string
		mode     Mode
		decision EngineDecision
	}{
		{`printf "%s" '\' > out`, ModeStrict, EngineDeny},
		{`printf "%s" '\' > out`, ModeReadOnly, EngineDeny},
		{`git log --format='%h %s'`, ModeNormal, EngineAsk},
		{`git commit -m "fix bug"`, ModeNormal, EngineReview},
		{`go test -run "TestFoo"`, ModeNormal, EngineReview},
	} {
		t.Run(tc.command+string(tc.mode), func(t *testing.T) {
			cfg := NewFromConfig(&SandboxConfig{Mode: string(tc.mode)})
			snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: tc.command}, snapshot)
			if err != nil || out.Decision != tc.decision {
				t.Fatalf("out=%+v err=%v want=%s", out, err, tc.decision)
			}
		})
	}
}
