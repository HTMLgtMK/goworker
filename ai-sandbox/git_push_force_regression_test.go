package sandbox

import "testing"

func TestGitForceRefspecRequiresApproval(t *testing.T) {
	cases := []struct {
		command string
		level   RiskLevel
	}{
		{"git push origin +main", RiskElevated},
		{"git push origin +refs/heads/main:refs/heads/main", RiskElevated},
		{"git push origin feature:feature +main:main", RiskElevated},
		{"git push origin '+main:main'", RiskElevated},
		{"git push origin --unknown +main:main", RiskElevated},
		{"git push origin +main:main --unknown", RiskElevated},
		{"git fetch origin +main:other", RiskElevated},
		{"git pull origin +main:other", RiskElevated},
		{"git fetch origin feature:feature '+main:other'", RiskElevated},
		{"git pull origin feature:feature +main:other", RiskElevated},
		{"git fetch origin --unknown +main:other", RiskElevated},
		{"git fetch origin +main:other --unknown", RiskElevated},
		{"git pull origin --unknown +main:other", RiskElevated},
		{"git pull origin +main:other --unknown", RiskElevated},
	}
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.command, func(t *testing.T) {
			out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: tc.command}, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if out.Assessment.Level != tc.level || !out.Assessment.Effects.Has(EffectDestructive) || out.Decision != EngineAsk {
				t.Fatalf("outcome = %+v; want level %v, destructive effect, and ask", out, tc.level)
			}
		})
	}
}

func TestGitForceRefspecApprovalMatrix(t *testing.T) {
	for _, subcommand := range []string{"push", "fetch", "pull"} {
		command := "git " + subcommand + " origin +main:other"
		for _, mode := range []string{"normal", "strict", "readonly"} {
			for _, approval := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits, ApprovalModeAuto} {
				t.Run(subcommand+"/"+mode+"/"+string(approval), func(t *testing.T) {
					cfg := NewFromConfig(&SandboxConfig{Mode: mode})
					snapshot, err := NewPolicySnapshot("s", approval, cfg, nil)
					if err != nil {
						t.Fatal(err)
					}
					out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
					if err != nil {
						t.Fatal(err)
					}
					want := EngineAsk
					if mode != "normal" {
						want = EngineDeny
					} else if approval == ApprovalModeAuto {
						want = EngineReview
					}
					if out.Decision != want || out.Assessment.Level != RiskElevated || !out.Assessment.Effects.Has(EffectDestructive) {
						t.Fatalf("outcome = %+v, want %s and elevated destructive risk", out, want)
					}
				})
			}
		}
	}
}

func TestGitForceRefspecRequiresMatchingGrantEffects(t *testing.T) {
	for _, subcommand := range []string{"push", "fetch", "pull"} {
		t.Run(subcommand, func(t *testing.T) {
			command := "git " + subcommand + " origin +main:other"
			for _, allowDestructive := range []bool{false, true} {
				effects := Effects(EffectFileWrite | EffectNetwork)
				if allowDestructive {
					effects = effects.Add(EffectDestructive)
				}
				rule := SessionAllowRule{ID: "grant", SessionID: "s", ToolIdentity: "bash", Scope: "command_tokens", CommandTokens: []string{"git", subcommand, "origin", "+main:other"}, MaxRisk: RiskElevated, Effects: effects}
				snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, nil, []SessionAllowRule{rule})
				if err != nil {
					t.Fatal(err)
				}
				out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
				if err != nil {
					t.Fatal(err)
				}
				want := EngineAsk
				if allowDestructive {
					want = EngineAllow
				}
				if out.Decision != want {
					t.Fatalf("allow destructive = %v: outcome = %+v, want %s", allowDestructive, out, want)
				}
			}
		})
	}
}

func TestGitOrdinaryRefspecUsesConservativeMutationRule(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, command := range []string{"git push origin main:main", "git push origin feature+name:feature+name", "git fetch origin main:other", "git pull origin main:other"} {
		got := Assess(command, cfg)
		if got.Level != RiskElevated || !got.Effects.Has(EffectDestructive) {
			t.Errorf("Assess(%q) = %+v, want conservative destructive rule", command, got)
		}
	}
	if got := Assess("git commit -m +message", cfg); got.Level != RiskMedium || got.Effects.Has(EffectDestructive) {
		t.Errorf("git commit assessment = %+v, want non-destructive medium", got)
	}
}
