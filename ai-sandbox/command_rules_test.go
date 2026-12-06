package sandbox

import "testing"

func TestCommandRulesConservativelyBoundInvocations(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", SafeCommands: []string{"git", "go", "curl", "rm"}})
	cases := []struct {
		command string
		level   RiskLevel
		effects Effects
	}{
		{`rm "$file"`, RiskUnclassified, Effects(EffectDestructive)},
		{`chmod "$mode" file`, RiskUnclassified, Effects(EffectPrivileged)},
		{`s'ud'o "$command"`, RiskHigh, Effects(EffectPrivileged)},
		{`git push origin main`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git push origin "+$branch:main"`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git fetch --unknown origin main`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git pull origin main`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git -C /tmp branch -D main`, RiskElevated, Effects(EffectFileWrite | EffectDestructive)},
		{`git status`, RiskLow, Effects(EffectFileRead)},
		{`git status --output=out`, RiskUnclassified, Effects(EffectFileWrite)},
		{`git mystery`, RiskUnclassified, 0},
		{`go env -w GOFLAGS=-x`, RiskUnclassified, Effects(EffectFileWrite)},
		{`curl "$url"`, RiskMedium, Effects(EffectNetwork | EffectFileWrite)},
		{`curl --unknown -o out URL`, RiskMedium, Effects(EffectNetwork | EffectFileWrite)},
		{`wget URL`, RiskMedium, Effects(EffectNetwork | EffectFileWrite)},
		{`sort -o out input`, RiskUnclassified, 0},
		{`uniq input out`, RiskUnclassified, 0},
		{`file -C`, RiskUnclassified, 0},
		{`printf -v PATH /tmp`, RiskUnclassified, 0},
		{`printf %n PATH`, RiskUnclassified, 0},
		{`date -s 2020-01-01`, RiskUnclassified, 0},
		{`unknown-command arg`, RiskUnclassified, 0},
		{`unknown-command > out`, RiskUnclassified, Effects(EffectFileWrite)},
		{`printf safe > file`, RiskUnclassified, Effects(EffectFileWrite)},
		{`printf '%s\n' "hi"`, RiskUnclassified, 0},
		{`"$command" file`, RiskUnclassified, 0},
		{`rm "$(touch out)"`, RiskUnclassified, Effects(EffectDestructive | EffectFileWrite | EffectCodeExecution)},
	}
	for _, tc := range cases {
		t.Run(tc.command, func(t *testing.T) {
			got := Assess(tc.command, cfg)
			if got.Level != tc.level || got.Effects&tc.effects != tc.effects {
				t.Fatalf("Assess(%q) = level %s effects %v, want %s containing %v", tc.command, got.Level, got.Effects.Names(), tc.level, tc.effects.Names())
			}
		})
	}
}

func TestUnknownCommandArgumentsDoNotBecomeBuiltinRules(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", ReviewerMinRisk: "elevated", ReviewerMaxRisk: "high"})
	snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{`mystery 'x|y'`, `mystery init 0`, `mystery shutdown`, `mystery rm file`} {
		out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
		if err != nil || out.Assessment.Level != RiskUnclassified || out.Decision != EngineAsk {
			t.Errorf("%q: outcome=%+v err=%v; want unclassified and ask", command, out, err)
		}
	}
}

func TestGitDynamicGlobalOptionArgumentBoundaries(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, tc := range []struct {
		command string
		level   RiskLevel
		effects Effects
	}{
		{`git -C "$dir" push origin main`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git -C "${dir}/$subdir" pull`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git -C "$dir" -C "$other" fetch`, RiskElevated, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`env git --git-dir "$dir" fetch`, RiskUnclassified, Effects(EffectNetwork | EffectFileWrite | EffectDestructive)},
		{`git -C $dir push`, RiskUnclassified, 0},
		{`git -C "$@" push`, RiskUnclassified, 0},
		{`git -C "${dirs[@]}" push`, RiskUnclassified, 0},
		{`git $options push`, RiskUnclassified, 0},
	} {
		got := Assess(tc.command, cfg)
		if got.Level != tc.level || got.Effects != tc.effects {
			t.Errorf("%q: got level=%s effects=%v; want level=%s effects=%v", tc.command, got.Level, got.Effects.Names(), tc.level, tc.effects.Names())
		}
	}
}

func TestExplicitPipeRiskPatternIsRetained(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", RiskyPatterns: []RiskPatternConfig{{Pattern: `\|`}}})
	got := Assess(`mystery 'x|y'`, cfg)
	if got.Level != RiskMedium {
		t.Fatalf("assessment = %+v; want configured medium rule", got)
	}
}

func TestExplicitRedirectionRiskPatternIsRetained(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", RiskyPatterns: []RiskPatternConfig{{Pattern: `>\s+\S`}}})
	got := Assess(`unknown-command > out`, cfg)
	if got.Level != RiskMedium || !got.Effects.Has(EffectFileWrite) {
		t.Fatalf("assessment = %+v; want configured medium rule and file write", got)
	}
}

func TestSingleAndCompoundUseSameCommandRisk(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, command := range []string{
		`rm "$file"`, `git push origin main`, `env chmod 600 file`,
		`bash -c 'echo ok'`, `printf safe > file`, `mystery-command`,
	} {
		single := Assess(command, cfg)
		compound := Assess("true && "+command, cfg)
		if single.Level != compound.Level || single.Effects&compound.Effects != single.Effects {
			t.Errorf("%q: single=%+v compound=%+v", command, single, compound)
		}
	}
}

func TestOrdinaryGitMutationRequiresDestructiveGrant(t *testing.T) {
	for _, sub := range []string{"push", "fetch", "pull"} {
		command := "git " + sub + " origin main"
		for _, includeDestructive := range []bool{false, true} {
			effects := Effects(EffectNetwork | EffectFileWrite)
			if includeDestructive {
				effects = effects.Add(EffectDestructive)
			}
			rule := SessionAllowRule{ID: "r", SessionID: "s", ToolIdentity: "bash", Scope: "command_tokens", CommandTokens: []string{"git", sub, "origin", "main"}, MaxRisk: RiskElevated, Effects: effects}
			snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, nil, []SessionAllowRule{rule})
			if err != nil {
				t.Fatal(err)
			}
			out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			want := EngineAsk
			if includeDestructive {
				want = EngineAllow
			}
			if out.Decision != want {
				t.Errorf("%q destructive=%v: got %+v; want %s", command, includeDestructive, out, want)
			}
		}
	}
}

func TestCommandRulesRespectApprovalModesAndHardRestrictions(t *testing.T) {
	for _, command := range []string{`rm "$file"`, `git push origin "+$branch:main"`, `unknown-command arg`} {
		for _, mode := range []Mode{ModeNormal, ModeStrict, ModeReadOnly} {
			for _, approval := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits, ApprovalModeAuto} {
				t.Run(command+"/"+string(mode)+"/"+string(approval), func(t *testing.T) {
					cfg := NewFromConfig(&SandboxConfig{Mode: string(mode)})
					snapshot, err := NewPolicySnapshot("s", approval, cfg, nil)
					if err != nil {
						t.Fatal(err)
					}
					out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
					if err != nil {
						t.Fatal(err)
					}
					want := EngineAsk
					if mode != ModeNormal {
						want = EngineDeny
					} else if approval == ApprovalModeAuto {
						want = EngineReview
					}
					if out.Decision != want {
						t.Fatalf("outcome = %+v; want %s", out, want)
					}
				})
			}
		}
	}
}

func TestCommandRuleRiskCannotBeReducedByArgumentsOrComposition(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, sub := range []string{"push", "fetch", "pull"} {
		for _, args := range []string{"origin main", "origin +main:main", "--force origin main", "--unknown origin main", `origin "$ref"`} {
			for _, prefix := range []string{"", "pwd && "} {
				command := prefix + "git " + sub + " " + args
				got := Assess(command, cfg)
				if got.Level < RiskElevated || !got.Effects.Has(EffectDestructive) {
					t.Errorf("Assess(%q) = %+v; destructive rule was lost", command, got)
				}
			}
		}
	}
}
