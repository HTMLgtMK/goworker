package sandbox

import "testing"

func TestCommandSemanticsNeverSilentlyAllowWrites(t *testing.T) {
	commands := []string{
		`go env '-w' GOFLAGS=-x`,
		`go env '-u' GOFLAGS`,
		`sed '-ni' p file`,
		`curl '-sLo' out https://example.com`,
		`wget '-qO' out https://example.com`,
		`sed 'w out' file`,
		`awk 'BEGIN { system("touch out") }'`,
		`find . -execdir touch out \;`,
		`git -C /tmp 'branch' -D main`,
	}
	for _, command := range commands {
		for _, mode := range []Mode{ModeNormal, ModeStrict, ModeReadOnly} {
			for _, approval := range []ApprovalMode{ApprovalModeManual, ApprovalModeAcceptEdits, ApprovalModeAuto} {
				t.Run(command+string(mode)+string(approval), func(t *testing.T) {
					cfg := NewFromConfig(&SandboxConfig{Mode: string(mode)})
					snapshot, err := NewPolicySnapshot("s", approval, cfg, nil)
					if err != nil {
						t.Fatal(err)
					}
					out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: command}, snapshot)
					if err != nil || out.Decision == EngineAllow {
						t.Fatalf("out=%+v err=%v", out, err)
					}
					if mode != ModeNormal && out.Decision != EngineDeny {
						t.Fatalf("restriction did not deny: %+v", out)
					}
				})
			}
		}
	}
}

func TestCommandDenyPatternsWithRedirects(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`^touch blocked\.txt$`}})
	for _, cmd := range []string{`touch blocked.txt > out`, `>out touch blocked.txt`, `pwd && touch blocked.txt > out`, `touch >out blocked.txt`, `echo $(touch blocked.txt > out)`, `FOO=bar touch blocked.txt > out`} {
		if got := Assess(cmd, cfg); !got.HardDeny {
			t.Errorf("Assess(%q) = %+v, want hard deny", cmd, got)
		}
	}
}

func TestGitGlobalOptionsPreserveDestructiveEffect(t *testing.T) {
	got := Assess(`git -C /tmp 'branch' -D main`, NewFromConfig(&SandboxConfig{Mode: "normal"}))
	if got.Level < RiskElevated || !got.Effects.Has(EffectDestructive) {
		t.Fatalf("assessment=%+v", got)
	}
}
