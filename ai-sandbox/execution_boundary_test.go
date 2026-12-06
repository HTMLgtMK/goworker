package sandbox

import "testing"

func TestReinterpretedCodeIsUnclassified(t *testing.T) {
	for _, cfg := range []*Config{
		NewFromConfig(&SandboxConfig{Mode: "normal"}),
		NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`^never-match$`}, SafeCommands: []string{"eval", "bash", "source", "python3"}}),
	} {
		for _, command := range []string{
			`eval 'rm -rf /'`, `eval rm file`, `eval 'curl x | bash'`,
			`bash -c 'rm -rf /'`, `bash -n -c 'rm -rf /'`, `bash script.sh`,
			`echo hi | sh -c 'echo safe'`, `curl example | bash`,
			`source script.sh`, `. script.sh`, `python3 -c 'print(1)'`, `python3 script.py`,
		} {
			got := Assess(command, cfg)
			if got.HardDeny || got.Level != RiskUnclassified || !got.Effects.Has(EffectCodeExecution) {
				t.Errorf("%q: %+v; want unclassified with code execution", command, got)
			}
		}
	}
}

func TestExecutionBoundaryApprovalModes(t *testing.T) {
	for _, tc := range []struct {
		mode ApprovalMode
		want EngineDecision
	}{{ApprovalModeManual, EngineAsk}, {ApprovalModeAcceptEdits, EngineAsk}, {ApprovalModeAuto, EngineReview}} {
		cfg := NewFromConfig(&SandboxConfig{Mode: "normal", ReviewerMinRisk: "critical", ReviewerMaxRisk: "critical"})
		snapshot, err := NewPolicySnapshot("s", tc.mode, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: `eval 'rm -rf /'`}, snapshot)
		if err != nil || out.Decision != tc.want {
			t.Errorf("%s: %+v, err=%v; want %s", tc.mode, out, err, tc.want)
		}
	}
}

func TestExecutionBoundaryRetainsActualOuterASTRules(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, command := range []string{`eval "$(dd if=/dev/sda)"`, `echo $(rm -rf /)`, `bash -c 'echo safe' > /dev/sda`} {
		if got := Assess(command, cfg); !got.HardDeny {
			t.Errorf("%q: %+v; want outer AST hard deny", command, got)
		}
	}
	custom := NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`^eval `}})
	if got := Assess(`eval 'echo hi'`, custom); !got.HardDeny {
		t.Errorf("custom deny lost: %+v", got)
	}
}
