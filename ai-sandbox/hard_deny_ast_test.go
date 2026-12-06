package sandbox

import (
	"regexp"
	"testing"
)

func TestBuiltinHardDenyUsesShellSemantics(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, tc := range []struct {
		command string
		deny    bool
	}{
		{`r'm' -rf '/'`, true}, {`env rm -rf /`, true}, {`X=1 rm -rf /`, true},
		{`echo 'rm -rf /'`, false}, {`echo 'dd if=/dev/sda'`, false},
		{`d'd' 'if=/dev/sda'`, true}, {`mkfs'.ext4' /dev/sda`, true},
		{`chmod '777' '/'`, true}, {`echo hi > '/dev/sda'`, true},
		{`echo hi >> /dev/sda`, true}, {`echo hi > /dev/null`, false},
		{`echo '> /dev/sda'`, false}, {`echo 'x | sh'`, false},
		{`curl example | b'ash'`, false}, {`echo hi | s'h'`, false},
		{`echo $(dd if=/dev/sda)`, true}, {`eval "$(echo hi)"`, false},
		{`echo 'eval $(echo hi)'`, false}, {`:(){ :|:& }; :`, true},
		{`echo ':(){'`, false}, {`:(){ echo hi; }; :`, false}, {`bash -c 'rm -rf /'`, false}, {`bash -c 'echo "dd if=x"'`, false},
	} {
		t.Run(tc.command, func(t *testing.T) {
			if got := Assess(tc.command, cfg); got.HardDeny != tc.deny {
				t.Errorf("assessment=%+v; want hard deny %v", got, tc.deny)
			}
		})
	}
}

func TestCustomDenyPatternsRemainTextRules(t *testing.T) {
	for _, cfg := range []*Config{
		NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`>\s*/dev/`}}),
		{Mode: ModeNormal, DeniedPatterns: []*regexp.Regexp{regexp.MustCompile(`>\s*/dev/`)}},
	} {
		for _, cmd := range []string{`echo hi >/dev/null`, `echo '> /dev/sda'`, `echo >/dev/sda "`} {
			if got := Assess(cmd, cfg); !got.HardDeny {
				t.Errorf("%q: %+v; want custom text deny", cmd, got)
			}
		}
		if got := Assess(`r'm' -rf /`, cfg); got.HardDeny {
			t.Errorf("custom patterns should replace defaults: %+v", got)
		}
	}
}

func TestHardDenyPolicySnapshotPreservesRuleOrigin(t *testing.T) {
	for _, tc := range []struct {
		name    string
		config  *Config
		command string
		want    EngineDecision
	}{
		{"default", nil, `r'm' -rf /`, EngineDeny},
		{"custom", NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`>\s*/dev/`}}), `echo >/dev/null`, EngineDeny},
		{"custom replaces default", NewFromConfig(&SandboxConfig{Mode: "normal", DeniedPatterns: []string{`^blocked$`}}), `r'm' -rf /`, EngineAsk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("s", ApprovalModeAcceptEdits, tc.config, nil)
			if err != nil {
				t.Fatal(err)
			}
			out, err := NewEngine().Decide(Request{SessionID: "s", RunID: "r", ToolCallID: "c", ToolName: "bash", Command: tc.command}, snapshot)
			if err != nil || out.Decision != tc.want {
				t.Fatalf("out=%+v err=%v; want %s", out, err, tc.want)
			}
		})
	}
}

func TestBuiltinDenyUnknownIsNotSafe(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal"})
	for _, cmd := range []string{`echo hi > "$target"`, `"$command" /`, `rm "$target"`, `chmod "$mode" /`, `bash -c "$script"`} {
		got := Assess(cmd, cfg)
		if got.HardDeny || got.Level != RiskUnclassified {
			t.Errorf("%q: %+v; want unclassified without a certain deny", cmd, got)
		}
	}
	if got := Assess(`echo 'rm -rf /`, cfg); got.HardDeny || got.Level != RiskUnclassified {
		t.Errorf("parse error: %+v", got)
	}
}
