package sandbox

import "testing"

func TestCommandSemanticsOptionAggregation(t *testing.T) {
	cfg := NewFromConfig(&SandboxConfig{Mode: "normal", SafeCommands: []string{"go", "git", "curl", "wget", "find"}})
	cases := []struct {
		command string
		level   RiskLevel
		effects []Effect
	}{
		{"go env --unknown -w X=Y", RiskUnclassified, []Effect{EffectFileWrite}},
		{"go env -w X=Y --unknown", RiskUnclassified, []Effect{EffectFileWrite}},
		{"git push --unknown --force origin main", RiskElevated, []Effect{EffectDestructive, EffectFileWrite}},
		{"git branch -D --unknown main", RiskElevated, []Effect{EffectDestructive}},
		{"git log --output=out --unknown", RiskUnclassified, []Effect{EffectFileWrite}},
		{"find . -delete -fprint out", RiskUnclassified, []Effect{EffectDestructive}},
		{"curl --unknown -o out https://example.com", RiskMedium, []Effect{EffectFileWrite}},
		{"curl -sLo out https://example.com", RiskMedium, []Effect{EffectFileWrite, EffectNetwork}},
		{"curl --request POST https://example.com", RiskMedium, []Effect{EffectNetwork}},
		{"curl --header '-o out' https://example.com", RiskMedium, []Effect{EffectNetwork, EffectFileWrite}},
		{"wget -qO out https://example.com", RiskMedium, []Effect{EffectFileWrite}},
		{"wget --location https://example.com", RiskMedium, []Effect{EffectFileWrite}},
	}
	for _, tc := range cases {
		t.Run(tc.command, func(t *testing.T) {
			got := Assess(tc.command, cfg)
			if got.Level != tc.level {
				t.Errorf("level = %v, want %v", got.Level, tc.level)
			}
			for _, effect := range tc.effects {
				if !got.Effects.Has(effect) {
					t.Errorf("effects = %v, missing %v", got.Effects.Names(), effect)
				}
			}
		})
	}
}
