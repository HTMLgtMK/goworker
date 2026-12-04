package config

import "testing"

func TestReviewerRegistrySelection(t *testing.T) {
	llm := DefaultLLM()
	provider := llm.Providers["openai"]
	provider.Models["review-model"] = ModelConfig{}
	llm.Providers["openai"] = provider
	valid := ReviewerConfig{ProviderName: "openai", Model: "review-model"}
	if err := valid.ValidateWithLLM(llm); err != nil {
		t.Fatalf("valid registry selection: %v", err)
	}
	if got := valid.EffectiveLimits(); got != (ReviewerLimits{15, 4096, 1024, 2}) {
		t.Fatalf("default limits = %+v", got)
	}
	custom := valid
	custom.TimeoutSeconds, custom.MaxInputBytes, custom.MaxOutputBytes, custom.MaxConcurrent = 30, 8192, 2048, 3
	if err := custom.ValidateWithLLM(llm); err != nil || custom.EffectiveLimits() != (ReviewerLimits{30, 8192, 2048, 3}) {
		t.Fatalf("custom limits = %+v, error = %v", custom.EffectiveLimits(), err)
	}
	if _, _, err := valid.Resolve(); err == nil {
		t.Fatal("registry selection resolved without an LLM registry")
	}
	for _, tc := range []struct {
		name string
		cfg  ReviewerConfig
	}{
		{"provider only", ReviewerConfig{ProviderName: "openai"}},
		{"model only", ReviewerConfig{Model: "review-model"}},
		{"missing provider", ReviewerConfig{ProviderName: "missing", Model: "review-model"}},
		{"missing model", ReviewerConfig{ProviderName: "openai", Model: "missing"}},
		{"mixed configuration", ReviewerConfig{ProviderName: "openai", Model: "review-model", Provider: ProviderConfig{Endpoint: "https://other.example"}}},
		{"partial limits", ReviewerConfig{ProviderName: "openai", Model: "review-model", MaxConcurrent: 3}},
		{"negative limits", ReviewerConfig{ProviderName: "openai", Model: "review-model", TimeoutSeconds: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.ValidateWithLLM(llm); err == nil {
				t.Fatalf("expected invalid configuration: %+v", tc.cfg)
			}
		})
	}
}
