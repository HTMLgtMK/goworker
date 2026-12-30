package config

import "testing"

func TestDefaultMemoryServiceUsesServiceBackend(t *testing.T) {
	memory := DefaultMemory()
	if memory.Backend != MemoryBackendService {
		t.Fatalf("backend = %q, want service", memory.Backend)
	}
	if memory.Service.Automatic {
		t.Fatal("automatic processing enabled by default")
	}
	if memory.Service.HTTP.Enabled {
		t.Fatal("HTTP management enabled by default")
	}
	if memory.Service.ProviderName != "" || memory.Service.Model != "" {
		t.Fatalf("background provider defaults = %q/%q, want unset", memory.Service.ProviderName, memory.Service.Model)
	}
	if memory.Service.IdleSeconds != 1800 || memory.Service.ExtractTokens != 8000 ||
		memory.Service.ConsolidateIdleSeconds != 300 || memory.Service.DailyTokens != 40000 ||
		memory.Service.JobTimeoutSeconds != 30 || memory.Service.MaxAttempts != 3 {
		t.Fatalf("service defaults = %+v", memory.Service)
	}
}

func TestMemoryConfigValidateWithLLMRejectsUnknownAutomaticProviderOrModel(t *testing.T) {
	for _, tc := range []struct {
		name         string
		providerName string
		model        string
	}{
		{name: "unknown provider", providerName: "missing-provider", model: "gpt-4o"},
		{name: "unknown model", providerName: "openai", model: "missing-model"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory := DefaultMemory()
			memory.Backend = MemoryBackendService
			memory.Service.Automatic = true
			memory.Service.ProviderName = tc.providerName
			memory.Service.Model = tc.model

			if err := memory.ValidateWithLLM(DefaultLLM()); err == nil {
				t.Fatalf("automatic memory config with unregistered %s %q/%q was accepted", tc.name, tc.providerName, tc.model)
			}
		})
	}
}

func TestDefaultMemoryConfigValidateWithLLMRemainsDisabled(t *testing.T) {
	memory := DefaultMemory()
	if err := memory.ValidateWithLLM(DefaultLLM()); err != nil {
		t.Fatalf("validate disabled default memory config: %v", err)
	}
}

func TestMemoryConfigValidation(t *testing.T) {
	valid := DefaultMemory()
	if err := valid.Validate(); err != nil {
		t.Fatalf("validate default memory config: %v", err)
	}

	automatic := valid
	automatic.Backend = "service"
	automatic.Service.Automatic = true
	if err := automatic.Validate(); err == nil {
		t.Fatal("automatic processing without an explicit provider/model was accepted")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*MemoryConfig)
	}{
		{name: "unknown backend", mutate: func(c *MemoryConfig) { c.Backend = "other" }},
		{name: "negative idle", mutate: func(c *MemoryConfig) { c.Service.IdleSeconds = -1 }},
		{name: "zero daily budget", mutate: func(c *MemoryConfig) { c.Service.DailyTokens = 0 }},
		{name: "HTTP without token file", mutate: func(c *MemoryConfig) { c.Service.HTTP.Enabled = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := DefaultMemory()
			tc.mutate(&candidate)
			if err := candidate.Validate(); err == nil {
				t.Fatal("invalid memory config was accepted")
			}
		})
	}

	manual := valid
	manual.Backend = "service"
	manual.Service.Automatic = false
	if err := manual.Validate(); err != nil {
		t.Fatalf("manual service mode without a background provider: %v", err)
	}

	configured := automatic
	configured.Service.ProviderName = "memory-provider"
	configured.Service.Model = "memory-model"
	if err := configured.Validate(); err != nil {
		t.Fatalf("validate explicitly configured automatic service: %v", err)
	}
}
