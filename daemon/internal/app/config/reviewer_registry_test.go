package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

func TestReviewerRegistryConfigRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := Default()
	provider := cfg.LLM.Providers["openai"]
	provider.Models["review-model"] = runtimeconfig.ModelConfig{}
	cfg.LLM.Providers["openai"] = provider
	cfg.Reviewer = runtimeconfig.ReviewerConfig{ProviderName: "openai", Model: "review-model"}
	if err := Save(cfg, path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "  provider:\n") {
		t.Fatalf("unexpected inline reviewer provider in saved YAML: %s", data)
	}
	loaded := Load(path)
	if loaded == nil || loaded.Reviewer.ProviderName != "openai" || loaded.Reviewer.Model != "review-model" {
		t.Fatalf("reviewer config did not survive round trip: %+v", loaded)
	}
	delete(cfg.LLM.Providers["openai"].Models, "review-model")
	if err := Save(cfg, path); err == nil {
		t.Fatal("Save accepted missing reviewer model")
	}
	if err := os.WriteFile(path, []byte("reviewer:\n  provider_name: missing\n  model: review-model\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if Load(path) != nil {
		t.Fatal("Load accepted missing reviewer provider")
	}
}
