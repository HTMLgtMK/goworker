package acpworker

import (
	"net/http"
	"strings"
	"testing"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

func TestReviewerProviderFactoryUsesIndependentReviewerConfig(t *testing.T) {
	cfg := &runtimeconfig.Config{LLM: runtimeconfig.DefaultLLM()}
	cfg.LLM.Current = runtimeconfig.CurrentConfig{Provider: "primary", Model: "primary-model"}
	cfg.LLM.Providers = map[string]runtimeconfig.ProviderConfig{
		"primary": {
			Type: runtimeconfig.ProviderTypeOpenAI, Endpoint: "https://primary.example/v1",
			Models: map[string]runtimeconfig.ModelConfig{"primary-model": {}},
		},
	}
	cfg.Reviewer = runtimeconfig.ReviewerConfig{
		Provider: runtimeconfig.ProviderConfig{
			Type: runtimeconfig.ProviderTypeAnthropic, Endpoint: "https://reviewer.example",
			APIKey: "reviewer-key", AuthType: runtimeconfig.AnthropicAuthBearer,
			Models: map[string]runtimeconfig.ModelConfig{"reviewer-model": {ContextWindow: 20000, MaxTokens: 2048}},
		},
		Model: "reviewer-model", TimeoutSeconds: 10, MaxInputBytes: 1024,
		MaxOutputBytes: 128, MaxConcurrent: 1,
	}

	provider, err := ReviewerProviderFactory(&http.Client{})(cfg)
	if err != nil {
		t.Fatalf("ReviewerProviderFactory: %v", err)
	}
	if provider.Name() != "reviewer" {
		t.Errorf("provider name = %q, want reviewer", provider.Name())
	}
	if provider.Model() != "reviewer-model" {
		t.Errorf("provider model = %q, want reviewer-model", provider.Model())
	}
	if strings.Contains(provider.Name(), "primary") || provider.Model() == cfg.LLM.Current.Model {
		t.Fatal("reviewer provider inherited primary provider selection")
	}
}

func TestReviewerProviderFactoryDoesNotFallBackToPrimary(t *testing.T) {
	cfg := &runtimeconfig.Config{LLM: runtimeconfig.DefaultLLM()}
	provider, err := ReviewerProviderFactory(&http.Client{})(cfg)
	if err == nil {
		t.Fatalf("ReviewerProviderFactory returned %T with unconfigured reviewer and configured primary LLM", provider)
	}
	if provider != nil {
		t.Fatalf("provider = %T, want nil on missing reviewer config", provider)
	}
	if !strings.Contains(err.Error(), "reviewer provider is not configured") {
		t.Fatalf("error = %v, want missing reviewer configuration", err)
	}
}

func TestReviewerProviderFactorySupportsOpenAIConfig(t *testing.T) {
	cfg := &runtimeconfig.Config{
		Reviewer: runtimeconfig.ReviewerConfig{
			Provider: runtimeconfig.ProviderConfig{
				Type: runtimeconfig.ProviderTypeOpenAI, Endpoint: "https://reviewer.example/v1",
				Models: map[string]runtimeconfig.ModelConfig{"reviewer-model": {}},
			},
			Model: "reviewer-model", TimeoutSeconds: 10, MaxInputBytes: 1024,
			MaxOutputBytes: 128, MaxConcurrent: 1,
		},
	}

	provider, err := ReviewerProviderFactory(&http.Client{})(cfg)
	if err != nil {
		t.Fatalf("ReviewerProviderFactory: %v", err)
	}
	if provider.Name() != "reviewer" || provider.Model() != "reviewer-model" {
		t.Fatalf("provider = %q/%q, want reviewer/reviewer-model", provider.Name(), provider.Model())
	}
}

func TestReviewerProviderFactoryRejectsNilHTTPClient(t *testing.T) {
	cfg := &runtimeconfig.Config{
		Reviewer: runtimeconfig.ReviewerConfig{
			Provider: runtimeconfig.ProviderConfig{
				Type: runtimeconfig.ProviderTypeOpenAI, Endpoint: "https://reviewer.example/v1",
				Models: map[string]runtimeconfig.ModelConfig{"reviewer-model": {}},
			},
			Model: "reviewer-model", TimeoutSeconds: 10, MaxInputBytes: 1024,
			MaxOutputBytes: 128, MaxConcurrent: 1,
		},
	}

	provider, err := ReviewerProviderFactory(nil)(cfg)
	if err == nil {
		t.Fatalf("ReviewerProviderFactory returned %T with nil HTTP client", provider)
	}
	if provider != nil {
		t.Fatalf("provider = %T, want nil when HTTP client is missing", provider)
	}
}

func TestReviewerProviderFactoryRejectsNilConfig(t *testing.T) {
	provider, err := ReviewerProviderFactory(&http.Client{})(nil)
	if err == nil {
		t.Fatalf("ReviewerProviderFactory returned %T for nil config", provider)
	}
	if provider != nil {
		t.Fatalf("provider = %T, want nil for nil config", provider)
	}
}
