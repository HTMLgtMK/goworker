package acpworker

import (
	"fmt"
	"net/http"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/observe"
	runtimeprovider "github.com/tinguo/goworker/ai-runtime/provider"
	runtimeanthropic "github.com/tinguo/goworker/ai-runtime/provider/anthropic"
	runtimeopenai "github.com/tinguo/goworker/ai-runtime/provider/openai"
)

// ProviderFactory 构造「按配置解析默认 provider」的工厂。
// daemon 的 agent 插件与 goworker acp worker 模式共用同一装配，
// 保证两种入口的协议适配行为一致。
func ProviderFactory(client *http.Client, observers ...observe.Observer) func(*runtimeconfig.Config) (core.Provider, error) {
	return func(cfg *runtimeconfig.Config) (core.Provider, error) {
		provider, model, err := cfg.LLM.ResolveCurrent()
		if err != nil {
			return nil, err
		}
		return newConfiguredProvider(client, cfg.LLM.Current.Provider, cfg.LLM.Current.Model, provider, model, observers...)
	}
}

// ReviewerProviderFactory creates an isolated reviewer provider from the explicit
// reviewer configuration, or from the current chat selection when it is omitted.
func ReviewerProviderFactory(client *http.Client, observers ...observe.Observer) func(*runtimeconfig.Config) (core.Provider, error) {
	return func(cfg *runtimeconfig.Config) (core.Provider, error) {
		if cfg == nil {
			return nil, fmt.Errorf("reviewer provider: runtime config is required")
		}
		if client == nil {
			return nil, fmt.Errorf("reviewer provider: HTTP client is required")
		}
		if err := cfg.Reviewer.Validate(); err != nil {
			return nil, err
		}
		if !cfg.Reviewer.Configured() {
			provider, model, err := cfg.LLM.ResolveCurrent()
			if err != nil {
				return nil, fmt.Errorf("reviewer: resolve current chat provider: %w", err)
			}
			return newConfiguredProvider(client, "reviewer", cfg.LLM.Current.Model, provider, model, observers...)
		}
		if cfg.Reviewer.ProviderName != "" {
			selection := cfg.LLM
			selection.Current = runtimeconfig.CurrentConfig{Provider: cfg.Reviewer.ProviderName, Model: cfg.Reviewer.Model}
			provider, model, err := selection.ResolveCurrent()
			if err != nil {
				return nil, fmt.Errorf("reviewer: %w", err)
			}
			return newConfiguredProvider(client, "reviewer", cfg.Reviewer.Model, provider, model, observers...)
		}
		provider, model, err := cfg.Reviewer.Resolve()
		if err != nil {
			return nil, err
		}
		return newConfiguredProvider(client, "reviewer", cfg.Reviewer.Model, provider, model, observers...)
	}
}

func newConfiguredProvider(client *http.Client, name, modelID string, provider runtimeconfig.ProviderConfig, model runtimeconfig.ModelConfig, observers ...observe.Observer) (core.Provider, error) {
	var result interface {
		core.Provider
		SetObserver(observe.Observer)
	}
	switch provider.Type {
	case runtimeconfig.ProviderTypeOpenAI:
		result = runtimeopenai.NewProvider(
			name,
			provider.Endpoint,
			provider.APIKey,
			modelID,
			client,
			runtimeopenai.WithThinkingOptions(runtimeprovider.ThinkingOptions{
				RequestMode: model.Thinking.RequestMode,
				Effort:      model.Thinking.Effort,
			}),
		)

	case runtimeconfig.ProviderTypeAnthropic:
		result = runtimeanthropic.NewProvider(
			name,
			provider.Endpoint,
			provider.APIKey,
			modelID,
			client,
			runtimeanthropic.AnthropicAuthType(provider.AuthType),
			runtimeanthropic.WithAnthropicMaxTokens(model.MaxTokens),
		)
	default:
		return nil, fmt.Errorf("unsupported provider type %q", provider.Type)
	}
	if len(observers) > 0 {
		result.SetObserver(observers[0])
	}
	return result, nil
}
