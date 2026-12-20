package service

import (
	"context"
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-memory/consolidation"
	"github.com/tinguo/goworker/ai-memory/extractor"
)

type captureMemoryProvider struct {
	request *core.ChatRequest
}

func (p *captureMemoryProvider) Name() string  { return "test" }
func (p *captureMemoryProvider) Model() string { return "test-model" }

func (p *captureMemoryProvider) Chat(_ context.Context, request *core.ChatRequest) (*core.ChatResponse, error) {
	copy := *request
	p.request = &copy
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Content: `{"assertions":[]}`}}}}, nil
}

func (*captureMemoryProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("stream is not used")
}

func TestMemoryProviderAdaptersForwardOutputBudget(t *testing.T) {
	t.Run("extractor", func(t *testing.T) {
		provider := &captureMemoryProvider{}
		adapter := memoryModelProvider{provider: provider}
		_, err := adapter.Extract(context.Background(), extractor.ProviderRequest{MaxOutputTokens: 137})
		if err != nil {
			t.Fatal(err)
		}
		if provider.request.MaxTokens != 137 {
			t.Fatalf("max tokens = %d, want 137", provider.request.MaxTokens)
		}
	})

	t.Run("consolidation", func(t *testing.T) {
		provider := &captureMemoryProvider{}
		adapter := memoryModelProvider{provider: provider}
		_, err := adapter.Consolidate(context.Background(), consolidation.ProviderRequest{
			Candidates:      []consolidation.ProjectedCandidate{{Alias: "c1", Kind: "preference", Field: "response_language", Value: "English"}},
			MaxOutputTokens: 211,
		})
		if err != nil {
			t.Fatal(err)
		}
		if provider.request.MaxTokens != 211 {
			t.Fatalf("max tokens = %d, want 211", provider.request.MaxTokens)
		}
	})
}
