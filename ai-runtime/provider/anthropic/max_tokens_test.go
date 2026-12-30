package anthropic

import (
	"net/http"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

func TestBuildMessageRequestHonorsPerRequestMaxTokens(t *testing.T) {
	provider := NewProvider("anthropic", "http://example.test", "key", "model", http.DefaultClient, AnthropicAuthAPIKey, WithAnthropicMaxTokens(1024))

	request, err := provider.buildMessageRequest(&core.ChatRequest{Model: "model", MaxTokens: 73})
	if err != nil {
		t.Fatal(err)
	}
	if request.MaxTokens != 73 {
		t.Fatalf("max tokens = %d, want 73", request.MaxTokens)
	}

	request, err = provider.buildMessageRequest(&core.ChatRequest{Model: "model", MaxTokens: 2048})
	if err != nil {
		t.Fatal(err)
	}
	if request.MaxTokens != 1024 {
		t.Fatalf("max tokens = %d, want configured cap 1024", request.MaxTokens)
	}
}
