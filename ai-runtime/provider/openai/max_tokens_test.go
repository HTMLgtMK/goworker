package openai

import (
	"net/http"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

func TestBuildChatRequestUsesPerRequestMaxTokens(t *testing.T) {
	provider := NewProvider("openai", "http://example.test/v1", "", "model", http.DefaultClient)
	request := provider.buildChatRequest(&core.ChatRequest{Model: "model", MaxTokens: 73})
	if request.MaxTokens != 73 {
		t.Fatalf("max tokens = %d, want 73", request.MaxTokens)
	}
}
