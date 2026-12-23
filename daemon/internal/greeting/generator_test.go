package greeting

import (
	"context"
	"fmt"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

type fakeProvider struct {
	response string
	request  *core.ChatRequest
}

func (*fakeProvider) Name() string  { return "test" }
func (*fakeProvider) Model() string { return "test" }
func (p *fakeProvider) Chat(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.request = req
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Content: p.response}}}}, nil
}
func (*fakeProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, fmt.Errorf("unexpected stream")
}

func TestGeneratorIsToolFreeAndValidatesOutput(t *testing.T) {
	provider := &fakeProvider{response: `{"text":" Good morning, GT! ","suggestions":["Continue project","Continue project","Read tests","Next","Extra"]}`}
	got, err := Generate(context.Background(), provider, "test", Context{Locale: "en", Profile: "GT"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Text != "Good morning, GT!" || len(got.Suggestions) != 3 || got.Source != "llm_greeting_api" {
		t.Fatalf("greeting: %+v", got)
	}
	req := provider.request
	if req.Stream || len(req.Tools) != 0 || len(req.Messages) != 2 || req.Messages[0].Role != "system" || req.Messages[1].Role != "user" {
		t.Fatalf("unexpected request: %+v", req)
	}
	for _, invalid := range []string{"hello", `{"text":""}`, `{"text":42}`} {
		provider.response = invalid
		if _, err := Generate(context.Background(), provider, "test", Context{}); err == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}
