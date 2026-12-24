package agent

import (
	"encoding/json"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

type inputSpy struct {
	beforeAgent, beforeModel []core.InputMetadata
}

func (*inputSpy) Name() string { return "input-spy" }
func (s *inputSpy) OnBeforeAgent(ev *core.BeforeAgentEvent) *core.MiddlewareResponse {
	s.beforeAgent = append(s.beforeAgent, ev.Input.Metadata)
	ev.Input.Content[0].Text = "middleware mutation"
	return nil
}
func (s *inputSpy) OnBeforeModel(ev *core.BeforeModelEvent) *core.MiddlewareResponse {
	s.beforeModel = append(s.beforeModel, ev.Input.Metadata)
	return nil
}

func TestAgentInputPerRunMetadataAndOrderedContent(t *testing.T) {
	provider := &captureProvider{}
	spy := &inputSpy{}
	a := NewAgent(provider, "system", testToolSet(t, nil), []core.Middleware{spy})
	inputs := []core.AgentInput{
		{
			Metadata: core.InputMetadata{Source: "scheduled", SourceID: "schedule", RequestID: "execution"},
			Content:  []core.ContentBlock{core.TextBlock("first"), core.TextBlock("second")},
		},
		core.TextInput("ordinary"),
	}
	for i, in := range inputs {
		tokens, msgs, err := a.Run(t.Context(), nil, in)
		if err != nil {
			t.Fatal(err)
		}
		for range tokens {
		}
		history := <-msgs
		wantText, _ := in.PlainText()
		user := history[1]
		if user.Role != "user" || user.Content != wantText || provider.lastReq.Messages[1].Content != wantText {
			t.Fatalf("run %d: %+v", i, user)
		}
		var metadata core.InputMetadata
		if err := json.Unmarshal(user.Custom[core.InputMetadataKey], &metadata); err != nil || metadata != in.Metadata {
			t.Fatalf("run %d: metadata %+v, err %v", i, metadata, err)
		}
		if spy.beforeAgent[i] != in.Metadata || spy.beforeModel[i] != in.Metadata {
			t.Fatalf("run %d: middleware did not receive input metadata", i)
		}
	}
}

func TestAgentInputRejectsUnsupportedBeforeProvider(t *testing.T) {
	provider := &captureProvider{}
	a := NewAgent(provider, "system", testToolSet(t, nil), nil)
	input := core.TextInput("text")
	input.Content = append(input.Content, core.ContentBlock{Type: "audio"})
	if tokens, messages, err := a.Run(t.Context(), nil, input); err == nil || tokens != nil || messages != nil || provider.lastReq != nil {
		t.Fatalf("unsupported input accepted: %v", err)
	}
}
