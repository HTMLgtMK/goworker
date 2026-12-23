package provider

import (
	"context"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
)

// ObserveInference starts one physical adapter call. Streaming callers transfer
// the span to the SSE reader, which owns completion even on cancellation.
func (p *BaseProvider) ObserveInference(ctx context.Context, req *core.ChatRequest, mode, providerType string) (context.Context, core.Observation) {
	model := req.Model
	if model == "" {
		model = p.Model()
	}
	return core.StartObservation(core.WithObserver(ctx, p.observer), core.Operation{
		Name: core.ObserveInference, Provider: p.Name(), ProviderType: providerType, Model: model, Mode: mode,
	})
}

func FinishInference(ctx context.Context, obs core.Observation, response *core.ChatResponse, err error) {
	if response != nil {
		obs.Usage(response.Usage)
		for _, choice := range response.Choices {
			if strings.TrimSpace(choice.Message.Content) != "" {
				obs.Mark(core.FirstText)
				break
			}
		}
	}
	outcome := core.ObservationOutcome(err)
	if ctx.Err() != nil {
		outcome = core.ObservationOutcome(ctx.Err())
	} else if err == nil {
		// Transport success isn't a valid model response if no usable choice exists.
		if response == nil || len(response.Choices) == 0 {
			outcome = core.OutcomeError
		} else if response.Choices[0].Message.Content == "" && len(response.Choices[0].Message.ToolCalls) == 0 {
			outcome = core.OutcomeError
		}
	}
	obs.End(outcome)
}
