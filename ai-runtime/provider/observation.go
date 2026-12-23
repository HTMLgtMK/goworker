package provider

import (
	"context"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
)

// ObserveInference starts one physical adapter call. Streaming callers transfer
// the span to the SSE reader, which owns completion even on cancellation.
func (p *BaseProvider) ObserveInference(ctx context.Context, req *core.ChatRequest, mode, providerType string) (context.Context, observe.Observation) {
	model := req.Model
	if model == "" {
		model = p.Model()
	}
	return observe.StartObservation(observe.WithObserver(ctx, p.observer), observe.Operation{
		Name: observe.ObserveInference, Provider: p.Name(), ProviderType: providerType, Model: model, Mode: mode,
	})
}

func FinishInference(ctx context.Context, obs observe.Observation, response *core.ChatResponse, err error) {
	if response != nil {
		obs.Usage(response.Usage)
		for _, choice := range response.Choices {
			if strings.TrimSpace(choice.Message.Content) != "" {
				obs.Mark(observe.FirstText)
				break
			}
		}
	}
	outcome := core.OutcomeFromError(err)
	if ctx.Err() != nil {
		outcome = core.OutcomeFromError(ctx.Err())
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
