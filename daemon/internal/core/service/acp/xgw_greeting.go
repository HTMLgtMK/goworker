package acp

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func (h *FrontendHandler) xgwGreetingGenerate(ctx context.Context, params json.RawMessage) (any, error) {
	if h.greetingSource == nil {
		return nil, xgwNotAvailableError(xgwprotocol.MethodGreetingGenerate)
	}
	var req xgwprotocol.XGreetingGenerateParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("greeting: invalid params")
	}
	if strings.TrimSpace(req.DraftID) == "" || len(req.DraftID) > 128 || len(req.Locale) > 40 || len(req.Timezone) > 100 || len(req.CWD) > 4096 {
		return nil, xgwError("greeting: invalid draftId, locale, timezone or cwd")
	}
	id, value, err := h.greetingSource.GenerateDraftGreeting(ctx, h.connectionID, model.DraftGreetingRequest{
		DraftID: req.DraftID, CWD: req.CWD, Locale: req.Locale, Timezone: req.Timezone,
	})
	if err != nil {
		return nil, xgwError("greeting: %v", err)
	}
	return xgwprotocol.XGreetingGenerateResult{GreetingID: id, Greeting: greetingToWire(value)}, nil
}

func (h *FrontendHandler) xgwSessionGreetingGet(_ context.Context, params json.RawMessage) (any, error) {
	if h.greetingSource == nil {
		return nil, xgwNotAvailableError(xgwprotocol.MethodSessionGreetingGet)
	}
	var req xgwprotocol.XSessionGreetingGetParams
	if err := json.Unmarshal(params, &req); err != nil || strings.TrimSpace(req.SessionID) == "" {
		return nil, xgwError("greeting: sessionId is required")
	}
	value, err := h.greetingSource.GetSessionGreeting(req.SessionID)
	if err != nil {
		return nil, xgwError("greeting: %v", err)
	}
	var wire *xgwprotocol.XGreeting
	if value != nil {
		g := greetingToWire(*value)
		wire = &g
	}
	return xgwprotocol.XSessionGreetingGetResult{Greeting: wire}, nil
}

func greetingToWire(value session.GreetingState) xgwprotocol.XGreeting {
	return xgwprotocol.XGreeting{Text: value.Text, Suggestions: append([]string{}, value.Suggestions...), GeneratedAt: value.GeneratedAt, Source: value.Source}
}
