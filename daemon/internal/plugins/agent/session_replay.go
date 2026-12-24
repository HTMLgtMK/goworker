package service

import (
	"context"
	"fmt"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

// SubscribeSessionHistory pairs the same persisted active message view used
// by session/load with a live subscription. Holding the existing session gate
// across the snapshot and cursor capture prevents a Run from both committing
// messages into history and replaying their deltas (or appearing in neither).
// No terminal rendering occurs under the gate. A bound client retains the runtime.
func (p *AgentPlugin) SubscribeSessionHistory(ctx context.Context, sessionID string) ([]core.Message, agentcontrol.AttachResult, error) {
	if !p.inFlight.enter() {
		return nil, agentcontrol.AttachResult{}, errAgentStopping
	}
	defer p.inFlight.exit()
	rt := p.RouteSession(sessionID)
	if rt == nil {
		return nil, agentcontrol.AttachResult{}, boundSessionUnknownErr(sessionID)
	}
	release, err := rt.AcquireRun(ctx)
	if err != nil {
		return nil, agentcontrol.AttachResult{}, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return nil, agentcontrol.AttachResult{}, err
	}
	if rt.Retired() || p.RouteSession(sessionID) != rt {
		return nil, agentcontrol.AttachResult{}, boundSessionUnknownErr(sessionID)
	}
	store := p.storeFor(rt)
	if store == nil {
		return nil, agentcontrol.AttachResult{}, fmt.Errorf("resume: persisted history unavailable")
	}
	history := store.ActiveView()
	res, err := p.SubscribeLiveEvents(sessionID)
	if err != nil {
		return nil, agentcontrol.AttachResult{}, err
	}
	if res.Runtime != rt {
		if res.Subscription != nil {
			_ = res.Subscription.Close()
		}
		return nil, agentcontrol.AttachResult{}, fmt.Errorf("resume: session changed during history snapshot")
	}
	return history, res, nil
}
