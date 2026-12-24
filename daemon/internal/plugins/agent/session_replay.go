package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

// SubscribeSessionHistory pairs the same persisted active message view used
// by session/load with the matching event cursor. Idle sessions use their gate;
// active managed Runs expose their pre-run boundary and replay in-flight events
// without waiting for completion (including a Run waiting for client approval).
// A message is therefore displayed from history or from events, never both.
func (p *AgentPlugin) SubscribeSessionHistory(ctx context.Context, sessionID string) ([]core.Message, agentcontrol.AttachResult, error) {
	if !p.inFlight.enter() {
		return nil, agentcontrol.AttachResult{}, errAgentStopping
	}
	defer p.inFlight.exit()
	rt := p.RouteSession(sessionID)
	if rt == nil {
		return nil, agentcontrol.AttachResult{}, boundSessionUnknownErr(sessionID)
	}
	// Reject missing persisted history before waiting on the runtime. The
	// post-acquire lookup below still protects against runtime replacement.
	if p.storeFor(rt) == nil {
		return nil, agentcontrol.AttachResult{}, fmt.Errorf("resume: persisted history unavailable")
	}
	boundary, release, err := rt.AcquireHistoryBoundary(ctx)
	if errors.Is(err, runtimeagent.ErrHistoryBoundaryUnavailable) {
		return nil, agentcontrol.AttachResult{}, fmt.Errorf("resume: %w: %w", agentcontrol.ErrEventStreamUnavailable, err)
	}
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
	var history []core.Message
	var res agentcontrol.AttachResult
	if boundary.View != nil {
		history = boundary.View()
		res, err = p.SubscribeEvents(sessionID, boundary.AfterSeq)
	} else {
		history = store.ActiveView()
		res, err = p.SubscribeLiveEvents(sessionID)
	}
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
