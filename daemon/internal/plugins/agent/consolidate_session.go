package service

import (
	"context"
	"fmt"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

// ConsolidateSession checkpoints one explicitly selected session without changing its binding.
func (p *AgentPlugin) ConsolidateSession(ctx context.Context, sessionID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if sessionID == "" {
		return sessionNotFoundErr(sessionID)
	}
	if !p.inFlight.enter() {
		return errAgentStopping
	}
	defer p.inFlight.exit()

	// Keep the runtime and store alive even if its frontend disconnects during the checkpoint.
	ref := "consolidate-" + session.NewSessionID()
	p.lifecycleMu.Lock()
	if p.manager.Get(sessionID) == nil {
		p.lifecycleMu.Unlock()
		return sessionNotFoundErr(sessionID)
	}
	p.control.BindSessionReference(ref, sessionID)
	p.lifecycleMu.Unlock()
	defer p.UnbindConnectionSession(ref, sessionID)

	binding := &agentcontrol.SessionBinding{}
	binding.Set(sessionID)
	return p.withSession(agentcontrol.WithBinding(ctx, binding), func(runCtx context.Context) error {
		s := p.boundSessionIn(runCtx)
		if s == nil {
			return sessionNotFoundErr(sessionID)
		}
		if p.memoryService != nil {
			return p.queueServiceCheckpoint(runCtx, sessionID)
		}
		if _, err := s.Consolidate(runCtx); err != nil {
			return fmt.Errorf("agent: consolidate session %q: %w", sessionID, err)
		}
		return nil
	})
}
