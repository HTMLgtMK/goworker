package service

import (
	"fmt"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// handleApprovalMode changes only the selected session, or the local unbound draft.
func (p *AgentPlugin) handleApprovalMode(ctx *model.Context, mode session.ApprovalMode) error {
	if ctx == nil || ctx.Ctx == nil || len(ctx.Args) != 0 {
		return fmt.Errorf("usage: /%s", mode)
	}
	binding := agentcontrol.BindingFromCtx(ctx.Ctx)
	clientID := agentcontrol.SecurityClientIDFromCtx(ctx.Ctx)
	if binding == nil || clientID == "" {
		return fmt.Errorf("approval mode: session and connection required")
	}
	id := binding.Get()
	if id == "" {
		if agentcontrol.ClientIDFromCtx(ctx.Ctx) != "" || !binding.SetDraftApprovalMode(mode) {
			return fmt.Errorf("approval mode: draft is unavailable")
		}
		ctx.Writer(fmt.Sprintf("Draft approval mode: %s (applies when the session is created)\n", mode))
		return nil
	}
	if p.control == nil || p.RouteSession(id) == nil {
		return fmt.Errorf("approval mode: selected session is unavailable")
	}
	// A local CLI may claim a free lease but never silently takes over another client.
	if agentcontrol.ClientIDFromCtx(ctx.Ctx) == "" && !p.control.AcquireControlIfFree(id, clientID) {
		return fmt.Errorf("approval mode: control lease held by another connection; use /security take-control to take over")
	}
	state, err := p.GetSecurityState(id, clientID)
	if err != nil {
		return fmt.Errorf("approval mode: %w", err)
	}
	state, err = p.SetApprovalModeAtRevision(id, clientID, state.Revision, mode)
	if err != nil {
		return fmt.Errorf("approval mode: %w", err)
	}
	ctx.Writer(fmt.Sprintf("Session %s approval mode: %s (effective next run, revision %d)\n", id, mode, state.Revision))
	return nil
}
