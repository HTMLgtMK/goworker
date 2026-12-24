package service

import (
	"fmt"

	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const resumeUsage = "usage: /resume [list | <session_id>]"

// handleResume only changes the local CLI selection. Listing has no session
// creation or selection side effect; reloading requires an explicit stable ID.
func (p *AgentPlugin) handleResume(ctx *model.Context) error {
	if ctx == nil || ctx.Ctx == nil {
		return fmt.Errorf("resume: CLI context required")
	}
	binding := agentcontrol.BindingFromCtx(ctx.Ctx)
	clientID := agentcontrol.CLISecurityClientIDFromCtx(ctx.Ctx)
	if binding == nil || clientID == "" {
		return fmt.Errorf("resume: local CLI session required; ACP clients use session/load")
	}
	if !p.inFlight.enter() {
		return errAgentStopping
	}
	defer p.inFlight.exit()
	a := ctx.Args
	if len(a) > 1 {
		return fmt.Errorf("%s", resumeUsage)
	}
	if len(a) == 1 && a[0] == "help" {
		ctx.Writer(resumeUsage + "\n")
		return nil
	}
	if p.repo == nil {
		return fmt.Errorf("resume: session persistence unavailable")
	}
	previous := binding.Get()
	if len(a) == 0 || a[0] == "list" {
		sessions := p.ListSessions()
		if len(sessions) == 0 {
			ctx.Writer("No saved sessions.\n")
			return nil
		}
		ctx.Writer("Recent sessions (use /resume <session_id> to select):\n")
		for _, v := range sessions {
			marker := " "
			if v.SessionID == previous {
				marker = "*"
			}
			state := v.State
			if v.Archived {
				state = "archived; read-only"
			}
			ctx.Writer(fmt.Sprintf("%s %s  %q  [%s]  %s\n", marker, v.SessionID, v.Title, state, v.UpdatedAt))
		}
		if len(sessions) == maxListSessions {
			ctx.Writer(fmt.Sprintf("Showing the %d most recent sessions; an older session can still be selected by exact ID.\n", maxListSessions))
		}
		return nil
	}
	id := a[0]
	if id == previous {
		ctx.Writer(fmt.Sprintf("Session %s is already selected.\n", id))
		return nil
	}
	// Load and retain the target before changing the local selection. Failed
	// loads and cancellation leave the previous session and reference intact.
	_, committed, err := p.LoadBoundSessionForConnectionGuarded(id, "", clientID, func() bool { return ctx.Ctx.Err() == nil })
	if err != nil {
		return err
	}
	if !committed {
		if err := ctx.Ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("resume: session binding was not committed")
	}
	selected := false
	defer func() {
		if !selected {
			p.UnbindConnectionSession(clientID, id)
		}
	}()
	rt := p.RouteSession(id)
	if rt == nil {
		return fmt.Errorf("resume: target session unavailable")
	}
	if st := p.storeFor(rt); st == nil || st.Archived() {
		return fmt.Errorf("resume: target session is archived or unavailable for continuation")
	}
	if err := ctx.Ctx.Err(); err != nil {
		return err
	}
	binding.Set(id)
	selected = true
	if previous != "" {
		p.UnbindConnectionSession(clientID, previous)
	}
	// The TUI owns the presentation boundary and announces the new session
	// after detaching its previous event subscription.
	return nil
}
