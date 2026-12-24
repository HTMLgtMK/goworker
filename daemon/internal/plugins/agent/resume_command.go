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
	if !p.inFlight.enter() {
		return errAgentStopping
	}
	if len(a) == 0 || a[0] == "list" {
		sessions := p.ListSessions()
		// The snapshot is independent of the plugin. Do not hold its shutdown
		// barrier while the user reads pages.
		p.inFlight.exit()
		if len(sessions) == 0 {
			ctx.Writer("No saved sessions.\n")
			return nil
		}
		list := model.PageList{Title: "Recent sessions (use /resume <session_id> to select):", PageSize: 5}
		for _, v := range sessions {
			marker := " "
			if v.SessionID == previous {
				marker = "*"
			}
			state := v.State
			if v.Archived {
				state = "archived; read-only"
			}
			list.Rows = append(list.Rows, fmt.Sprintf("%s %s  %q  [%s]  %s", marker, v.SessionID, v.Title, state, v.UpdatedAt))
		}
		if len(sessions) == maxListSessions {
			list.Footer = fmt.Sprintf("Showing the %d most recent sessions; an older session can still be selected by exact ID.", maxListSessions)
		}
		if ctx.Paginate != nil {
			return ctx.Paginate(ctx.Ctx, list)
		}
		// A noninteractive command caller has no input consumer. Keep the
		// first page available rather than entering a blocking prompt.
		ctx.Writer(list.Title + "\n")
		for _, row := range list.Rows[:min(list.PageSize, len(list.Rows))] {
			ctx.Writer(row + "\n")
		}
		if len(list.Rows) > list.PageSize {
			ctx.Writer("Interactive pagination unavailable; showing first 5 sessions.\n")
		}
		if list.Footer != "" {
			ctx.Writer(list.Footer + "\n")
		}
		return nil
	}
	defer p.inFlight.exit()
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
