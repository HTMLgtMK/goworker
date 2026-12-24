package service

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

const cronUsage = `Usage:
  /cron [list]                         list this session's schedules
  /cron show <id>                      show definition and revision
  /cron history <id>                   show execution history
  /cron pause <id> [revision]          pause future executions
  /cron resume <id> [revision]         resume future executions
  /cron run <id>                       trigger one execution now
  /cron delete <id> [revision]         delete schedule, retain history
  /cron help                           show this help
Create or update a schedule by asking the Agent in natural language.
`

// handleCron is a local CLI adapter over the same scheduler service as ACP and
// Agent tools. It never submits a model prompt or resolves a global session.
func (p *AgentPlugin) handleCron(ctx *model.Context) error {
	if ctx == nil || ctx.Ctx == nil {
		return fmt.Errorf("cron: CLI context required")
	}
	a := ctx.Args
	if len(a) == 1 && a[0] == "help" {
		ctx.Writer(cronUsage)
		return nil
	}
	binding := agentcontrol.BindingFromCtx(ctx.Ctx)
	if agentcontrol.CLISecurityClientIDFromCtx(ctx.Ctx) == "" || binding == nil {
		return fmt.Errorf("cron: local CLI session required")
	}
	s := p.Scheduler()
	if s == nil {
		return fmt.Errorf("cron: unavailable (persistent Agent required)")
	}
	if !s.Available() {
		return scheduler.ErrUnavailable
	}
	id := binding.Get()
	if id == "" {
		if len(a) == 0 || (len(a) == 1 && a[0] == "list") {
			ctx.Writer("No active session. Create one by submitting a prompt.\n")
			return nil
		}
		return fmt.Errorf("cron: selected session required")
	}
	rt, err := p.sessionRuntimeIn(ctx.Ctx)
	if err != nil {
		return err
	}
	if rt == nil || rt.ID != id {
		return fmt.Errorf("cron: selected session unavailable")
	}
	if len(a) == 0 || (len(a) == 1 && a[0] == "list") {
		schedules, err := s.List(id)
		if err != nil {
			return err
		}
		if len(schedules) == 0 {
			ctx.Writer("No scheduled tasks in this session.\n")
			return nil
		}
		for _, v := range schedules {
			state := "enabled"
			if !v.Enabled {
				state = "paused: " + v.PauseReason
			}
			next := "-"
			if v.Enabled && !v.NextRunAt.IsZero() {
				next = v.NextRunAt.Local().Format(time.RFC3339)
			} else if v.Enabled {
				state = "enabled; no future occurrence"
			}
			ctx.Writer(fmt.Sprintf("%s  %q  [%s]  next: %s  revision: %d\n", v.ID, v.Name, state, next, v.Revision))
		}
		return nil
	}
	if len(a) < 2 || len(a) > 3 {
		return fmt.Errorf("%s", cronUsage)
	}
	scheduleID := a[1]
	switch a[0] {
	case "show":
		if len(a) != 2 {
			return fmt.Errorf("%s", cronUsage)
		}
		v, err := s.Get(id, scheduleID)
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, v)
	case "history":
		if len(a) != 2 {
			return fmt.Errorf("%s", cronUsage)
		}
		v, err := s.Executions(id, scheduleID)
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, v)
	case "run", "pause", "resume", "delete":
	default:
		return fmt.Errorf("%s", cronUsage)
	}
	// CLI mutations follow the same session read-only boundary as ACP.
	if st := p.storeFor(rt); st == nil || st.Archived() {
		return fmt.Errorf("cron: selected session is read-only or not persistent")
	}
	if err := p.runtimeWorkspaceReadOnlyReason(rt); err != nil {
		return err
	}
	if a[0] == "run" {
		if len(a) != 2 {
			return fmt.Errorf("%s", cronUsage)
		}
		execution, err := s.RunNow(id, scheduleID, session.NewSessionID())
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, execution)
	}
	// Optional explicit revision is useful for scripts. Interactive commands
	// snapshot the latest revision and still use the service's CAS check.
	var revision uint64
	if len(a) == 3 {
		revision, err = strconv.ParseUint(a[2], 10, 64)
		if err != nil || revision == 0 {
			return fmt.Errorf("cron: invalid revision")
		}
	} else {
		v, err := s.Get(id, scheduleID)
		if err != nil {
			return err
		}
		revision = v.Revision
	}
	switch a[0] {
	case "pause":
		v, err := s.Pause(id, scheduleID, revision)
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, v)
	case "resume":
		v, err := s.Resume(ctx.Ctx, id, scheduleID, revision)
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, v)
	case "delete":
		v, err := s.Delete(id, scheduleID, revision)
		if err != nil {
			return err
		}
		return writeCronJSON(ctx, v)
	}
	return nil
}

func writeCronJSON(ctx *model.Context, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	ctx.Writer(string(data) + "\n")
	return nil
}
