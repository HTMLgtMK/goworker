package service

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const securityUsage = "usage: /security status | take-control | release | mode <manual|accept_edits|auto> [revision] | rules | revoke <rule-id> <revision> | legacy | import <revision> <legacy-id>..."

func (p *AgentPlugin) handleSecurity(ctx *model.Context) error {
	if ctx == nil || ctx.Ctx == nil {
		return fmt.Errorf("security: CLI context required")
	}
	if len(ctx.Args) == 0 || (len(ctx.Args) == 1 && ctx.Args[0] == "help") {
		ctx.Writer(securityUsage + "\n")
		return nil
	}
	clientID := agentcontrol.CLISecurityClientIDFromCtx(ctx.Ctx)
	binding := agentcontrol.BindingFromCtx(ctx.Ctx)
	if clientID == "" || binding == nil {
		return fmt.Errorf("security: local CLI session and connection required")
	}
	if len(ctx.Args) == 2 && ctx.Args[0] == "mode" && binding.Get() == "" {
		mode := session.ApprovalMode(ctx.Args[1])
		if mode != session.ApprovalModeManual && mode != session.ApprovalModeAcceptEdits && mode != session.ApprovalModeAuto {
			return fmt.Errorf("%s", securityUsage)
		}
		if !binding.SetDraftApprovalMode(mode) {
			return fmt.Errorf("security: draft is unavailable")
		}
		ctx.Writer(fmt.Sprintf("Draft approval mode: %s (applies when the session is created)\n", mode))
		return nil
	}
	id := binding.Get()
	if id == "" || p.control == nil || p.RouteSession(id) == nil {
		return fmt.Errorf("security: selected session is unavailable")
	}
	a := ctx.Args
	switch a[0] {
	case "take-control", "release":
		if len(a) != 1 {
			return fmt.Errorf("%s", securityUsage)
		}
		ctx.Writer("session control is available without acquiring a lease\n")
		return nil
	case "status", "rules":
		if len(a) != 1 {
			return fmt.Errorf("%s", securityUsage)
		}
		state, err := p.GetSecurityState(id, clientID)
		if err != nil {
			return fmt.Errorf("security: %w", err)
		}
		return writeSecurityJSON(ctx, map[string]any{"sessionId": id, "state": state})
	case "legacy":
		if len(a) != 1 {
			return fmt.Errorf("%s", securityUsage)
		}
		candidates, err := p.PreviewLegacyRules(id, clientID)
		if err != nil {
			return fmt.Errorf("security: %w", err)
		}
		return writeSecurityJSON(ctx, map[string]any{"sessionId": id, "candidates": candidates})
	case "mode", "revoke", "import":
		return p.handleSecurityMutation(ctx, id, clientID)
	default:
		return fmt.Errorf("%s", securityUsage)
	}
}

func (p *AgentPlugin) handleSecurityMutation(ctx *model.Context, id, clientID string) error {
	a := ctx.Args
	if len(a) < 3 || (a[0] != "import" && len(a) != 3) {
		return fmt.Errorf("%s", securityUsage)
	}
	revisionArg := a[2]
	if a[0] == "import" {
		revisionArg = a[1]
	}
	revision, err := strconv.ParseUint(revisionArg, 10, 64)
	if err != nil {
		return fmt.Errorf("security: invalid revision %q", revisionArg)
	}
	var state session.SecurityState
	switch a[0] {
	case "mode":
		state, err = p.SetApprovalModeAtRevision(id, clientID, revision, session.ApprovalMode(a[1]))
	case "revoke":
		state, err = p.RevokeScopedRuleAtRevision(id, clientID, a[1], revision)
	case "import":
		importedState, imported, importErr := p.ImportLegacyRules(id, clientID, revision, a[2:])
		if len(imported) > 0 {
			p.publishSessionSecurityUpdated(id, importedState.Revision)
			if writeErr := writeSecurityJSON(ctx, map[string]any{"sessionId": id, "state": importedState, "imported": imported}); writeErr != nil {
				return writeErr
			}
		}
		if importErr != nil {
			return fmt.Errorf("security: import may be partial; inspect current state: %w", importErr)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("security: %w", err)
	}
	return writeSecurityJSON(ctx, map[string]any{"sessionId": id, "state": state, "effective": "next run"})
}

func writeSecurityJSON(ctx *model.Context, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("security: format result: %w", err)
	}
	ctx.Writer(string(data) + "\n")
	return nil
}
