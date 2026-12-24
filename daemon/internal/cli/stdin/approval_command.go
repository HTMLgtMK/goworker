package stdin

import (
	"fmt"
	"strings"

	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// Background approval uses the host's existing generic approval control surface,
// not the synchronous editor modal. Commands are local TUI input only: providing
// an approval command to the Agent/Engine would let a Run decide its own requests.
type sessionApprovalSource interface {
	PendingApprovals(string) ([]model.PendingApprovalInfo, error)
	ResolveApproval(string, string, string, hitl.Decision) error
}

func (f *StdinFrontend) approvalSource() sessionApprovalSource {
	value, _ := f.engine.Capability(model.SessionSourceCapability)
	source, _ := value.(sessionApprovalSource)
	return source
}

func formatPendingApproval(p model.PendingApprovalInfo) string {
	id := terminalText(p.RequestID)
	return fmt.Sprintf("\n⚠ Pending approval %s [%s] (%s)\n  %s\n  %s\n  /approval approve %s\n  /approval reject %s\n",
		id, terminalText(p.RiskLevel), terminalText(p.ToolName), terminalText(p.Command), terminalText(p.RiskReason), id, id)
}

func (f *StdinFrontend) handleApprovalCommand(line string) bool {
	args := strings.Fields(line)
	if len(args) == 0 || args[0] != "/approval" {
		return false
	}
	source := f.approvalSource()
	id := f.binding.Get()
	if source == nil || id == "" {
		f.Write("No selected session with approval control.\n")
		return true
	}
	if len(args) == 1 || (len(args) == 2 && args[1] == "list") {
		pending, err := source.PendingApprovals(id)
		if err != nil {
			f.Write(fmt.Sprintf("approval: %s\n", terminalText(err.Error())))
			return true
		}
		if len(pending) == 0 {
			f.Write("No pending approvals in this session.\n")
			return true
		}
		for _, p := range pending {
			if p.SessionID == id {
				f.Write(formatPendingApproval(p))
			}
		}
		return true
	}
	if len(args) != 3 || (args[1] != "approve" && args[1] != "reject") {
		f.Write("Usage: /approval [list|approve <request_id>|reject <request_id>]\n")
		return true
	}
	decision := hitl.Decision{Type: hitl.DecisionReject}
	if args[1] == "approve" {
		decision.Type = hitl.DecisionApprove
	}
	if err := source.ResolveApproval(id, f.connectionID, args[2], decision); err != nil {
		f.Write(fmt.Sprintf("approval: %s\n", terminalText(err.Error())))
	} else {
		f.Write(fmt.Sprintf("Approval %s: decision submitted (%s).\n", terminalText(args[2]), args[1]))
	}
	return true
}
