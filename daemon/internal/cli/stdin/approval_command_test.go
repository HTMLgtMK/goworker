package stdin

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type approvalTestSource struct {
	mu       sync.Mutex
	pending  []model.PendingApprovalInfo
	decision hitl.Decision
}

func (s *approvalTestSource) PendingApprovals(sessionID string) ([]model.PendingApprovalInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result []model.PendingApprovalInfo
	for _, p := range s.pending {
		if p.SessionID == sessionID {
			result = append(result, p)
		}
	}
	return result, nil
}

func (s *approvalTestSource) ResolveApproval(sessionID, clientID, requestID string, decision hitl.Decision) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range s.pending {
		if p.SessionID == sessionID && p.RequestID == requestID {
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			s.decision = decision
			return nil
		}
	}
	return errors.New("request not in selected session")
}

func TestBackgroundApprovalNoticeAndLocalDecision(t *testing.T) {
	source := &approvalTestSource{pending: []model.PendingApprovalInfo{
		{SessionID: "selected", RequestID: "request-a", ToolName: "bash", Command: "inspect data", RiskLevel: "high", RiskReason: "test risk"},
		{SessionID: "other", RequestID: "request-b", Command: "different session"},
	}}
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := eng.RegisterCapability(model.SessionSourceCapability, source); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.binding.Set("selected")
	var output bytes.Buffer
	f.stream.out, f.stream.errOut = &output, &output
	s := &sessionEventStream{sessionID: "selected", integrity: func() string { return agent.ReplayIntegrityUnknown }}
	f.checkSessionSignals(s, true)
	f.checkSessionSignals(s, true)
	got := stripANSI(output.String())
	if strings.Count(got, "Pending approval request-a") != 1 || !strings.Contains(got, "inspect data") || !strings.Contains(got, "test risk") ||
		strings.Contains(got, "request-b") || strings.Contains(got, "history incomplete") {
		t.Fatal(got)
	}
	// No Agent-callable command exists, and another session's ID cannot be
	// resolved through the TUI. Unknown integrity is not a corruption warning.
	if f.handleApprovalCommand("some ordinary message") {
		t.Fatal("ordinary input intercepted")
	}
	for _, command := range eng.Commands() {
		if command.Name == "/approval" {
			t.Fatal("approval exposed as Agent-callable command")
		}
	}
	if !f.handleApprovalCommand("/approval approve request-b") || source.decision.Type != "" {
		t.Fatal("cross-session decision accepted")
	}
	if !f.handleApprovalCommand("/approval approve request-a") || source.decision.Type != hitl.DecisionApprove {
		t.Fatal("decision not delivered")
	}
	f.checkSessionSignals(s, true)
	if len(s.announced) != 0 {
		t.Fatal("resolved request remained announced")
	}
	f.handleApprovalCommand("/approval")
	if !strings.Contains(output.String(), "No pending approvals") {
		t.Fatal(output.String())
	}
}
