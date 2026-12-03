package agentcontrol

import (
	"errors"
	"fmt"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
)

// approval.go 是审批授权直转面。Service 经 SessionManager 查询 SDK 记录的审批归属并提交决策，
// 不直接触碰 ApprovalManager 内部状态。

// ErrApprovalOwnership indicates that the requested session differs from the recorded owner.
var ErrApprovalOwnership = errors.New("approval ownership mismatch: the approval belongs to a different session")

// ResolveApproval checks the server-recorded owner and submits the decision under the session guard.
func (s *Service) ResolveApproval(sessionID, clientID, requestID string, decision hitl.Decision) error {
	rt := s.route(sessionID)
	if rt == nil {
		return sessionNotFoundErr(sessionID)
	}
	return s.WithSessionGuard(sessionID, func() error {
		owner, ok := s.sessions.ApprovalOwner(requestID)
		if !ok {
			return fmt.Errorf("agent: approval %q: %w", requestID, runtimeagent.ErrApprovalUnknown)
		}
		if owner != rt.ID {
			return fmt.Errorf("agent: approval %q belongs to session %q, not %q: %w", requestID, owner, rt.ID, ErrApprovalOwnership)
		}
		return s.sessions.ResolveApproval(requestID, decision)
	})
}
