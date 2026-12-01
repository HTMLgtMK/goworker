package middlewares

import (
	"context"
	"fmt"

	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

// runPolicy overlays only grants made by this run, never concurrent control-plane edits.
func (mw *HITLMiddleware) runPolicy(sessionID, runID string) (sandbox.PolicySnapshot, error) {
	mw.runGrantsMu.RLock()
	grants := append([]sandbox.SessionAllowRule(nil), mw.runGrants[runGrantKey{sessionID, runID}]...)
	mw.runGrantsMu.RUnlock()
	if len(grants) == 0 {
		return mw.autoPolicy, nil
	}
	rules := append(mw.autoPolicy.SessionRules(), grants...)
	return sandbox.NewPolicySnapshot(mw.autoPolicy.SessionID(), mw.autoPolicy.ApprovalMode(), mw.autoPolicy.SandboxConfig(), rules)
}

func (mw *HITLMiddleware) addRunGrant(ctx context.Context, req *hitl.InterruptRequest, stored session.ScopedRule) error {
	if !mw.policyEnabled || mw.autoIdentity == nil {
		return fmt.Errorf("session policy is unavailable")
	}
	sessionID, runID, ok := mw.autoIdentity(ctx)
	if !ok || sessionID != mw.autoPolicy.SessionID() || runID == "" {
		return fmt.Errorf("run identity is unavailable")
	}
	allow, err := allowRuleForRequest(req)
	if err != nil || allow.Effects == 0 {
		return fmt.Errorf("session command grant is invalid")
	}
	grant := sandbox.SessionAllowRule{
		ID: stored.ID, SessionID: sessionID, ToolIdentity: "bash", Scope: "command_tokens",
		CommandTokens: append([]string(nil), allow.MatchTokens...), MaxRisk: allow.MaxRisk, Effects: allow.Effects,
	}
	key := runGrantKey{sessionID, runID}
	mw.runGrantsMu.Lock()
	defer mw.runGrantsMu.Unlock()
	if mw.runGrants == nil {
		mw.runGrants = make(map[runGrantKey][]sandbox.SessionAllowRule)
	}
	for _, existing := range mw.runGrants[key] {
		if existing.ID == grant.ID {
			return nil
		}
	}
	mw.runGrants[key] = append(mw.runGrants[key], grant)
	return nil
}
