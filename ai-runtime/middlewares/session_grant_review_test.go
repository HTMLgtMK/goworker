package middlewares

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

type grantRunContextKey struct{}

func TestRunGrantIsolationAndConcurrentReads(t *testing.T) {
	mw, _ := newSessionPolicyMiddlewareWithProvider(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, decisionTypeProvider{decision: hitl.DecisionApproveAlways})
	mw.autoIdentity = func(ctx context.Context) (string, string, bool) {
		runID, ok := ctx.Value(grantRunContextKey{}).(string)
		return "session-1", runID, ok
	}
	req := &hitl.InterruptRequest{ToolName: "bash", Command: "touch notes.txt", RiskLevel: sandbox.RiskMedium.String(), Effects: []string{"file_write"}}
	rule, err := sessionCommandRuleForRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), grantRunContextKey{}, "run-1")
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := mw.addRunGrant(ctx, req, rule); err != nil {
				t.Errorf("add grant: %v", err)
			}
			if _, err := mw.runPolicy("session-1", "run-1"); err != nil {
				t.Errorf("read policy: %v", err)
			}
		}()
	}
	wg.Wait()
	for _, tc := range []struct {
		sessionID, runID string
		wantRules        int
	}{
		{"session-1", "run-1", 1},
		{"session-1", "run-2", 0},
		{"session-2", "run-1", 0},
	} {
		policy, err := mw.runPolicy(tc.sessionID, tc.runID)
		if err != nil || len(policy.SessionRules()) != tc.wantRules {
			t.Errorf("policy %s/%s: rules=%v err=%v", tc.sessionID, tc.runID, policy.SessionRules(), err)
		}
	}
}

func TestSessionAllowAlwaysUnavailableForUnknownEffects(t *testing.T) {
	mw, bash := newSessionPolicyMiddlewareWithProvider(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, decisionTypeProvider{decision: hitl.DecisionApproveAlways})
	persisted := false
	mw.sessionAllowAlways = func(session.ScopedRule) error { persisted = true; return nil }
	ev, emitter := newToolEvent("bash", map[string]any{"command": "some_unknown_tool arg"})
	ev.ToolDef = &bash
	prepareTestPolicyEvent(t, mw, ev)
	mw.OnBeforeTool(ev)
	req, ok := interruptFor(t, emitter.tokens, "bash")
	if !ok || req.AllowAlways || req.AllowAlwaysPersistable || req.AllowAlwaysScopeTrusted {
		t.Fatalf("unknown-effects request exposed permanent authorization: %+v", req)
	}
	if ev.Abort == nil || persisted {
		t.Fatalf("stale allow-always response: abort=%v persisted=%v", ev.Abort, persisted)
	}
}

func TestSessionAllowAlwaysAppliesWithinRunOnlyAfterPersistence(t *testing.T) {
	for _, tc := range []struct {
		name       string
		persistErr error
		wantCalls  int
	}{
		{name: "persisted grant reused", wantCalls: 1},
		{name: "failed persistence not reused", persistErr: errors.New("disk error"), wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw, bash := newSessionPolicyMiddlewareWithProvider(t, sandbox.ModeNormal, sandbox.ApprovalModeManual, decisionTypeProvider{decision: hitl.DecisionApproveAlways})
			calls := 0
			mw.sessionAllowAlways = func(session.ScopedRule) error { calls++; return tc.persistErr }
			for i := 0; i < 2; i++ {
				ev, _ := newToolEvent("bash", map[string]any{"command": "touch notes.txt"})
				ev.ToolDef = &bash
				prepareTestPolicyEvent(t, mw, ev)
				mw.OnBeforeTool(ev)
				if (ev.Abort != nil) != (tc.persistErr != nil) {
					t.Fatalf("call %d: abort=%v, persistence error=%v", i, ev.Abort, tc.persistErr)
				}
			}
			if calls != tc.wantCalls {
				t.Fatalf("persist calls = %d, want %d", calls, tc.wantCalls)
			}
		})
	}
}
