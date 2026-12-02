package agent

import (
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestRuntimeSecurityRevisionLifecycle(t *testing.T) {
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rt := NewSessionRuntime("test", NewSession(SessionDeps{SecurityStore: store}))
	state, err := rt.SecurityState()
	if err != nil || state.ApprovalMode != session.ApprovalModeManual || state.Revision != 0 {
		t.Fatalf("initial state = %+v, err = %v", state, err)
	}
	state, err = rt.SetApprovalModeAtRevision(0, session.ApprovalModeAuto)
	if err != nil || state.ApprovalMode != session.ApprovalModeAuto || state.Revision != 1 {
		t.Fatalf("mode state = %+v, err = %v", state, err)
	}
	if _, err = rt.SetApprovalModeAtRevision(0, session.ApprovalModeManual); err == nil {
		t.Fatal("stale mode revision succeeded")
	}
	rule := securityTestScopedRule()
	state, added, err := rt.AddScopedRuleAtRevision(rule, 1)
	if err != nil || !added || len(state.Rules) != 1 || state.Revision != 2 {
		t.Fatalf("grant state = %+v, added = %t, err = %v", state, added, err)
	}
	if _, _, err = rt.AddScopedRuleAtRevision(rule, 1); err == nil {
		t.Fatal("stale grant revision succeeded")
	}
	if _, err = rt.RevokeScopedRuleAtRevision(rule.ID, 1); err == nil {
		t.Fatal("stale revoke revision succeeded")
	}
	state, err = rt.RevokeScopedRuleAtRevision(rule.ID, 2)
	if err != nil || len(state.Rules) != 0 || state.Revision != 3 {
		t.Fatalf("revoke state = %+v, err = %v", state, err)
	}
	if err := rt.SetApprovalMode(session.ApprovalModeManual); err != nil {
		t.Fatal(err)
	}
	if err := rt.SetApprovalMode("invalid"); !errors.Is(err, ErrInvalidApprovalMode) {
		t.Fatalf("invalid mode: %v", err)
	}
	if err := rt.RevokeScopedRule("missing"); err == nil {
		t.Fatal("missing grant revoke succeeded")
	}
}

func TestRuntimeMemorySecurityModeAndPersistentGrants(t *testing.T) {
	rt := NewSessionRuntime("test", NewSession(SessionDeps{}))
	state, err := rt.SecurityState()
	if err != nil || state.ApprovalMode != session.ApprovalModeManual || state.Revision != 0 {
		t.Fatalf("initial state = %+v, error = %v", state, err)
	}
	state, err = rt.SetApprovalModeAtRevision(0, session.ApprovalModeAuto)
	if err != nil || state.ApprovalMode != session.ApprovalModeAuto || state.Revision != 1 {
		t.Fatalf("mode state = %+v, error = %v", state, err)
	}
	if _, err := rt.SetApprovalModeAtRevision(0, session.ApprovalModeManual); !errors.Is(err, session.ErrSecurityRevisionConflict) {
		t.Fatalf("stale revision error = %v", err)
	}
	if err := rt.SetApprovalMode(session.ApprovalModeManual); err != nil {
		t.Fatalf("set manual: %v", err)
	}
	if _, _, err := rt.AddScopedRuleAtRevision(securityTestScopedRule(), 0); !errors.Is(err, ErrSecurityPersistenceUnavailable) {
		t.Fatalf("grant error = %v", err)
	}
	if _, err := rt.RevokeScopedRuleAtRevision("rule", 0); !errors.Is(err, ErrSecurityPersistenceUnavailable) {
		t.Fatalf("revision revoke error = %v", err)
	}
	if err := rt.RevokeScopedRule("rule"); !errors.Is(err, ErrSecurityPersistenceUnavailable) {
		t.Fatalf("revoke error = %v", err)
	}
}
