package agent

import (
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
)

type racingRuleStore struct {
	*memorySecurityStore
	duplicates int
	calls      int
}

func (s *racingRuleStore) AddScopedRule(rule session.ScopedRule) error {
	s.calls++
	if s.calls <= s.duplicates {
		return session.ErrScopedRuleExists
	}
	if s.calls > 10 {
		return errors.New("test: unbounded retry")
	}
	return s.memorySecurityStore.AddScopedRule(rule)
}

func TestAddScopedRuleRetriesConcurrentRevoke(t *testing.T) {
	store := &racingRuleStore{memorySecurityStore: newMemorySecurityStore(), duplicates: 1}
	s := NewSession(SessionDeps{SecurityStore: store})
	if err := s.AddScopedRule(securityTestScopedRule()); err != nil {
		t.Fatal(err)
	}
	if store.calls != 2 || len(store.SecurityState().Rules) != 1 {
		t.Fatalf("calls = %d, state = %+v", store.calls, store.SecurityState())
	}
}

func TestAddScopedRuleBoundsInconsistentStoreRetries(t *testing.T) {
	store := &racingRuleStore{memorySecurityStore: newMemorySecurityStore(), duplicates: 10}
	s := NewSession(SessionDeps{SecurityStore: store})
	err := s.AddScopedRule(securityTestScopedRule())
	if err == nil || !strings.Contains(err.Error(), "retry limit") {
		t.Fatalf("AddScopedRule error = %v, want retry limit", err)
	}
	if store.calls > 10 {
		t.Fatalf("store called %d times", store.calls)
	}
}

type invalidCheckedSecurityStore struct{ *memorySecurityStore }

func (s *invalidCheckedSecurityStore) SecurityStateChecked() (session.SecurityState, error) {
	return s.SecurityState(), session.ErrSecurityStateInvalid
}

func TestSecurityStateCheckedPropagatesStoreErrorWithoutGrants(t *testing.T) {
	store := &invalidCheckedSecurityStore{newMemorySecurityStore()}
	store.state.Rules = []session.ScopedRule{securityTestScopedRule()}
	s := NewSession(SessionDeps{SecurityStore: store})
	state, err := NewSessionRuntime("invalid-store", s).SecurityState()
	if !errors.Is(err, session.ErrSecurityStateInvalid) || state.ApprovalMode != session.ApprovalModeManual || len(state.Rules) != 0 {
		t.Fatalf("state = %+v, err = %v, want invalid state and no grants", state, err)
	}
}

func TestSecurityStateCheckedRejectsInvalidMode(t *testing.T) {
	store := newMemorySecurityStore()
	store.state = session.SecurityState{ApprovalMode: "invalid", Revision: 7, Rules: []session.ScopedRule{securityTestScopedRule()}}
	s := NewSession(SessionDeps{SecurityStore: store})
	state, err := NewSessionRuntime("invalid", s).SecurityState()
	if !errors.Is(err, session.ErrSecurityStateInvalid) || len(state.Rules) != 0 {
		t.Fatalf("state = %+v, err = %v, want invalid state and no grants", state, err)
	}
}
