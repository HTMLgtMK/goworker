package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/tinguo/goworker/ai-runtime/session"
)

var (
	ErrSecurityPersistenceUnavailable = errors.New("agent: session security persistence unavailable")
	ErrInvalidApprovalMode            = errors.New("agent: invalid session approval mode")
	ErrScopedRuleConflict             = errors.New("agent: scoped rule ID conflicts with existing authorization")
	ErrScopedRuleRetryLimit           = errors.New("agent: scoped rule retry limit exceeded")
)

const scopedRuleMaxAttempts = 4

// SecurityPersistenceAvailable reports whether security changes have a backing store.
func (s *Session) SecurityPersistenceAvailable() bool {
	return s.deps.SecurityStore != nil
}

// Session owns the latest security state for one logical conversation.
func (s *Session) SecurityState() session.SecurityState {
	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if s.deps.SecurityStore != nil {
		s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	}
	return cloneSecurityState(s.securityState)
}

// SecurityStateChecked reports invalid store state while retaining fail-closed reads.
func (s *Session) SecurityStateChecked() (session.SecurityState, error) {
	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if s.deps.SecurityStore == nil {
		return cloneSecurityState(s.securityState), nil
	}
	var state session.SecurityState
	if checked, ok := s.deps.SecurityStore.(interface {
		SecurityStateChecked() (session.SecurityState, error)
	}); ok {
		var err error
		state, err = checked.SecurityStateChecked()
		if err != nil {
			s.securityState = session.SecurityState{ApprovalMode: session.ApprovalModeManual}
			return cloneSecurityState(s.securityState), fmt.Errorf("agent: read security state: %w", err)
		}
	} else {
		state = s.deps.SecurityStore.SecurityState()
	}
	if !validAgentApprovalMode(state.ApprovalMode) {
		s.securityState = session.SecurityState{ApprovalMode: session.ApprovalModeManual}
		return cloneSecurityState(s.securityState), session.ErrSecurityStateInvalid
	}
	s.securityState = cloneSecurityState(state)
	return cloneSecurityState(s.securityState), nil
}

// SetApprovalMode updates the mode, persisting it when a store is configured.
func (s *Session) SetApprovalMode(mode session.ApprovalMode) error {
	if !validAgentApprovalMode(mode) {
		return fmt.Errorf("%w: %q", ErrInvalidApprovalMode, mode)
	}

	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if s.deps.SecurityStore == nil {
		return s.setMemoryApprovalMode(s.securityState.Revision, mode)
	}
	if err := s.deps.SecurityStore.SetApprovalMode(mode); err != nil {
		return fmt.Errorf("agent: persist approval mode: %w", err)
	}
	s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	return nil
}

func (s *Session) SetApprovalModeAtRevision(expectedRevision uint64, mode session.ApprovalMode) error {
	if !validAgentApprovalMode(mode) {
		return fmt.Errorf("%w: %q", ErrInvalidApprovalMode, mode)
	}
	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if s.deps.SecurityStore == nil {
		return s.setMemoryApprovalMode(expectedRevision, mode)
	}
	store, ok := s.deps.SecurityStore.(SecurityStateRevisionStore)
	if !ok {
		return ErrSecurityPersistenceUnavailable
	}
	if err := store.SetApprovalModeAtRevision(expectedRevision, mode); err != nil {
		return fmt.Errorf("agent: persist approval mode: %w", err)
	}
	s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	return nil
}

// setMemoryApprovalMode requires securityMu and follows the persistent store's revision semantics.
func (s *Session) setMemoryApprovalMode(expectedRevision uint64, mode session.ApprovalMode) error {
	if s.securityState.Revision != expectedRevision {
		return session.ErrSecurityRevisionConflict
	}
	if s.securityState.Revision == ^uint64(0) {
		return errors.New("session: security revision exhausted")
	}
	s.securityState.ApprovalMode = mode
	s.securityState.Revision++
	return nil
}

// AddScopedRule persists a session-only grant. Repeated grants with the same ID are idempotent.
func (s *Session) AddScopedRule(rule session.ScopedRule) error {
	if s.deps.SecurityStore == nil {
		return ErrSecurityPersistenceUnavailable
	}
	s.securityMu.Lock()
	defer s.securityMu.Unlock()

	for attempt := 0; attempt < scopedRuleMaxAttempts; attempt++ {
		err := s.deps.SecurityStore.AddScopedRule(rule)
		if err == nil {
			s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
			return nil
		}
		if !errors.Is(err, session.ErrScopedRuleExists) {
			return fmt.Errorf("agent: persist scoped rule %q: %w", rule.ID, err)
		}

		// Let the store enforce writability even for an equivalent duplicate. Once it
		// reports an existing ID, consult authority to distinguish retry from conflict.
		state := normalizedSecurityState(s.deps.SecurityStore.SecurityState())
		s.securityState = state
		if existing, ok := scopedRuleByID(state.Rules, rule.ID); ok {
			if sameScopedRule(existing, rule) {
				return nil
			}
			return fmt.Errorf("%w: %q", ErrScopedRuleConflict, rule.ID)
		}
		// A concurrent revoke won between the duplicate response and this read.
		// Retry so this call still persists the requested grant.
	}
	return fmt.Errorf("%w: %q", ErrScopedRuleRetryLimit, rule.ID)
}

func (s *Session) AddScopedRuleAtRevision(expectedRevision uint64, rule session.ScopedRule) (bool, error) {
	if s.deps.SecurityStore == nil {
		return false, ErrSecurityPersistenceUnavailable
	}
	store, ok := s.deps.SecurityStore.(SecurityStateRevisionStore)
	if !ok {
		return false, ErrSecurityPersistenceUnavailable
	}

	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	added, err := store.AddScopedRuleAtRevision(rule, expectedRevision)
	if err != nil {
		return false, fmt.Errorf("agent: persist scoped rule %q: %w", rule.ID, err)
	}
	s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	return added, nil
}

// RevokeScopedRule persists removal of a session-only grant.
func (s *Session) RevokeScopedRule(id string) error {
	if s.deps.SecurityStore == nil {
		return ErrSecurityPersistenceUnavailable
	}
	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if err := s.deps.SecurityStore.RevokeScopedRule(id); err != nil {
		return fmt.Errorf("agent: revoke scoped rule %q: %w", id, err)
	}
	s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	return nil
}

func (s *Session) RevokeScopedRuleAtRevision(id string, expectedRevision uint64) error {
	if s.deps.SecurityStore == nil {
		return ErrSecurityPersistenceUnavailable
	}
	store, ok := s.deps.SecurityStore.(SecurityStateRevisionStore)
	if !ok {
		return ErrSecurityPersistenceUnavailable
	}
	s.securityMu.Lock()
	defer s.securityMu.Unlock()
	if err := store.RevokeScopedRuleAtRevision(id, expectedRevision); err != nil {
		return fmt.Errorf("agent: revoke scoped rule %q: %w", id, err)
	}
	s.securityState = normalizedSecurityState(s.deps.SecurityStore.SecurityState())
	return nil
}

func scopedRuleByID(rules []session.ScopedRule, id string) (session.ScopedRule, bool) {
	for _, rule := range rules {
		if rule.ID == id {
			return rule, true
		}
	}
	return session.ScopedRule{}, false
}

func sameScopedRule(left, right session.ScopedRule) bool {
	if left.ID != right.ID || left.ToolID != right.ToolID || left.Risk != right.Risk || len(left.Effects) != len(right.Effects) {
		return false
	}
	for i := range left.Effects {
		if left.Effects[i] != right.Effects[i] {
			return false
		}
	}
	leftScope, leftErr := canonicalRuleScope(left.Scope)
	rightScope, rightErr := canonicalRuleScope(right.Scope)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftScope, rightScope)
}

func canonicalRuleScope(raw json.RawMessage) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("session: scoped rule scope has trailing JSON")
		}
		return nil, err
	}
	return json.Marshal(value)
}

func validAgentApprovalMode(mode session.ApprovalMode) bool {
	return mode == session.ApprovalModeManual || mode == session.ApprovalModeAcceptEdits || mode == session.ApprovalModeAuto
}

func normalizedSecurityState(state session.SecurityState) session.SecurityState {
	if !validAgentApprovalMode(state.ApprovalMode) {
		return session.SecurityState{ApprovalMode: session.ApprovalModeManual}
	}
	return cloneSecurityState(state)
}

func cloneSecurityState(state session.SecurityState) session.SecurityState {
	state.Rules = append([]session.ScopedRule(nil), state.Rules...)
	for i := range state.Rules {
		state.Rules[i].Scope = append([]byte(nil), state.Rules[i].Scope...)
		state.Rules[i].Effects = append([]string(nil), state.Rules[i].Effects...)
	}
	return state
}

type securityStateSnapshotContextKey struct{}

func withSecurityStateSnapshot(ctx context.Context, state session.SecurityState) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, securityStateSnapshotContextKey{}, cloneSecurityState(state))
}

// SecurityStateSnapshotFromContext returns the immutable security state captured for a run.
func SecurityStateSnapshotFromContext(ctx context.Context) (session.SecurityState, bool) {
	if ctx == nil {
		return session.SecurityState{}, false
	}
	state, ok := ctx.Value(securityStateSnapshotContextKey{}).(session.SecurityState)
	if !ok {
		return session.SecurityState{}, false
	}
	return cloneSecurityState(state), true
}
