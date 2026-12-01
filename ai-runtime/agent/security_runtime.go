package agent

import (
	"fmt"

	"github.com/tinguo/goworker/ai-runtime/session"
)

// SecurityState returns the persisted security state while serialized with run admission
// and archive transitions. A missing store is not a usable control-plane authority.
func (r *SessionRuntime) SecurityState() (session.SecurityState, error) {
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return session.SecurityState{}, err
	}
	return sess.SecurityState(), nil
}

// SetApprovalMode persists a mode change atomically with run snapshot capture and archive.
// Already-reserved runs keep their captured state; only later reservations see the change.
func (r *SessionRuntime) SetApprovalMode(mode session.ApprovalMode) error {
	if err := validateSecurityMode(mode); err != nil {
		return err
	}
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return err
	}
	return sess.SetApprovalMode(mode)
}

// SetApprovalModeAtRevision applies a mode update only against the current persisted revision.
func (r *SessionRuntime) SetApprovalModeAtRevision(expectedRevision uint64, mode session.ApprovalMode) (session.SecurityState, error) {
	if err := validateSecurityMode(mode); err != nil {
		return session.SecurityState{}, err
	}
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return session.SecurityState{}, err
	}
	if err := sess.SetApprovalModeAtRevision(expectedRevision, mode); err != nil {
		return session.SecurityState{}, err
	}
	return sess.SecurityState(), nil
}

// AddScopedRuleAtRevision applies a grant only against the current persisted revision.
func (r *SessionRuntime) AddScopedRuleAtRevision(rule session.ScopedRule, expectedRevision uint64) (session.SecurityState, bool, error) {
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return session.SecurityState{}, false, err
	}
	added, err := sess.AddScopedRuleAtRevision(expectedRevision, rule)
	if err != nil {
		return session.SecurityState{}, false, err
	}
	return sess.SecurityState(), added, nil
}

// RevokeScopedRuleAtRevision applies a revoke only against the current persisted revision.
func (r *SessionRuntime) RevokeScopedRuleAtRevision(id string, expectedRevision uint64) (session.SecurityState, error) {
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return session.SecurityState{}, err
	}
	if err := sess.RevokeScopedRuleAtRevision(id, expectedRevision); err != nil {
		return session.SecurityState{}, err
	}
	return sess.SecurityState(), nil
}

// RevokeScopedRule persists revocation atomically with run snapshot capture and archive.
func (r *SessionRuntime) RevokeScopedRule(id string) error {
	r.admissionMu.Lock()
	defer r.admissionMu.Unlock()

	sess, err := r.securitySession()
	if err != nil {
		return err
	}
	return sess.RevokeScopedRule(id)
}

func (r *SessionRuntime) securitySession() (*Session, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.archived {
		return nil, ErrSessionArchived
	}
	if r.retired {
		return nil, ErrSessionRetired
	}
	if r.session == nil {
		return nil, ErrSessionNotBound
	}
	if r.session.deps.SecurityStore == nil {
		return nil, ErrSecurityPersistenceUnavailable
	}
	return r.session, nil
}

// validateSecurityMode is shared by control entry points to reject invalid values before
// attempting persistence, while the session/store remains the final authority.
func validateSecurityMode(mode session.ApprovalMode) error {
	if !validAgentApprovalMode(mode) {
		return fmt.Errorf("%w: %q", ErrInvalidApprovalMode, mode)
	}
	return nil
}
