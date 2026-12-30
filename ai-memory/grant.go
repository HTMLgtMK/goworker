package memory

import (
	"fmt"
	"strings"
)

type EvidenceSource string

type ACPTransportSource string

const (
	EvidenceSourceACP EvidenceSource = "acp"
	EvidenceSourceCLI EvidenceSource = "cli"

	ACPTransportUnix ACPTransportSource = "unix"
	ACPTransportPipe ACPTransportSource = "owned_pipe"
)

// ACPTransportGrant records host trust for one ACP transport, without owner or
// session identity. The zero value denies every memory permission.
type ACPTransportGrant struct {
	source     ACPTransportSource
	memoryRead bool
	management bool
	evidence   bool
}

func NewLocalUnixACPTransportGrant() ACPTransportGrant {
	return ACPTransportGrant{source: ACPTransportUnix, memoryRead: true, management: true, evidence: true}
}

func NewOwnedPipeACPTransportGrant() ACPTransportGrant {
	return ACPTransportGrant{source: ACPTransportPipe, memoryRead: true, management: true, evidence: true}
}

func (g ACPTransportGrant) AllowsMemoryRead() bool     { return g.memoryRead }
func (g ACPTransportGrant) AllowsManagement() bool     { return g.management }
func (g ACPTransportGrant) AllowsEvidence() bool       { return g.evidence }
func (g ACPTransportGrant) Source() ACPTransportSource { return g.source }

type authorityState struct {
	owner OwnerID
}

// Authority is the host-owned identity bound to one memory profile.
type Authority struct {
	state *authorityState
}

// RunGrant is an immutable, session-scoped recall/evidence admission.
type RunGrant struct {
	state       *authorityState
	sessionID   string
	incarnation string
	source      EvidenceSource
	enabled     bool
}

// ManagementGrant is a separate host-issued capability for explicit mutations.
type ManagementGrant struct {
	state *authorityState
}

func NewAuthority(owner OwnerID) (Authority, error) {
	if err := owner.Validate(); err != nil {
		return Authority{}, err
	}
	return Authority{state: &authorityState{owner: owner}}, nil
}

func (a Authority) IssueRunGrant(sessionID, incarnation string, source EvidenceSource, enabled bool) RunGrant {
	if a.state == nil || strings.TrimSpace(sessionID) == "" || sessionID != strings.TrimSpace(sessionID) ||
		strings.TrimSpace(incarnation) == "" || incarnation != strings.TrimSpace(incarnation) ||
		!validEvidenceSource(source) || !enabled {
		return RunGrant{}
	}
	return RunGrant{state: a.state, sessionID: sessionID, incarnation: incarnation, source: source, enabled: true}
}

func (a Authority) IssueManagementGrant() ManagementGrant {
	if a.state == nil {
		return ManagementGrant{}
	}
	return ManagementGrant{state: a.state}
}

func (a Authority) AllowsRecall(grant RunGrant, sessionID string) bool {
	return a.state != nil && grant.state == a.state && grant.enabled && grant.sessionID == sessionID
}

func (a Authority) AllowsRecallScope(grant RunGrant, scope Scope) bool {
	if !a.AllowsRecall(grant, grant.sessionID) {
		return false
	}
	switch scope.Kind {
	case ScopeGlobal:
		return scope.ID == ""
	case ScopeSession:
		return scope.ID == grant.sessionID
	default:
		return false
	}
}

func (g RunGrant) ValidateRecallAccess(actor Actor, sessionID string, scope Scope) error {
	if actor.Validate() != nil || actor.Kind != ActorRun || strings.TrimSpace(sessionID) == "" ||
		sessionID != strings.TrimSpace(sessionID) || g.state == nil || !g.enabled ||
		g.sessionID != sessionID || g.incarnation == "" || !validEvidenceSource(g.source) {
		return fmt.Errorf("memory: run grant is not bound to this run: %w", ErrUnauthorized)
	}
	if err := scope.Validate(); err != nil {
		return fmt.Errorf("memory: invalid run recall scope: %w", ErrUnauthorized)
	}
	if scope.Kind == ScopeSession && scope.ID != sessionID {
		return fmt.Errorf("memory: run grant does not allow this session scope: %w", ErrUnauthorized)
	}
	return nil
}

func (a Authority) AllowsEvidence(grant RunGrant, sessionID string) bool {
	return a.AllowsRecall(grant, sessionID) && grant.incarnation != "" && validEvidenceSource(grant.source)
}

func (a Authority) AllowsManagement(grant ManagementGrant) bool {
	return a.state != nil && grant.state == a.state
}

func (a Authority) OwnerID() OwnerID {
	if a.state == nil {
		return ""
	}
	return a.state.owner
}

func (a Authority) ValidateEvidenceGrant(grant RunGrant, sessionID, incarnation string) (OwnerID, EvidenceSource, bool) {
	if !a.AllowsEvidence(grant, sessionID) || grant.incarnation != incarnation {
		return "", "", false
	}
	return a.state.owner, grant.source, true
}

func validEvidenceSource(source EvidenceSource) bool {
	return source == EvidenceSourceACP || source == EvidenceSourceCLI
}
