// Package protocol contains the public x-goworker wire contract.
package protocol

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	acpprotocol "github.com/tinguo/goworker/ai-acp/protocol"
)

const (
	MethodCapabilities                 = "x-goworker/capabilities"
	MethodRunStart                     = "x-goworker/run/start"
	MethodRunGet                       = "x-goworker/run/get"
	MethodRunCancel                    = "x-goworker/run/cancel"
	MethodApprovalRespond              = "x-goworker/approval/respond"
	MethodSessionAttach                = "x-goworker/session/attach"
	MethodSessionDetach                = "x-goworker/session/detach"
	MethodSessionArchive               = "x-goworker/session/archive"
	MethodGreetingGenerate             = "x-goworker/greeting/generate"
	MethodSessionGreetingGet           = "x-goworker/session/greeting/get"
	MethodSessionTitleGet              = "x-goworker/session/title/get"
	MethodSessionTitleSet              = "x-goworker/session/title/set"
	MethodSessionTitleGenerate         = "x-goworker/session/title/generate"
	MethodSessionModes                 = "x-goworker/session/modes"
	MethodSessionDefaultsGet           = "x-goworker/session/defaults/get"
	MethodSessionDefaultsSet           = "x-goworker/session/defaults/set"
	MethodCommandsList                 = "x-goworker/commands/list"
	MethodSessionSecurityGet           = "x-goworker/session/security/get"
	MethodSessionSecuritySet           = "x-goworker/session/security/set"
	MethodSessionSecurityRulesList     = "x-goworker/session/security/rules/list"
	MethodSessionSecurityRuleRevoke    = "x-goworker/session/security/rules/revoke"
	MethodLegacyRulesPreview           = "x-goworker/session/security/legacy/preview"
	MethodLegacyRulesImport            = "x-goworker/session/security/legacy/import"
	NotificationSessionEvents          = "x-goworker/session/events"
	NotificationSessionSecurityUpdated = "x-goworker/session/security/updated"

	ProviderMethodList       = "x-goworker/providers"
	ProviderMethodDetail     = "x-goworker/provider/detail"
	ProviderMethodCurrentGet = "x-goworker/provider/current/get"
	ProviderMethodCurrentSet = "x-goworker/provider/current/set"
	ProviderMethodUpsert     = "x-goworker/provider/upsert"
	ProviderMethodRemove     = "x-goworker/provider/remove"

	AttachModeObserve = "observe"
	AttachModeControl = "control"
)

// Version is the version advertised by the x-goworker initialize capability.
const Version = 1

// SessionCreateCapabilityKey identifies the versioned session/new metadata extension.
const SessionCreateCapabilityKey = "x-goworker.session-create"
const SessionCreateVersion = 1

// SessionCreateOptions are supplied in session/new _meta under SessionCreateCapabilityKey.
type SessionCreateOptions struct {
	Version      int    `json:"version"`
	ApprovalMode string `json:"approvalMode"`
}

// XSessionCreateCapability advertises support for initial session options.
type XSessionCreateCapability struct{}

func (XSessionCreateCapability) Key() string { return SessionCreateCapabilityKey }
func (XSessionCreateCapability) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Version int `json:"version"`
	}{Version: SessionCreateVersion})
}

// SessionSecurityVersion versions the session-scoped security API independently
// from x-goworker's general extension protocol. ACP agents advertise it as
// x-goworker.session-security; requests also carry this version in their payload.
const SessionSecurityVersion = 1

// SessionSecurityCapabilityKey is the ACP capability key used to negotiate this API.
const SessionSecurityCapabilityKey = "x-goworker.session-security"

// SessionSecurityNotificationsCapabilityKey is the client capability key for opting in
// to the session-security invalidation notification.
const SessionSecurityNotificationsCapabilityKey = "x-goworker.session-security-notifications"

// XSessionSecurityCapability advertises the supported session security API version.
type XSessionSecurityCapability struct{}

var _ acpprotocol.Capability = XSessionSecurityCapability{}

func (XSessionSecurityCapability) Key() string { return SessionSecurityCapabilityKey }

func (XSessionSecurityCapability) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Version int `json:"version"`
	}{Version: SessionSecurityVersion})
}

// XSessionSecurityNotificationsCapability lets a client declare support for
// session-security invalidation notifications at the current API version.
type XSessionSecurityNotificationsCapability struct{}

var _ acpprotocol.Capability = XSessionSecurityNotificationsCapability{}

func (XSessionSecurityNotificationsCapability) Key() string {
	return SessionSecurityNotificationsCapabilityKey
}

func (XSessionSecurityNotificationsCapability) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Version int `json:"version"`
	}{Version: SessionSecurityVersion})
}

// XGWorkerCapability advertises the supported x-goworker protocol version.
type XGWorkerCapability struct{}

var _ acpprotocol.Capability = XGWorkerCapability{}

func (XGWorkerCapability) Key() string { return "x-goworker" }

func (XGWorkerCapability) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Version int `json:"version"`
	}{Version: Version})
}

// CapabilitiesResult describes the extension surface available on one connection.
type CapabilitiesResult struct {
	Methods       []string `json:"methods"`
	Notifications []string `json:"notifications"`
}

type XRunStartParams struct {
	SessionID string `json:"sessionId"`
	Input     string `json:"input"`
	RequestID string `json:"requestId"`
}

type XRunStartResult struct {
	RunID string `json:"runId"`
	State string `json:"state"`
}

type XRunGetParams struct {
	SessionID string `json:"sessionId"`
	RunID     string `json:"runId"`
}

type XRunGetResult struct {
	State           string `json:"state"`
	Result          string `json:"result,omitempty"`
	LatestSeq       uint64 `json:"latestSeq"`
	ReplayIntegrity string `json:"replayIntegrity"`
}

type XRunCancelParams struct {
	SessionID string `json:"sessionId"`
	RunID     string `json:"runId"`
}

type XRunCancelResult struct {
	Accepted bool `json:"accepted"`
}

type XApprovalDecision struct {
	InterruptID string `json:"interrupt_id"`
	Type        string `json:"type"`
	Command     string `json:"command,omitempty"`
	Message     string `json:"message,omitempty"`
}

type XApprovalRespondParams struct {
	SessionID string            `json:"sessionId"`
	RequestID string            `json:"requestId"`
	Decision  XApprovalDecision `json:"decision"`
}

type XApprovalRespondResult struct {
	Accepted bool `json:"accepted"`
}

type XSessionAttachParams struct {
	SessionID string `json:"sessionId"`
	AfterSeq  uint64 `json:"afterSeq"`
	Mode      string `json:"mode,omitempty"`
}

type XSessionAttachRun struct {
	RunID string `json:"runId"`
	State string `json:"state"`
}

type XSessionAttachResult struct {
	CurrentRun      *XSessionAttachRun `json:"currentRun"`
	LatestSeq       uint64             `json:"latestSeq"`
	ReplayIntegrity string             `json:"replayIntegrity"`
	TookOver        bool               `json:"tookOver,omitempty"`
}

type XSessionDetachParams struct {
	SessionID string `json:"sessionId"`
	Mode      string `json:"mode,omitempty"`
}

type XSessionDetachResult struct {
	Detached bool `json:"detached"`
}

type XSessionArchiveParams struct {
	SessionID string `json:"sessionId"`
}

type XSessionArchiveResult struct {
	Archived bool `json:"archived"`
}

type XSessionTitleGetParams struct {
	SessionID string `json:"sessionId"`
}

type XSessionTitleGetResult struct {
	Title        string `json:"title"`
	TitleVersion uint64 `json:"titleVersion"`
}

type XSessionTitleSetParams struct {
	SessionID string `json:"sessionId"`
	Title     string `json:"title"`
}

type XSessionTitleSetResult struct {
	Updated bool `json:"updated"`
}

// XSessionTitleGenerateParams asks the daemon to create a title on demand for a session.
type XSessionTitleGenerateParams struct {
	SessionID string `json:"sessionId"`
}

// XSessionTitleGenerateResult carries the persisted title; source is always "manual".
type XSessionTitleGenerateResult struct {
	Title  string `json:"title"`
	Source string `json:"source"`
}

type XSessionModesResult struct {
	CurrentModeID  string              `json:"currentModeId"`
	AvailableModes []SessionModeChoice `json:"availableModes"`
}

// XSessionDefaultsGetResult reports defaults for newly created sessions, not existing state.
type XSessionDefaultsGetResult struct {
	ApprovalMode SessionApprovalMode `json:"approvalMode"`
}

type XSessionDefaultsSetParams struct {
	ApprovalMode SessionApprovalMode `json:"approvalMode"`
}

func (p XSessionDefaultsSetParams) Validate() error {
	if p.ApprovalMode != SessionApprovalModeManual && p.ApprovalMode != SessionApprovalModeAcceptEdits && p.ApprovalMode != SessionApprovalModeAuto {
		return fmt.Errorf("x-goworker: approvalMode must be manual, accept_edits, or auto")
	}
	return nil
}

type XSessionDefaultsSetResult struct {
	ApprovalMode SessionApprovalMode `json:"approvalMode"`
}

type SessionModeChoice struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionApprovalMode is independent from the provider/model selection exposed by
// x-goworker/session/modes.
type SessionApprovalMode string

const (
	SessionApprovalModeManual      SessionApprovalMode = "manual"
	SessionApprovalModeAcceptEdits SessionApprovalMode = "accept_edits"
	SessionApprovalModeAuto        SessionApprovalMode = "auto"
)

// SessionSecurityRuleOrigin describes how a session grant entered its session.
type SessionSecurityRuleOrigin string

const (
	SessionSecurityRuleOriginManual       SessionSecurityRuleOrigin = "manual"
	SessionSecurityRuleOriginLegacyImport SessionSecurityRuleOrigin = "legacy_import"
)

type LegacyRuleSource string

const (
	LegacyRuleSourceSandboxAllow     LegacyRuleSource = "sandbox.allow_rules"
	LegacyRuleSourceSandboxToolAllow LegacyRuleSource = "sandbox.tool_allow_rules"
)

// XSessionSecurityRule is a persisted grant owned by one session. Client identity
// is intentionally absent: clients hold control leases but do not own authorization.
type XSessionSecurityRule struct {
	ID           string                    `json:"id"`
	Origin       SessionSecurityRuleOrigin `json:"origin"`
	SourceRuleID string                    `json:"sourceRuleId,omitempty"`
	ToolID       string                    `json:"toolId"`
	Scope        json.RawMessage           `json:"scope"`
	Risk         string                    `json:"risk"`
	Effects      []string                  `json:"effects,omitempty"`
	CreatedAt    time.Time                 `json:"createdAt,omitempty"`
}

// XSessionSecurityGetParams reads one session's security state. The caller must
// hold that session's control lease; the session ID is always explicit.
type XSessionSecurityGetParams struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionId"`
}

func (p XSessionSecurityGetParams) Validate() error {
	return validateSessionSecurityIdentity(p.Version, p.SessionID)
}

type XSessionSecurityGetResult struct {
	Version              int                    `json:"version"`
	SessionID            string                 `json:"sessionId"`
	ApprovalMode         SessionApprovalMode    `json:"approvalMode"`
	Revision             uint64                 `json:"revision"`
	PersistenceAvailable bool                   `json:"persistenceAvailable"`
	Rules                []XSessionSecurityRule `json:"rules"`
}

// XSessionSecuritySetParams updates the session approval mode if the supplied
// revision is current. The control lease authorizes the operation; revision does not.
type XSessionSecuritySetParams struct {
	Version          int                 `json:"version"`
	SessionID        string              `json:"sessionId"`
	ExpectedRevision *uint64             `json:"expectedRevision"`
	ApprovalMode     SessionApprovalMode `json:"approvalMode"`
}

func (p XSessionSecuritySetParams) Validate() error {
	if err := validateSessionSecurityIdentity(p.Version, p.SessionID); err != nil {
		return err
	}
	if p.ExpectedRevision == nil {
		return fmt.Errorf("x-goworker: expectedRevision is required")
	}
	if !validSessionApprovalMode(p.ApprovalMode) {
		return fmt.Errorf("x-goworker: invalid approvalMode %q", p.ApprovalMode)
	}
	return nil
}

type XSessionSecuritySetResult struct {
	Version      int                 `json:"version"`
	SessionID    string              `json:"sessionId"`
	ApprovalMode SessionApprovalMode `json:"approvalMode"`
	Revision     uint64              `json:"revision"`
}

type XSessionSecurityRulesListParams struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionId"`
}

func (p XSessionSecurityRulesListParams) Validate() error {
	return validateSessionSecurityIdentity(p.Version, p.SessionID)
}

type XSessionSecurityRulesListResult struct {
	Version   int                    `json:"version"`
	SessionID string                 `json:"sessionId"`
	Revision  uint64                 `json:"revision"`
	Rules     []XSessionSecurityRule `json:"rules"`
}

// XSessionSecurityRuleRevokeParams removes one grant from the addressed session
// using optimistic revision fencing. The connection must hold its control lease.
type XSessionSecurityRuleRevokeParams struct {
	Version          int     `json:"version"`
	SessionID        string  `json:"sessionId"`
	RuleID           string  `json:"ruleId"`
	ExpectedRevision *uint64 `json:"expectedRevision"`
}

func (p XSessionSecurityRuleRevokeParams) Validate() error {
	if err := validateSessionSecurityIdentity(p.Version, p.SessionID); err != nil {
		return err
	}
	if err := validateSecurityID("ruleId", p.RuleID); err != nil {
		return err
	}
	if p.ExpectedRevision == nil {
		return fmt.Errorf("x-goworker: expectedRevision is required")
	}
	return nil
}

type XSessionSecurityRuleRevokeResult struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionId"`
	RuleID    string `json:"ruleId"`
	Revision  uint64 `json:"revision"`
}

// XLegacyRulesPreviewParams reads legacy rule candidates without importing them.
// Preview does not grant permission; the server revalidates on import.
type XLegacyRulesPreviewParams struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionId"`
}

func (p XLegacyRulesPreviewParams) Validate() error {
	return validateSessionSecurityIdentity(p.Version, p.SessionID)
}

type XLegacyRulesPreviewResult struct {
	Version    int                    `json:"version"`
	SessionID  string                 `json:"sessionId"`
	Candidates []XLegacyRuleCandidate `json:"candidates"`
}

// XLegacyRuleCandidate describes one read-only preview item. The server must
// revalidate importability and scope at import time; preview is not authorization.
type XLegacyRuleCandidate struct {
	ID            string           `json:"id"`
	Source        LegacyRuleSource `json:"source"`
	CommandPrefix []string         `json:"commandPrefix,omitempty"`
	ToolID        string           `json:"toolId,omitempty"`
	Scope         json.RawMessage  `json:"scope,omitempty"`
	Risk          string           `json:"risk,omitempty"`
	Effects       []string         `json:"effects,omitempty"`
	Importable    bool             `json:"importable"`
	Reason        string           `json:"reason,omitempty"`
}

// XLegacyRulesImportParams imports only the selected legacy candidates into the
// addressed session. The caller must hold its control lease and supply current revision.
type XLegacyRulesImportParams struct {
	Version          int      `json:"version"`
	SessionID        string   `json:"sessionId"`
	ExpectedRevision *uint64  `json:"expectedRevision"`
	RuleIDs          []string `json:"ruleIds"`
}

func (p XLegacyRulesImportParams) Validate() error {
	if err := validateSessionSecurityIdentity(p.Version, p.SessionID); err != nil {
		return err
	}
	if p.ExpectedRevision == nil {
		return fmt.Errorf("x-goworker: expectedRevision is required")
	}
	if len(p.RuleIDs) == 0 || len(p.RuleIDs) > 256 {
		return fmt.Errorf("x-goworker: ruleIds must contain between 1 and 256 IDs")
	}
	seen := make(map[string]struct{}, len(p.RuleIDs))
	for _, id := range p.RuleIDs {
		if err := validateSecurityID("ruleIds item", id); err != nil {
			return err
		}
		if _, exists := seen[id]; exists {
			return fmt.Errorf("x-goworker: duplicate rule ID %q", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

type XLegacyRulesImportResult struct {
	Version   int                       `json:"version"`
	SessionID string                    `json:"sessionId"`
	Revision  uint64                    `json:"revision"`
	Imported  []XLegacyRuleImportResult `json:"imported"`
}

type XLegacyRuleImportResult struct {
	SourceRuleID string `json:"sourceRuleId"`
	RuleID       string `json:"ruleId"`
	Deduplicated bool   `json:"deduplicated,omitempty"`
}

// XSessionSecurityUpdatedNotification is an invalidation hint; clients must query
// the session's state again rather than treating the notification as authority.
type XSessionSecurityUpdatedNotification struct {
	Version   int    `json:"version"`
	SessionID string `json:"sessionId"`
	Revision  uint64 `json:"revision"`
}

func validateSessionSecurityIdentity(version int, sessionID string) error {
	if version != SessionSecurityVersion {
		return fmt.Errorf("x-goworker: unsupported session security version %d", version)
	}
	if err := validateSecurityID("sessionId", sessionID); err != nil {
		return err
	}
	return nil
}

func validateSecurityID(name, value string) error {
	if value == "" || len(value) > 256 || strings.TrimSpace(value) != value {
		return fmt.Errorf("x-goworker: %s is required and must be at most 256 bytes without surrounding whitespace", name)
	}
	return nil
}

func validSessionApprovalMode(mode SessionApprovalMode) bool {
	return mode == SessionApprovalModeManual || mode == SessionApprovalModeAcceptEdits || mode == SessionApprovalModeAuto
}

// XCommandsResult is the daemon-level slash command table. Commands are a global
// daemon surface (plugin registry), not session state — clients fetch them without
// a session (lazy draft pages) and the same list also reaches sessions via
// available_commands_update.
type XCommandsResult struct {
	Commands []XCommand `json:"commands"`
}

type XCommand struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Source      string `json:"source,omitempty"`
}

// Methods returns a fresh list of all request names in this protocol version.
// The list is a directory; a connection advertises only methods with handlers.
func Methods() []string {
	return []string{
		MethodCapabilities,
		MethodRunStart,
		MethodRunGet,
		MethodRunCancel,
		MethodApprovalRespond,
		MethodSessionAttach,
		MethodSessionDetach,
		MethodSessionArchive,
		MethodGreetingGenerate,
		MethodSessionGreetingGet,
		MethodSessionTitleGet,
		MethodSessionTitleSet,
		MethodSessionTitleGenerate,
		MethodSessionModes,
		MethodSessionDefaultsGet,
		MethodSessionDefaultsSet,
		MethodCommandsList,
		MethodSessionSecurityGet,
		MethodSessionSecuritySet,
		MethodSessionSecurityRulesList,
		MethodSessionSecurityRuleRevoke,
		MethodLegacyRulesPreview,
		MethodLegacyRulesImport,
		ProviderMethodList,
		ProviderMethodDetail,
		ProviderMethodCurrentGet,
		ProviderMethodCurrentSet,
		ProviderMethodUpsert,
		ProviderMethodRemove,
	}
}

// Notifications returns a fresh list of notification names in this protocol version.
func Notifications() []string {
	return []string{NotificationSessionEvents, NotificationSessionSecurityUpdated}
}

// ProviderMethods returns the reserved provider request names. They are not
// necessarily available; clients must use x-goworker/capabilities to discover handlers.
func ProviderMethods() []string {
	return []string{
		ProviderMethodList,
		ProviderMethodDetail,
		ProviderMethodCurrentGet,
		ProviderMethodCurrentSet,
		ProviderMethodUpsert,
		ProviderMethodRemove,
	}
}

// InputMetadataKey identifies typed input provenance in session/update._meta.
const InputMetadataKey = "x-goworker.input"

// SessionGreetingKey identifies optional session/new draft metadata (version 1).
const SessionGreetingKey = "x-goworker.session-greeting"
const SessionGreetingVersion = 1

type XSessionGreetingOptions struct {
	Version    int    `json:"version"`
	GreetingID string `json:"greetingId"`
}

type XGreetingGenerateParams struct {
	DraftID  string `json:"draftId"`
	CWD      string `json:"cwd"`
	Locale   string `json:"locale"`
	Timezone string `json:"timezone"`
}

type XGreeting struct {
	Text        string    `json:"text"`
	Suggestions []string  `json:"suggestions"`
	GeneratedAt time.Time `json:"generatedAt"`
	Source      string    `json:"source"`
}

type XGreetingGenerateResult struct {
	GreetingID string    `json:"greetingId"`
	Greeting   XGreeting `json:"greeting"`
}

type XSessionGreetingGetParams struct {
	SessionID string `json:"sessionId"`
}

type XSessionGreetingGetResult struct {
	Greeting *XGreeting `json:"greeting"`
}
