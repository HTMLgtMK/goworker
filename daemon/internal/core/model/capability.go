package model

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

const (
	SessionSourceCapability = "session.source"
	MemoryServiceCapability = "memory.service"
)

// MemoryServiceCapabilityPort is the typed owner-scoped service shared by command and HTTP adapters.
type MemoryServiceCapabilityPort interface {
	memory.Service
}

// SessionSummary is the protocol-neutral view of a persisted session. State is the active/idle/
// archived lifecycle value; Archived exposes the persisted terminal marker for load routing.
type SessionSummary struct {
	SessionID    string
	Cwd          string
	Title        string
	TitleVersion uint64
	UpdatedAt    string
	// Archived 报告会话是否已落 archived 终态标记（与 State=archived
	// 同源——终态是互斥三态的一支，字段冗余是为 wire 之外的 domain 消费方
	// （load 分流）提供不解析 State 字符串的直读面）。
	Archived bool
	// State 是三态归属：active（连接绑定或 run 在飞）、
	// idle（无引用无在飞）、archived（终态标记）。空串 = 清单方未判定（仅降级
	// 形态可能产生）。
	State string
}

// 会话三态：wire 的 SessionInfo.state 直接取这三值。
const (
	SessionStateActive   = "active"
	SessionStateIdle     = "idle"
	SessionStateArchived = "archived"
)

// SessionMode is a protocol-neutral model/provider choice.
type SessionMode struct {
	ID          string
	Name        string
	Description string
}

// SessionModeState is the daemon domain representation of available modes.
type SessionModeState struct {
	CurrentModeID  string
	AvailableModes []SessionMode
}

// SessionContent is the protocol-neutral text content used by replay events.
type SessionContent struct {
	Type string
	Text string
}

// SessionUpdate is a typed port between the daemon session domain and a wire
// adapter. Raw carries extension fields without exposing map[string]any as a
// capability API.
type SessionUpdate struct {
	InputMetadata *core.InputMetadata
	Kind          string
	Content       *SessionContent
	ToolCallID    string
	Title         string
	Status        string
	Raw           json.RawMessage
}

const (
	SessionUpdateUserMessageChunk  = "user_message_chunk"
	SessionUpdateAgentMessageChunk = "agent_message_chunk"
	SessionUpdateAgentThoughtChunk = "agent_thought_chunk"
	SessionUpdateToolCall          = "tool_call"
	SessionUpdateToolCallUpdate    = "tool_call_update"
	SessionUpdateAvailableCommands = "available_commands_update"
)

// SessionSource is the consumer-facing capability exposed by the agent plugin.
// It deliberately uses daemon domain types; the VS Code/ACP adapter maps them
// to ai-acp/protocol values at the transport boundary.
type SessionSource interface {
	ListSessions() []SessionSummary
	CurrentSessionID() string
	// ActiveSessionID 返回最近一次由 ACP 连接声明的 transport 会话 id；它可能与
	// CurrentSessionID 返回的持久化 store id 不同。空值表示尚无连接声明。
	ActiveSessionID() string
	SetSession(sessionID, cwd string)
	ReloadCurrentSession() error
	CurrentSessionHistory() []SessionUpdate
	ArchivedSessionHistory(sessionID string) ([]SessionUpdate, error)
	SessionModes() *SessionModeState
}

// CurrentSessionHistoryLoader atomically verifies and snapshots the legacy backend's current
// session. Implementations must bind the expected logical ID, reload, and history read to one
// stable backend session; callers must fail closed when this capability is unavailable.
type CurrentSessionHistoryLoader interface {
	ReloadAndReadCurrentSession(expectedSessionID string) ([]SessionUpdate, error)
}

// PendingApprovalInfo is a protocol-neutral summary of a pending approval.
type PendingApprovalInfo struct {
	RequestID  string
	SessionID  string
	RunID      string
	ToolName   string
	Command    string
	RiskLevel  string
	RiskReason string
	ExpiresAt  time.Time
}

// ToolCollectionOptions is shared with the runtime so frontend, protocol, and run requests
// carry one collection-policy value without translating individual fields.
type ToolCollectionOptions = runtimeagent.ToolCollectionOptions

// RunToolOptions carries request-scoped tool policy into a background run.
// A nil ToolSource means this connection contributes no additional tools.
type RunToolOptions struct {
	ToolOptions    ToolCollectionOptions
	ToolSource     func(context.Context) []core.Tool
	TransportGrant memory.ACPTransportGrant
}

// RunControlSource exposes asynchronous session operations and connection cleanup.
// Implementations preserve run admission, idempotency, and approval ownership.
type RunControlSource interface {
	StartRun(sessionID, connectionID, input, requestID string, options RunToolOptions) (runID, state string, err error)
	CancelRun(sessionID, connectionID, runID string) error
	// RunStatus returns the current run state, the session's latest event sequence, and replay
	// integrity (complete, unknown, or incomplete). Unknown means prior history crosses a
	// process boundary; incomplete is sticky after a write/flush failure. Only complete
	// permits treating received events as a complete history; latestSeq is not an ack cursor.
	RunStatus(sessionID, runID string) (state string, latestSeq uint64, replayIntegrity string, err error)
	// PendingApprovals 返回会话未过期审批快照（daemon 侧扁平结构，避免
	// model→agent 类型泄漏）。未知会话/无审批返回空切片。
	PendingApprovals(sessionID string) ([]PendingApprovalInfo, error)
	ResolveApproval(sessionID, connectionID, requestID string, decision hitl.Decision) error
	SubscribeEvents(sessionID string, afterSeq uint64) (agentcontrol.AttachResult, error)
	// ActiveRun returns the requested session's active run snapshot; no run or unavailable
	// runtime returns ok=false. It routes by sessionID rather than the plugin's current-session
	// pointer, so a non-current session still reports its own in-flight run.
	ActiveRun(sessionID string) (runID, state string, ok bool)
	ReleaseConnection(connectionID string)
	// UnbindCapabilities 解绑某连接登记的全部客户端工具能力（
	// handler.Close 断连收口消费）。
	UnbindCapabilities(connectionID string)
	// CapabilityWaitTimeout 返回设备工具断连等待重绑的预算（默认 45s，
	// 硬约束 < ai-core 工具执行 60s）。
	CapabilityWaitTimeout() time.Duration
}

// PromptSubmitSource admits an Agent prompt without waiting for execution.
// Implementations must apply the same validation and callback wiring as the
// /agent command so frontend submissions never duplicate admission logic.
type PromptSubmitSource interface {
	SubmitPrompt(ctx *Context, input string) (runtimeagent.RunHandle, error)
}

// SessionAttachmentLifecycle retains a runtime while an event subscription is active.
// Attachment references are independent of session/new and session/load references.
// RetainSessionAttachment must reject a runtime other than the subscription's owner.
type SessionAttachmentLifecycle interface {
	RetainSessionAttachment(sessionID, connectionID string, runtime *runtimeagent.SessionRuntime) bool
	ReleaseSessionAttachment(sessionID, connectionID string)
}

// DeviceCaller is the minimal reverse-call interface used for x-device discovery
// and tool execution. acpworker.DeviceCaller satisfies it without a package dependency.
type DeviceCaller interface {
	Call(ctx context.Context, method string, params, result any) error
}

// ClientToolBinder supplies stable, policy-aware proxies for client-declared tools.
// A nil source means no tools were declared or discovery failed; successful discovery
// may refresh bindings. Connection close removes all bindings for that connection.
type ClientToolBinder interface {
	ClientToolSource(connectionID string, caller DeviceCaller) func(ctx context.Context) []core.Tool
}

// NegotiatedClientToolBinder consumes the initialize-time descriptor snapshot.
// Its source must not probe again; execution resolves a schema/policy-compatible
// connection binding so reconnects can resume a waiting tool call safely.
type NegotiatedClientToolBinder interface {
	BindClientToolSpecs(sessionID, connectionID string, specs []runtimeagent.ClientToolSpec, caller DeviceCaller) bool
	ClientToolSourceForSpecs(sessionID string, specs []runtimeagent.ClientToolSpec) func(ctx context.Context) []core.Tool
}

// ErrSessionUnknown is the protocol-neutral missing-session sentinel used by session/load
// to preserve the existing -32000 unknown-session wire error. ACP cannot import ai-runtime/agent,
// so implementations wrap this and any execution-layer sentinel for their respective consumers.
var ErrSessionUnknown = errors.New("session: unknown session")

// SessionSecuritySource exposes revision-checked session security operations.
type SessionSecuritySource interface {
	GetSecurityState(sessionID, clientID string) (session.SecurityState, error)
	SetApprovalModeAtRevision(sessionID, clientID string, expectedRevision uint64, mode session.ApprovalMode) (session.SecurityState, error)
	RevokeScopedRuleAtRevision(sessionID, clientID, ruleID string, expectedRevision uint64) (session.SecurityState, error)
}

// SessionTitleSnapshot is the latest title state for one logical session.
type SessionTitleSnapshot struct {
	Title        string
	TitleVersion uint64
}

type SessionTitleReader interface {
	GetSessionTitle(sessionID string) (SessionTitleSnapshot, error)
}

// SessionTitleSource exposes session title updates.
type SessionTitleSource interface {
	SetSessionTitle(sessionID, clientID, title string) error
}

// SessionTitleGeneratorSource exposes on-demand session title generation.
type SessionTitleGeneratorSource interface {
	GenerateSessionTitle(sessionID, clientID string) (string, error)
}

// TransactionalBoundSessionCreator returns a retryable rollback for the exact session
// it created. Implementations must refuse rollback once another connection has
// retained the session or a run has started; callers must not infer ownership from ID.
type TransactionalBoundSessionCreator interface {
	CreateBoundSessionWithRollback(cwd string) (sessionID string, rollback func() error, err error)
}

// DraftTransactionalBoundSessionCreator applies draft options before publishing a session.
// An empty draft uses current defaults. Rollback removes only the creator's provisional
// lifecycle reference and capabilities, and refuses deletion if another reference or run
// exists. After response writing starts, it is safe only if zero bytes were sent.
type DraftTransactionalBoundSessionCreator interface {
	CreateBoundSessionWithRollbackFromDraft(cwd, connectionID string, draft agentcontrol.SessionDraft) (sessionID string, rollback func() error, err error)
}

// SessionConsolidator checkpoints a specific session without changing its selection.
type SessionConsolidator interface {
	ConsolidateSession(context.Context, string) error
}

// DraftSessionCreator creates and initializes a connection's draft before publishing it.
type DraftSessionCreator interface {
	CreateBoundSessionFromDraft(cwd, connectionID string, draft agentcontrol.SessionDraft) (string, error)
}

// ConnectionBoundSessionCreator creates a session and records its lifecycle reference
// atomically, preventing cleanup from reaping it before the frontend's first run.
type ConnectionBoundSessionCreator interface {
	CreateBoundSessionForConnection(cwd, connectionID string) (sessionID string, err error)
}

// BoundSessionSource is an optional capability for connection-bound session
// creation, loading, history, and archival. Implementations without it retain the
// single-session fallback. ConnectionBinder separately records lifecycle references.
type BoundSessionSource interface {
	// CreateBoundSession creates and registers a new session, validating cwd against the sandbox
	// before creation. It returns the stable store ID without changing the caller's current
	// session; connection binding handles routing and lifecycle references. It intentionally has
	// no request context: a short create may finish after disconnect and be cleaned up on release.
	CreateBoundSession(cwd string) (string, error)
	// LoadBoundSession reloads a registered runtime or reopens and registers a persisted one,
	// restoring cwd from the request or workspace metadata. Missing sessions wrap
	// ErrSessionUnknown. An out-of-sandbox cwd does not block loading an existing session;
	// it is marked invalid so prompts fail honestly without making history unreachable.
	LoadBoundSession(sessionID, cwd string) error
	// SessionHistory 导出已注册会话的完整对话历史（session/load 响应前的重放
	// 面）。未知会话报错；纯内存（无持久化）返回空切片。
	SessionHistory(sessionID string) ([]SessionUpdate, error)
	// SessionArchived reports whether a session has the persisted archived marker.
	// Archived loads use read-only replay without binding or registering a runtime.
	// Unknown or non-persistent sessions return false; LoadBoundSession reports missing sessions.
	SessionArchived(sessionID string) bool
	ArchiveSession(sessionID, clientID string) error
}

// BoundSessionLoader lets a backend linearize load, history snapshot, and lifecycle binding.
type BoundSessionLoader interface {
	LoadBoundSessionForConnection(sessionID, cwd, connectionID string) ([]SessionUpdate, error)
}

// GuardedBoundSessionLoader binds only if the connection is still open at the
// loader's lifecycle commit point. The guard must be short and must not do I/O.
type GuardedBoundSessionLoader interface {
	LoadBoundSessionForConnectionGuarded(sessionID, cwd, connectionID string, allowBind func() bool) ([]SessionUpdate, bool, error)
}

// ConnectionBinder optionally records lifecycle references for sessions loaded by a connection.
// ConnectionBinder preserves the legacy single-session replacement contract. A multi-session
// frontend must use MultiSessionBinder instead of changing the meaning of this interface.
type ConnectionBinder interface {
	// BindConnectionSession replaces this connection's lifecycle session reference; an empty
	// sessionID clears all references. Routing selection remains frontend-owned.
	BindConnectionSession(connectionID, sessionID string)
}

// MultiSessionBinder adds a lifecycle reference without removing references to other sessions.
type MultiSessionBinder interface {
	BindConnectionSessionReference(connectionID, sessionID string)
}

// GuardedConnectionBinder preserves legacy replacement semantics while linearizing a bind
// against disconnect. allowBind must be a fast state check with no lifecycle lock acquisition.
type GuardedConnectionBinder interface {
	BindConnectionSessionGuarded(connectionID, sessionID string, allowBind func() bool) bool
}

// GuardedMultiSessionBinder atomically adds a session reference only while the connection
// remains open. It is the guarded multi-session counterpart to MultiSessionBinder.
type GuardedMultiSessionBinder interface {
	BindConnectionSessionReferenceGuarded(connectionID, sessionID string, allowBind func() bool) bool
}

// DraftGreetingRequest is independent of any persisted session.
type DraftGreetingRequest struct {
	DraftID, CWD, Locale, Timezone string
}

// SessionGreetingSource exposes only independent generation and persisted reads.
type SessionGreetingSource interface {
	SessionGreetingAvailable() bool
	GenerateDraftGreeting(context.Context, string, DraftGreetingRequest) (string, session.GreetingState, error)
	GetSessionGreeting(string) (*session.GreetingState, error)
}
