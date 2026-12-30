// Package agent 是 ai-runtime 的 agent SDK：把 ai-core 引擎 + 工具装配 + 记忆 +
// 沙箱策略 + 会话持久化组装成可复用的 Session，宿主（daemon）自行做 plugin 封装。
//
// 类型定义集中在本文件；实现分布在 session.go/checkpoint.go/memory_adapter.go 等。
package agent

import (
	"context"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/observe"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

type RunRequest struct {
	LifecycleParent context.Context // optional lifecycle correlation context, never a cancellation source
	Input           core.AgentInput
	// QueueDeadline bounds admission-to-start; ExecutionTimeout starts only with execution. Zero disables either limit.
	QueueDeadline    time.Time
	ExecutionTimeout time.Duration
	// ValidateStart rechecks host-owned constraints immediately before execution; never reenters the gate.
	ValidateStart func() error
	// RequirePersistentJournal opts into durable admission even on runtimes
	// with optional persistence. No accepted handle is returned without it.
	RequirePersistentJournal bool
	// PublishInputOnStart includes the input's text projection in run.started.
	// Hosts use it for externally initiated inputs not already displayed by a client.
	PublishInputOnStart bool
	// Managed runs capture current config at execution; direct Session.Run callers may supply a snapshot.
	Config *runtimeconfig.Config
	// ToolOptions controls runtime default-tool collection for this run. The zero value
	// preserves the normal tool set; request-scoped tools are independent.
	ToolOptions ToolCollectionOptions
	// ToolSource 是本轮请求的连接级工具源（nil = 无）。
	// 惰性调用：probe 发生在 Session.Run 收集工具的时机。
	ToolSource  func(ctx context.Context) []core.Tool
	MemoryGrant memory.RunGrant

	securitySnapshot *session.SecurityState
}

// ToolCollectionOptions controls which built-in tools are collected for a run.
// The zero value preserves the normal tool set; request-scoped tools are independent.
type RunMemoryAccess struct {
	Actor     memory.Actor
	Grant     memory.RunGrant
	Scope     memory.Scope
	SessionID string
}

func (a RunMemoryAccess) Validate() error {
	return a.Grant.ValidateRecallAccess(a.Actor, a.SessionID, a.Scope)
}

type ToolCollectionOptions struct {
	DisableDefaultTools bool
	// HostTools collects host-owned tools separately from request tool sources.
	HostTools    *core.HostToolCollector
	MemoryAccess RunMemoryAccess
}

type RenderKind string

const (
	KindText       RenderKind = "text"
	KindThinking   RenderKind = "thinking"
	KindToolCall   RenderKind = "tool_call"
	KindToolResult RenderKind = "tool_result"
)

type RunCallbacks struct {
	Write func(string)
	// WriteToken 是 terminal renderer 的兼容回调；新 frontend 应消费 EmitToken 的结构化语义。
	WriteToken func(kind RenderKind, content string, done bool)
	// EmitToken forwards a user-visible core token without discarding structured tool correlation.
	EmitToken func(core.Token)
	Decide    func(*hitl.InterruptRequest) hitl.Decision
	Publish   func(event string, data any)
}

// Session 是一段会话：收敛会话状态（conversation/usage）与核心操作（Run/Compact/…）。
// NewSession 创建会话（Init / /new 各一次）；/new 用新实例替换旧实例，旧会话状态随对象回收。
type Session struct {
	mu           sync.Mutex
	conversation []core.Message
	usage        *core.UsageTracker
	audit        *sandbox.AuditLogger // 命令决策审计：配置开启 + 首次 Run 惰性打开，会话生命周期复用
	workDir      string               // 会话工作目录（SessionDeps.CWD 的运行时可变副本，锁内读写）

	securityMu    sync.Mutex
	securityState session.SecurityState

	// titleOnce is the default when the host does not provide a logical-session guard.
	titleOnce sync.Once

	deps SessionDeps
}

// ConversationStore 是 Session 持久化操作的最小接口；*session.Store 实现该接口。
// Archive、SetHead、Checkpoints 仅由宿主使用，不纳入此接口。
type ConversationStore interface {
	ActiveView() []core.Message
	Commit(msgs []core.Message) ([]core.Message, error)
	Compact(coveredFrom, coveredTo, summary string) error
	Checkpoint(preview string) error
	PendingAfterCursor() []core.Message
	AdvanceCursor(id string) error
}

// RunStateJournal 是 Run 状态持久化接口；*session.RunJournalStore 实现它。
// State 使用 string，避免 session 反向依赖 agent。
type AdmittedEvidenceCommitter interface {
	CommitAdmittedInput(msgs []core.Message, inputMsgID string, grant memory.RunGrant) ([]core.Message, bool, error)
}

type RunStateJournal interface {
	AppendState(rec session.RunStateRecord) error
}

// SecurityStateStore persists approval mode and scoped grants for one logical session.
type SecurityStateStore interface {
	SecurityState() session.SecurityState
	SetApprovalMode(session.ApprovalMode) error
	AddScopedRule(session.ScopedRule) error
	RevokeScopedRule(id string) error
}

// SecurityStateRevisionStore provides atomic compare-and-write security mutations.
type SecurityStateRevisionStore interface {
	SetApprovalModeAtRevision(expectedRevision uint64, mode session.ApprovalMode) error
	AddScopedRuleAtRevision(rule session.ScopedRule, expectedRevision uint64) (bool, error)
	RevokeScopedRuleAtRevision(id string, expectedRevision uint64) error
}

// SessionDeps 是会话构造输入包：插件级资源 + 本会话参数，Init 组装后每次 NewSession 复用。
// 其余字段跨会话不变。可变资源（instructions）的装载在 plugin 层，这里只收最终值。
type SessionDeps struct {
	AgentMiddlewareFactories []func() core.Middleware                          // per-run optional feature middleware; policy remains last
	RunMiddlewares           []RunMiddleware                                   // optional generic run lifecycle hooks
	Observer                 observe.Observer                                  // Optional host-owned telemetry sink; nil disables observation.
	InitialApprovalMode      session.ApprovalMode                              // Initial mode for a newly created in-memory session.
	Config                   *runtimeconfig.Config                             // Initial runtime configuration.
	ConfigSnapshot           func() *runtimeconfig.Config                      // Current global config; called once for each accepted run.
	ValidateCWD              func(cwd string, cfg *runtimeconfig.Config) error // Revalidates an existing CWD against the immutable config snapshot used by this run.
	AuditDir                 string                                            // sandbox 审计落盘目录
	CWD                      string                                            // 会话工作目录（client 经 wire 声明、宿主校验后注入）；空 = 未声明，工具回退 cfg.AllowedWorkDir
	Memory                   *memory.Client                                    // nil = 禁用
	MemoryReader             memory.RunReaderCapability
	MemoryScope              memory.Scope
	// CollectTools assembles built-in, plugin, and session resources for each run.
	CollectTools         func(cfg *sandbox.Config, options ToolCollectionOptions) []core.Tool
	NewProvider          func(cfg *runtimeconfig.Config) (core.Provider, error)            // 按当前 default_provider 构造协议适配器
	NewReviewer          func(cfg *runtimeconfig.Config) (middlewares.AutoReviewer, error) // 构造独立审查请求，可复用聊天 provider 配置
	Instruction          *memory.InstructionSet                                            // 会话边界刷新（Init / /new 经 startSession 重载）
	Store                ConversationStore                                                 // nil = 持久化禁用（接口字段必须真 nil，typed-nil 会让禁用判断失效）
	EvidenceCommitter    AdmittedEvidenceCommitter                                         // nil = no memory evidence admission
	EvidenceSignals      chan<- memory.EvidenceSignal                                      // bounded nonblocking committed-evidence hints
	SecurityStore        SecurityStateStore                                                // nil = session 安全状态不可持久化
	RunJournal           RunStateJournal                                                   // nil = Run 状态不持久化（接口字段必须真 nil，typed-nil 陷阱同 Store）
	RunEvents            EventJournal                                                      // nil = 不启用事件流（P2+P3 的 daemon 不接线，openQuestion ④；P5 随 x-goworker 协议接入；接口字段必须真 nil，typed-nil 陷阱同 Store/RunJournal）
	PersistAllowRule     func(sandbox.AllowRule) error                                     // Deprecated: session approvals do not write global bash rules.
	PersistToolAllowRule func(sandbox.ToolAllowRule) error                                 // Deprecated: session approvals do not write global tool rules.
	// TitleStore 是标题中间件的持久化面（nil = 自动标题禁用）。中间件在 AfterAgent
	// 点位提议一次，判断与写回都在中间件内完成；接口字段必须真 nil，typed-nil 会让
	// 禁用判断失效。*session.Store 实现它。
	TitleStore middlewares.TitleStore
	// TitleOnce may be shared by sessions reconstructed for the same logical conversation.
	TitleOnce *sync.Once
	// SessionEvent delivers live session notifications independently of a run's callbacks.
	SessionEvent func(event string, data any)
}
