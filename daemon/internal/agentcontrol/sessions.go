package agentcontrol

import (
	"context"
	"fmt"
	"sync"

	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

// sessions.go 是会话寻址与会话级资源的窄接口:Service 不持有「当前会话」选择
// 状态(会话选择属于调用入口,不存在 Daemon 全局事实源),也不直接持有随会话
// 边界重建的 journal 资源——两者经宿主注入的窄接口解析,接口定义放在
// agentcontrol(而不是让 Service 反向依赖 plugin)。

// SessionDraft holds options selected before a session exists. Empty fields use defaults.
type SessionDraft struct {
	ApprovalMode session.ApprovalMode
	GreetingID   string
}

// SessionBinding is one connection's session selector, not a control lease or event
// subscription. Standard ACP requests use it, while extension methods name a session; an
// invalid non-empty binding is an error. Lifecycle reference counts live in BindingRegistry.
type SessionBinding struct {
	mu        sync.RWMutex
	sessionID string
	draft     SessionDraft
}

// Set records this connection's selected runtime ID. An empty value means the connection
// is in an unbound draft; it must not be routed to a process-wide current session.
// Thread-safe because request goroutines may declare and resolve concurrently.
func (b *SessionBinding) Set(id string) {
	b.mu.Lock()
	if id != b.sessionID || id == "" {
		b.draft = SessionDraft{}
	}
	b.sessionID = id
	b.mu.Unlock()
}

// Get returns this connection's selected session ID; empty means no session is bound.
func (b *SessionBinding) Get() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.sessionID
}

// SetDraftApprovalMode records a pending preference without creating a session.
func (b *SessionBinding) SetDraftApprovalMode(mode session.ApprovalMode) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sessionID != "" {
		return false
	}
	b.draft.ApprovalMode = mode
	return true
}

// Draft returns a snapshot of the unbound session's pending options.
func (b *SessionBinding) Draft() SessionDraft {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.draft
}

// bindingContextKey 是 SessionBinding 的 ctx 载体键(私有):Transport Adapter
// 把本连接的 Binding 挂上请求 ctx,经 Engine.Eval 直通命令 handler(ctx.Ctx
// 原样传递,engine.go Eval),插件的 binding 形态解析点据此取回。这是
// 「标准 ACP 会话解析优先读 Binding」的唯一通道——命令链本身没有会话参数。
type bindingContextKey struct{}

// WithBinding attaches a connection's session selector to a request context. A nil binding
// means a legacy unscoped caller; a non-nil empty binding remains explicitly unbound.
func WithBinding(ctx context.Context, b *SessionBinding) context.Context {
	if b == nil {
		return ctx
	}
	return context.WithValue(ctx, bindingContextKey{}, b)
}

// BindingFromCtx retrieves the request's connection-level selector. Nil means an unscoped
// caller; a non-nil selector with an empty ID is an explicit draft and must not use current.
func BindingFromCtx(ctx context.Context) *SessionBinding {
	b, _ := ctx.Value(bindingContextKey{}).(*SessionBinding)
	return b
}

// clientIDContextKey carries the connection ID alongside SessionBinding. It is consumed by
// /new to remove the initiator's precise lifecycle reference: SessionBinding has no client
// identity, while BindingRegistry is keyed by connection ID.
type clientIDContextKey struct{}

// WithClientID 把连接句柄挂上请求 ctx。clientID 为空串时不包装(等价无连接身份
// 的调用方,CLI/stdio/测试)。
func WithClientID(ctx context.Context, clientID string) context.Context {
	if clientID == "" {
		return ctx
	}
	return context.WithValue(ctx, clientIDContextKey{}, clientID)
}

// ClientIDFromCtx 取回请求携带的连接句柄;空 = 无连接身份的调用方(CLI 命令、
// stdio、测试),/new 收口据此跳过绑定登记摘除(无登记可摘)。
func ClientIDFromCtx(ctx context.Context) string {
	id, _ := ctx.Value(clientIDContextKey{}).(string)
	return id
}

type acpMemoryTransportGrantKey struct{}

func WithACPMemoryTransportGrant(ctx context.Context, grant memory.ACPTransportGrant) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, acpMemoryTransportGrantKey{}, grant)
}

func ACPMemoryTransportGrantFromCtx(ctx context.Context) memory.ACPTransportGrant {
	if ctx == nil {
		return memory.ACPTransportGrant{}
	}
	grant, _ := ctx.Value(acpMemoryTransportGrantKey{}).(memory.ACPTransportGrant)
	return grant
}

func HasACPMemoryTransportGrant(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	_, ok := ctx.Value(acpMemoryTransportGrantKey{}).(memory.ACPTransportGrant)
	return ok
}

type providerWriteAuthorizationKey struct{}

// WithProviderWriteAuthorization carries the ACP connection's provider-config
// write grant through command routing. Session bindings and leases are unrelated.
func WithProviderWriteAuthorization(ctx context.Context, allowed bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, providerWriteAuthorizationKey{}, allowed)
}

// ProviderWriteAuthorized reports whether a request may mutate daemon-wide config.
// Contexts without an ACP authorization marker are trusted local management paths
// such as stdin; marked ACP contexts must carry an explicit grant.
func ProviderWriteAuthorized(ctx context.Context) bool {
	if ctx == nil {
		return true
	}
	allowed, marked := ctx.Value(providerWriteAuthorizationKey{}).(bool)
	return !marked || allowed
}

// SessionRouter resolves a caller's session ID to its authoritative runtime.
// The host checks the current runtime first, then the registered-session map;
// unresolved IDs return nil rather than silently falling back to current.
type SessionRouter interface {
	RouteSession(sessionID string) *runtimeagent.SessionRuntime
}

// RunStatusJournal exposes the read-only journal queries used by RunStatus.
// Implementations must report the routed session's journal, not the current session's.
type RunStatusJournal interface {
	LastRunState(runID string) (session.RunStateRecord, bool)
	SeqRange() (earliest, latest uint64, ok bool, err error)
}

// JournalSource resolves the journal belonging to the routed runtime.
// Return a true nil when no journal exists; RunStatus then uses its in-memory fallback.
type JournalSource interface {
	RunJournal(rt *runtimeagent.SessionRuntime) RunStatusJournal
}

// sessionNotFoundErr 是「sessionID 未定位到 runtime」的统一错误(原 plugin
// runcontrol.go 同名 helper 迁入):包裹 manager 的 ErrSessionNotFound sentinel
// (errors.Is 可判,协议面映射 -32000)。覆盖三种形态:任意未注册 id、/new 已
// 收口的旧 id(诚实失败)、无活动 runtime(Init 未完成/失败回滚)。
func sessionNotFoundErr(sessionID string) error {
	return fmt.Errorf("agent: session %q: %w", sessionID, runtimeagent.ErrSessionNotFound)
}

// route 经宿主统一解析点寻址(NewService 的 router 不可为 nil;解析语义见
// SessionRouter)。
func (s *Service) route(sessionID string) *runtimeagent.SessionRuntime {
	return s.router.RouteSession(sessionID)
}
