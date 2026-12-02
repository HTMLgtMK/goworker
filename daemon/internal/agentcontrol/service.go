// Package agentcontrol 编排会话寻址、Run 控制、租约、幂等和审批授权。
// 依赖边界与锁序见 ../../docs/README.md。
package agentcontrol

import (
	"errors"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

// ErrApprovalModeNotSupported reports an approval mode the control plane cannot honor yet.
var ErrApprovalModeNotSupported = errors.New("agentcontrol: approval mode not supported")

var errSecurityStateCallbackRequired = errors.New("agentcontrol: security state callback is required")

// ClientKind 是 Principal 的调用方类别。V1 仅 Client(客户端连接);Internal
// 为后台任务/内部 Plugin 预留——「不建议使用一个默认可信的空 Principal 来绕过
// Lease」,内部调度即便不依赖 Connection Lease,也必须有明确的执行身份,不做
// 静默的可信缺省。
type ClientKind string

const (
	// ClientKindClient 是客户端连接(ACP/CLI)的调用方类别:xgw 面的约定映射是
	// Kind=Client、ClientID=connectionID(handler 工厂生成的连接句柄)。
	ClientKindClient ClientKind = "client"
	// ClientKindInternal 是进程内非连接调用方的预留类别(统一同步路径时
	// 启用;本 PR 的 Service 方法以 clientID 字符串入参,即 Client 的 ClientID)。
	ClientKindInternal ClientKind = "internal"
)

// Principal 表示提交控制操作的调用方；执行平面不依赖连接身份。
type Principal struct {
	ClientID string
	Kind     ClientKind
}

// ClientPrincipal 构造客户端连接身份；空 clientID 不具备 lease 权限。
func ClientPrincipal(clientID string) Principal {
	return Principal{ClientID: clientID, Kind: ClientKindClient}
}

// Service 是 daemon 共享的应用控制面，编排会话寻址、租约、幂等和审批。
// 每个会话的 lease 锁保护校验与提交，不能在持锁期间回调 handler。
// 幂等表和绑定表仅在短临界区内记账，不在各自的锁内执行 I/O 或回调。
// 锁序和跨层约束见 ../../docs/README.md。
type Service struct {
	// sessions 是多会话执行内核的注册表:Run 生命周期的
	// 真正所有者,Service 只编排(寻址 → fencing 校验 → 幂等 → 直转)。
	sessions *runtimeagent.SessionManager
	// leases 是 per-session control lease 注册表:fencing 的唯一实现点。
	leases *LeaseRegistry
	// requests 是 (sessionID, requestID) 幂等注册表:per-key single-flight。
	requests *RequestRegistry
	// bindings 是 per-connection 会话绑定登记(bindings.go):生命周期引用计数的
	// 唯一事实源,只服务计数与 active 判定,路由/解析不消费(架构边界收窄论证见
	// sessions.go SessionBinding 与 bindings.go 文件头)。
	bindings *BindingRegistry
	// router 是会话寻址窄接口(宿主注入):「当前会话优先 + 注册表权威」的统一
	// 解析点由 plugin 提供(RouteSession),Service 不持有会话选择状态。
	router SessionRouter
	// journals 是被路由会话的 journal 解析窄接口(宿主注入,可为 nil):RunStatus
	// 的 journal 权威分支用;nil = 宿主无 journal 面,RunStatus 走幂等表回退。
	journals JournalSource
}

// NewService 构造 Service。sessions 与 router 不可为 nil(router 承载「current
// 优先」的寻址语义,解析规则属于宿主的统一解析点);journals 可为 nil
// (纯内存宿主:RunStatus 的 journal 分支跳过,幂等表是唯一进程内观测面)。
func NewService(sessions *runtimeagent.SessionManager, router SessionRouter, journals JournalSource) *Service {
	return &Service{
		sessions: sessions,
		leases:   NewLeaseRegistry(),
		requests: NewRequestRegistry(),
		bindings: NewBindingRegistry(),
		router:   router,
		journals: journals,
	}
}

// AcquireControl 获取 (sessionID, clientID) 的 control lease:该会话空闲 → 占用
// 并返回 false;他人持有 → 显式接管(返回 true 并 slog.Info 审计);同持有者重复
// → false。RunControlSource.AcquireControl 的委托实现面消费。
func (s *Service) AcquireControl(sessionID, clientID string) bool {
	return s.leases.Acquire(sessionID, clientID)
}

// AcquireControlIfFree grants control without taking over another connection.
func (s *Service) AcquireControlIfFree(sessionID, clientID string) bool {
	return s.leases.AcquireIfFree(sessionID, clientID)
}

// ReleaseControl 释放 (sessionID, clientID) 的 control lease:仅该会话的持有者
// 本人有效,他人调用为空操作。
func (s *Service) ReleaseControl(sessionID, clientID string) {
	s.leases.Release(sessionID, clientID)
}

// HoldControl 报告 clientID 当前是否持有 sessionID 的 control lease。与 fenced
// 控制操作的 WithControl 校验共用同一判定,保证守卫语义与守卫执行点永不漂移。
func (s *Service) HoldControl(sessionID, clientID string) bool {
	return s.leases.Hold(sessionID, clientID)
}

// ReleaseConnection preserves the legacy single-ID result while clearing every lease and
// reference. New lifecycle code should use ReleaseConnectionSessions to recheck all affected IDs.
func (s *Service) ReleaseConnection(clientID string) string {
	sessions := s.ReleaseConnectionSessions(clientID)
	if len(sessions) > 0 {
		return sessions[0]
	}
	return ""
}

// ReleaseConnectionSessions releases every lease held by clientID and removes all of its
// session references. The returned IDs are sorted; lifecycle cleanup runs after this method
// returns.
func (s *Service) ReleaseConnectionSessions(clientID string) []string {
	s.leases.ReleaseConnection(clientID)
	return s.bindings.UnbindAll(clientID)
}

// BindSessionReference adds a lifecycle reference without changing the caller's other
// session references. Session selection remains the responsibility of SessionBinding.
func (s *Service) BindSessionReference(clientID, sessionID string) bool {
	return s.bindings.BindReference(clientID, sessionID)
}

// UnbindSessionReference removes precisely one session reference, used when /new detaches
// the session being replaced without dropping older sessions loaded by the same connection.
func (s *Service) UnbindSessionReference(clientID, sessionID string) bool {
	return s.bindings.UnbindReference(clientID, sessionID)
}

// UnbindSessionReferences removes all lifecycle references held by a client and returns the
// affected session IDs in sorted order. New lifecycle code should prefer exact unbinds when it
// is releasing one session rather than clearing a connection's full ledger.
func (s *Service) UnbindSessionReferences(clientID string) []string {
	return s.bindings.UnbindAll(clientID)
}

// BindSession preserves the legacy single-selected-session replacement behavior.
// Lifecycle registration for multi-session connections uses BindSessionReference.
func (s *Service) BindSession(clientID, sessionID string) string {
	return s.bindings.Bind(clientID, sessionID)
}

// ReplaceSessionReferences preserves the legacy replacement behavior and returns every
// session reference it removed. Lifecycle owners must recheck those sessions after this call.
func (s *Service) ReplaceSessionReferences(clientID, sessionID string) []string {
	return s.bindings.ReplaceReferences(clientID, sessionID)
}

// UnbindSession preserves the legacy operation that clears all references for a client.
func (s *Service) UnbindSession(clientID string) string {
	return s.bindings.Unbind(clientID)
}

// SessionBindings 返回当前绑定在 sessionID 上的全部连接 id(bindings.go
// Bindings;升序拷贝)。生命周期归零判定「绑定集合空 && 无在飞 run」与
// state=active 判定都从这里取数——它是跨连接绑定的事实源。
func (s *Service) SessionBindings(sessionID string) []string {
	return s.bindings.Bindings(sessionID)
}

// WithControl delegates to the per-session fencing guard. The holder check and short
// commit run under the same lease lock, so takeover cannot interleave with submission.
func (s *Service) WithControl(sessionID, clientID string, fn func() error) error {
	return s.leases.WithControl(sessionID, clientID, fn)
}

// WithSecurityState resolves the session, validates its persisted security state, and
// runs fn while holding the caller's control lease. Keep the callback short; takeover
// cannot interleave with the read or callback.
func (s *Service) WithSecurityState(sessionID, clientID string, fn func(session.SecurityState) error) error {
	if fn == nil {
		return errSecurityStateCallbackRequired
	}
	return s.WithControl(sessionID, clientID, func() error {
		rt, err := s.securityRuntime(sessionID)
		if err != nil {
			return err
		}
		state, err := rt.SecurityState()
		if err != nil {
			return err
		}
		return fn(state)
	})
}

// SecurityPersistenceAvailable reports whether this session has a backing security store.
func (s *Service) SecurityPersistenceAvailable(sessionID string) bool {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return false
	}
	sess := rt.Session()
	return sess != nil && sess.SecurityPersistenceAvailable()
}

// GetSecurityState reads the routed session's security state while holding its
// control lease. Security changes are fenced against both takeover and runtime archive.
func (s *Service) GetSecurityState(sessionID, clientID string) (session.SecurityState, error) {
	var state session.SecurityState
	err := s.WithSecurityState(sessionID, clientID, func(current session.SecurityState) error {
		state = current
		return nil
	})
	if err != nil {
		return session.SecurityState{}, err
	}
	return state, nil
}

// ListScopedRules returns defensive copies of the current session's grants.
func (s *Service) ListScopedRules(sessionID, clientID string) ([]session.ScopedRule, error) {
	state, err := s.GetSecurityState(sessionID, clientID)
	if err != nil {
		return nil, err
	}
	return state.Rules, nil
}

// SetApprovalMode commits a session mode change under the caller's control lease.
func (s *Service) SetApprovalMode(sessionID, clientID string, mode session.ApprovalMode) error {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return err
	}
	return s.WithControl(sessionID, clientID, func() error {
		if mode == session.ApprovalModeAcceptEdits {
			return ErrApprovalModeNotSupported
		}
		return rt.SetApprovalMode(mode)
	})
}

// SetApprovalModeAtRevision commits a mode change if the persisted session revision is current.
func (s *Service) SetApprovalModeAtRevision(sessionID, clientID string, expectedRevision uint64, mode session.ApprovalMode) (session.SecurityState, error) {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return session.SecurityState{}, err
	}
	var state session.SecurityState
	err = s.WithControl(sessionID, clientID, func() error {
		if mode == session.ApprovalModeAcceptEdits {
			return ErrApprovalModeNotSupported
		}
		var writeErr error
		state, writeErr = rt.SetApprovalModeAtRevision(expectedRevision, mode)
		return writeErr
	})
	if err != nil {
		return session.SecurityState{}, err
	}
	return state, nil
}

// AddScopedRuleAtRevision adds one session grant with revision compare-and-write.
func (s *Service) AddScopedRuleAtRevision(sessionID, clientID string, rule session.ScopedRule, expectedRevision uint64) (session.SecurityState, bool, error) {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return session.SecurityState{}, false, err
	}
	var state session.SecurityState
	var added bool
	err = s.WithControl(sessionID, clientID, func() error {
		var writeErr error
		state, added, writeErr = rt.AddScopedRuleAtRevision(rule, expectedRevision)
		return writeErr
	})
	if err != nil {
		return session.SecurityState{}, false, err
	}
	return state, added, nil
}

// RevokeScopedRuleAtRevision removes one session grant with revision compare-and-write.
func (s *Service) RevokeScopedRuleAtRevision(sessionID, clientID, ruleID string, expectedRevision uint64) (session.SecurityState, error) {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return session.SecurityState{}, err
	}
	var state session.SecurityState
	err = s.WithControl(sessionID, clientID, func() error {
		var writeErr error
		state, writeErr = rt.RevokeScopedRuleAtRevision(ruleID, expectedRevision)
		return writeErr
	})
	if err != nil {
		return session.SecurityState{}, err
	}
	return state, nil
}

// RevokeScopedRule removes one grant from the routed session under the caller's control lease.
func (s *Service) RevokeScopedRule(sessionID, clientID, ruleID string) error {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return err
	}
	return s.WithControl(sessionID, clientID, func() error {
		return rt.RevokeScopedRule(ruleID)
	})
}

func (s *Service) securityRuntime(sessionID string) (*runtimeagent.SessionRuntime, error) {
	if sessionID == "" {
		return nil, sessionNotFoundErr(sessionID)
	}
	rt := s.route(sessionID)
	if rt == nil || rt.ID != sessionID {
		return nil, sessionNotFoundErr(sessionID)
	}
	return rt, nil
}

// TrackedRequest 返回 (sessionID, requestID) 的已记账 RunHandle(幂等表按键直查
// 的观测面):RunStatus 的纯内存回退消费按 (sessionID, runID) 的反查
// (RequestRegistry.byRun),本方法供「按 requestId 观测」与测试断言
// 「拒绝路径不入表」消费。ok=false = 该键无记账(含空 requestID)。
func (s *Service) TrackedRequest(sessionID, requestID string) (runtimeagent.RunHandle, bool) {
	return s.requests.Tracked(sessionID, requestID)
}
