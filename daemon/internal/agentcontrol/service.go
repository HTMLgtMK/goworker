// Package agentcontrol coordinates session routing, run admission, and approvals.
package agentcontrol

import (
	"errors"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

// ErrApprovalModeNotSupported reports an approval mode the control plane cannot honor yet.
var ErrApprovalModeNotSupported = errors.New("agentcontrol: approval mode not supported")

var errSecurityStateCallbackRequired = errors.New("agentcontrol: security state callback is required")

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

func ClientPrincipal(clientID string) Principal {
	return Principal{ClientID: clientID, Kind: ClientKindClient}
}

// Service coordinates session routing, short commits, idempotency, and lifecycle references.
type Service struct {
	sessions *runtimeagent.SessionManager
	// guards serializes short commits within each session.
	guards sessionGuards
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
		requests: NewRequestRegistry(),
		bindings: NewBindingRegistry(),
		router:   router,
		journals: journals,
	}
}

func (s *Service) ReleaseConnection(clientID string) string {
	sessions := s.ReleaseConnectionSessions(clientID)
	if len(sessions) > 0 {
		return sessions[0]
	}
	return ""
}

func (s *Service) ReleaseConnectionSessions(clientID string) []string {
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

// WithSessionGuard serializes a short commit with other operations on the same session.
func (s *Service) WithSessionGuard(sessionID string, fn func() error) error {
	return s.guards.withSession(sessionID, fn)
}

func (s *Service) WithSecurityState(sessionID, clientID string, fn func(session.SecurityState) error) error {
	if fn == nil {
		return errSecurityStateCallbackRequired
	}
	return s.WithSessionGuard(sessionID, func() error {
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

func (s *Service) SetApprovalMode(sessionID, clientID string, mode session.ApprovalMode) error {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return err
	}
	return s.WithSessionGuard(sessionID, func() error {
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
	err = s.WithSessionGuard(sessionID, func() error {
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
	err = s.WithSessionGuard(sessionID, func() error {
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
	err = s.WithSessionGuard(sessionID, func() error {
		var writeErr error
		state, writeErr = rt.RevokeScopedRuleAtRevision(ruleID, expectedRevision)
		return writeErr
	})
	if err != nil {
		return session.SecurityState{}, err
	}
	return state, nil
}

func (s *Service) RevokeScopedRule(sessionID, clientID, ruleID string) error {
	rt, err := s.securityRuntime(sessionID)
	if err != nil {
		return err
	}
	return s.WithSessionGuard(sessionID, func() error {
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
