package acp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"unicode/utf8"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

// newConnectionID 生成连接级稳定句柄:conn_ 前缀 + crypto/rand 8 字节 hex,
// 形态对齐 ai-acp newSessionID 的 sess_%x(server.go:430-432)。熵不足是进程级
// 致命错误,panic 语义与 ai-acp 同型。
func newConnectionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("acp: generate connection id: " + err.Error())
	}
	return fmt.Sprintf("conn_%x", b[:])
}

// xgwEventSink 是订阅泵的下行通知面:窄接口 type-assert,不绑定 ai-acp
// 具体类型——*aiacp.Server 内嵌 *Peer 满足(Peer.Notify 导出,peer.go:101)。
// Notify 经 Conn.writeMu 串行化(protocol/jsonrpc.go:472),泵并发调用与服务端
// 自身的 session/update 写入互不踩踏;连接关闭后 Notify 返回错误(泵据此退出)。
type xgwEventSink interface {
	Notify(method string, params any) error
}

// xgwSubscription owns one event pump and its subscription contract. Pointer identity lets an
// old pump avoid deleting a replacement; stop closes done before cancelling the SDK subscription,
// so the pump exits promptly and drops buffered stale events. stop is idempotent.
type xgwSubscription struct {
	sub      agentcontrol.EventSubscription
	done     chan struct{}
	stopOnce sync.Once
}

// stop 收掉一条订阅:先关 done(协议泵就此退出,不再消费)、再 Close 订阅契约
// (SDK 订阅的 ctx cancel,hub 泵随之退出并关闭投递通道)。幂等:detach 与断连
// Close 对同一订阅的竞争收敛到恰好一次。
func (s *xgwSubscription) stop() {
	s.stopOnce.Do(func() {
		close(s.done)
		_ = s.sub.Close()
	})
}

// xgwRegistry is built before Server.Start. Registered RPC methods and outgoing
// notifications are the single source used by x-goworker/capabilities.
type xgwRegistry struct {
	mu            sync.RWMutex
	methods       []string
	notifications []string
	seenMethods   map[string]struct{}
	seenNotifs    map[string]struct{}
}

func newXGWRegistry() *xgwRegistry {
	return &xgwRegistry{
		methods:       make([]string, 0),
		notifications: make([]string, 0),
		seenMethods:   make(map[string]struct{}),
		seenNotifs:    make(map[string]struct{}),
	}
}

func (h *FrontendHandler) registerXGWMethod(
	server *aiacp.Server,
	method string,
	handler func(context.Context, json.RawMessage) (any, error),
) {
	if server == nil || h.xgwRegistry == nil || method == "" || handler == nil {
		panic("acp: invalid x-goworker method registration")
	}
	registry := h.xgwRegistry
	registry.mu.Lock()
	if _, duplicate := registry.seenMethods[method]; duplicate {
		registry.mu.Unlock()
		panic("acp: duplicate x-goworker method registration: " + method)
	}
	registry.seenMethods[method] = struct{}{}
	registry.methods = append(registry.methods, method)
	registry.mu.Unlock()
	server.Handle(method, handler)
}

func (h *FrontendHandler) registerXGWNotification(notification string) {
	if h.xgwRegistry == nil || notification == "" {
		panic("acp: invalid x-goworker notification registration")
	}
	registry := h.xgwRegistry
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if _, duplicate := registry.seenNotifs[notification]; duplicate {
		panic("acp: duplicate x-goworker notification registration: " + notification)
	}
	registry.seenNotifs[notification] = struct{}{}
	registry.notifications = append(registry.notifications, notification)
}

func (h *FrontendHandler) xgwCapabilities(context.Context, json.RawMessage) (any, error) {
	registry := h.xgwRegistry
	if registry == nil {
		return xgwprotocol.CapabilitiesResult{
			Methods:       []string{},
			Notifications: []string{},
		}, nil
	}
	clientSupportsNotifications := h.clientSupportsSecurityNotifications()
	registry.mu.RLock()
	methods := append([]string{}, registry.methods...)
	notifications := append([]string{}, registry.notifications...)
	registry.mu.RUnlock()
	// Registered handlers continue to fail closed if the store becomes
	// unavailable after connection setup; discovery reflects this too.
	if !h.scheduler.Available() {
		filtered := methods[:0]
		for _, method := range methods {
			if !strings.HasPrefix(method, "x-goworker/cron/") {
				filtered = append(filtered, method)
			}
		}
		methods = filtered
	}
	if !clientSupportsNotifications {
		filtered := notifications[:0]
		for _, notification := range notifications {
			if notification != xgwprotocol.NotificationSessionSecurityUpdated {
				filtered = append(filtered, notification)
			}
		}
		notifications = filtered
	}
	return xgwprotocol.CapabilitiesResult{Methods: methods, Notifications: notifications}, nil
}

func (h *FrontendHandler) clientSupportsSecurityNotifications() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.clientSecurityNotifications
}

// registerXGWMethods installs daemon extensions before server.Start, only on
// FrontendHandler instances; other handlers retain method-not-found fallback. Each
// method is registered only when its backend interface exists.
func registerXGWMethods(server *aiacp.Server, handler aiacp.SessionHandler) {
	fh, ok := handler.(*FrontendHandler)
	if !ok {
		return
	}
	fh.xgwRegistry = newXGWRegistry()
	fh.registerXGWMethod(server, XMethodCapabilities, fh.xgwCapabilities)
	fh.registerScheduleMethods(server)

	if fh.runs != nil {
		fh.events = server
		fh.registerXGWMethod(server, XMethodRunStart, fh.xgwRunStart)
		fh.registerXGWMethod(server, XMethodRunGet, fh.xgwRunGet)
		fh.registerXGWMethod(server, XMethodRunCancel, fh.xgwRunCancel)
		fh.registerXGWMethod(server, XMethodApprovalRespond, fh.xgwApprovalRespond)
		fh.registerXGWMethod(server, XMethodSessionAttach, fh.xgwSessionAttach)
		fh.registerXGWMethod(server, XMethodSessionDetach, fh.xgwSessionDetach)
		fh.registerXGWNotification(serverNotificationSessionEvents)
		if fh.security != nil && fh.securityNotifications {
			fh.registerXGWNotification(xgwprotocol.NotificationSessionSecurityUpdated)
		}
	}
	if fh.legacyRules != nil {
		fh.registerXGWMethod(server, XMethodLegacyRulesPreview, fh.xgwLegacyRulesPreview)
	}
	if fh.legacyRuleImporter != nil && fh.security != nil {
		fh.registerXGWMethod(server, XMethodLegacyRulesImport, fh.xgwLegacyRulesImport)
	}
	if fh.security != nil {
		fh.registerXGWMethod(server, XMethodSessionSecurityGet, fh.xgwSessionSecurityGet)
		fh.registerXGWMethod(server, XMethodSessionSecuritySet, fh.xgwSessionSecuritySet)
		fh.registerXGWMethod(server, XMethodSessionSecurityRulesList, fh.xgwSessionSecurityRulesList)
		fh.registerXGWMethod(server, XMethodSessionSecurityRuleRevoke, fh.xgwSessionSecurityRuleRevoke)
	}
	if fh.multi != nil {
		fh.registerXGWMethod(server, XMethodSessionArchive, fh.xgwSessionArchive)
	}
	if fh.greetingSource != nil {
		if _, ok := fh.multi.(model.DraftTransactionalBoundSessionCreator); ok {
			fh.registerXGWMethod(server, xgwprotocol.MethodGreetingGenerate, fh.xgwGreetingGenerate)
			fh.registerXGWMethod(server, xgwprotocol.MethodSessionGreetingGet, fh.xgwSessionGreetingGet)
		}
	}
	if fh.titleReader != nil {
		fh.registerXGWMethod(server, XMethodSessionTitleGet, fh.xgwSessionTitleGet)
	}
	if fh.titleSource != nil {
		fh.registerXGWMethod(server, XMethodSessionTitleSet, fh.xgwSessionTitleSet)
	}
	if fh.titleGenerator != nil {
		fh.registerXGWMethod(server, XMethodSessionTitleGenerate, fh.xgwSessionTitleGenerate)
	}
	if fh.sessions != nil {
		fh.registerXGWMethod(server, XMethodSessionModes, fh.xgwSessionModes)
		if _, ok := fh.sessions.(defaultApprovalModeSource); ok {
			fh.registerXGWMethod(server, xgwprotocol.MethodSessionDefaultsGet, fh.xgwSessionDefaultsGet)
		}
	}
	if writer, ok := fh.sessions.(defaultApprovalModeWriter); ok && fh.providerWriteAllowed && writer.DefaultApprovalModeWriteAvailable() {
		fh.registerXGWMethod(server, xgwprotocol.MethodSessionDefaultsSet, fh.xgwSessionDefaultsSet)
	}
	if fh.commands != nil {
		fh.registerXGWMethod(server, XMethodCommandsList, fh.xgwCommandsList)
	}
	registerXGWProviderMethods(server, fh)
}

const serverNotificationSessionEvents = XMethodSessionEvents

const agentSessionSecurityUpdatedEvent = "session.security.updated"

func supportsSessionSecurityNotifications(capabilities protocol.ClientCapabilities) bool {
	capability, ok := capabilities.Get(xgwprotocol.SessionSecurityNotificationsCapabilityKey)
	if !ok {
		return false
	}
	data, err := json.Marshal(capability)
	if err != nil {
		return false
	}
	var declared struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &declared); err != nil {
		return false
	}
	return declared.Version == xgwprotocol.SessionSecurityVersion
}

// xgw.go implements FrontendHandler's x-goworker methods and connection cleanup.
// Public wire names and types live in daemon/xgoworker/protocol.

func (h *FrontendHandler) xgwRunStart(ctx context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodRunStart)
	}
	var req XRunStartParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodRunStart, err)
	}
	if req.RequestID == "" {
		return nil, xgwError("%s: requestId is required (idempotency key)", XMethodRunStart)
	}
	if !h.waitDeviceTools(ctx) {
		return nil, protocol.ErrClosed
	}
	h.bindDeviceTools(req.SessionID)
	options := model.RunToolOptions{
		ToolOptions:    model.ToolCollectionOptions{DisableDefaultTools: h.mobileClientEnabled()},
		ToolSource:     h.deviceToolSource(req.SessionID),
		TransportGrant: h.memoryTransportGrant,
	}
	runID, state, err := h.runs.StartRun(req.SessionID, h.connectionID, req.Input, req.RequestID, options)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodRunStart, err)
	}
	return XRunStartResult{RunID: runID, State: state}, nil
}

func (h *FrontendHandler) xgwRunGet(_ context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodRunGet)
	}
	var req XRunGetParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodRunGet, err)
	}
	state, latestSeq, replayIntegrity, err := h.runs.RunStatus(req.SessionID, req.RunID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodRunGet, err)
	}
	return XRunGetResult{State: state, LatestSeq: latestSeq, ReplayIntegrity: replayIntegrity}, nil
}

func (h *FrontendHandler) xgwRunCancel(_ context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodRunCancel)
	}
	var req XRunCancelParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodRunCancel, err)
	}
	if err := h.runs.CancelRun(req.SessionID, h.connectionID, req.RunID); err != nil {
		return nil, xgwError("%s: %v", XMethodRunCancel, err)
	}
	return XRunCancelResult{Accepted: true}, nil
}

func (h *FrontendHandler) xgwLegacyRulesPreview(_ context.Context, params json.RawMessage) (any, error) {
	var req XLegacyRulesPreviewParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodLegacyRulesPreview, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodLegacyRulesPreview, err)
	}
	if h.legacyRules == nil {
		return nil, xgwError("x-goworker: %s not supported: backend has no legacy rules preview capability", XMethodLegacyRulesPreview)
	}
	candidates, err := h.legacyRules.PreviewLegacyRules(req.SessionID, h.connectionID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodLegacyRulesPreview, err)
	}
	return XLegacyRulesPreviewResult{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID, Candidates: candidates,
	}, nil
}

func (h *FrontendHandler) xgwLegacyRulesImport(_ context.Context, params json.RawMessage) (any, error) {
	var req xgwprotocol.XLegacyRulesImportParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodLegacyRulesImport, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodLegacyRulesImport, err)
	}
	if h.legacyRuleImporter == nil || h.security == nil {
		return nil, xgwError("x-goworker: %s not supported: backend has no legacy rules import capability", XMethodLegacyRulesImport)
	}
	state, imported, err := h.legacyRuleImporter.ImportLegacyRules(req.SessionID, h.connectionID, *req.ExpectedRevision, req.RuleIDs)
	if err != nil {
		if len(imported) > 0 {
			processed := make([]string, 0, len(imported))
			for _, result := range imported {
				processed = append(processed, result.SourceRuleID)
			}
			return nil, xgwError("%s: %v; processed source rule IDs %s before failure, refresh session security rules", XMethodLegacyRulesImport, err, strings.Join(processed, ", "))
		}
		return nil, xgwError("%s: %v", XMethodLegacyRulesImport, err)
	}
	return xgwprotocol.XLegacyRulesImportResult{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID,
		Revision: state.Revision, Imported: imported,
	}, nil
}

func (h *FrontendHandler) xgwSessionSecurityGet(_ context.Context, params json.RawMessage) (any, error) {
	var req XSessionSecurityGetParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityGet, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityGet, err)
	}
	state, err := h.security.GetSecurityState(req.SessionID, h.connectionID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionSecurityGet, err)
	}
	persistenceAvailable := false // Unknown sources must not claim durable security state.
	if source, ok := h.security.(interface{ SecurityPersistenceAvailable(string) bool }); ok {
		persistenceAvailable = source.SecurityPersistenceAvailable(req.SessionID)
	}
	return XSessionSecurityGetResult{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID,
		ApprovalMode: SessionApprovalMode(state.ApprovalMode), Revision: state.Revision,
		PersistenceAvailable: persistenceAvailable, Rules: xgwSecurityRules(state.Rules),
	}, nil
}

func (h *FrontendHandler) xgwSessionSecuritySet(_ context.Context, params json.RawMessage) (any, error) {
	var req XSessionSecuritySetParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecuritySet, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecuritySet, err)
	}
	state, err := h.security.SetApprovalModeAtRevision(req.SessionID, h.connectionID, *req.ExpectedRevision, session.ApprovalMode(req.ApprovalMode))
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionSecuritySet, err)
	}
	return XSessionSecuritySetResult{Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID, ApprovalMode: SessionApprovalMode(state.ApprovalMode), Revision: state.Revision}, nil
}

func (h *FrontendHandler) xgwSessionSecurityRulesList(_ context.Context, params json.RawMessage) (any, error) {
	var req XSessionSecurityRulesListParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityRulesList, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityRulesList, err)
	}
	state, err := h.security.GetSecurityState(req.SessionID, h.connectionID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionSecurityRulesList, err)
	}
	return XSessionSecurityRulesListResult{Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID, Revision: state.Revision, Rules: xgwSecurityRules(state.Rules)}, nil
}

func (h *FrontendHandler) xgwSessionSecurityRuleRevoke(_ context.Context, params json.RawMessage) (any, error) {
	var req XSessionSecurityRuleRevokeParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityRuleRevoke, err)
	}
	if err := req.Validate(); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionSecurityRuleRevoke, err)
	}
	state, err := h.security.RevokeScopedRuleAtRevision(req.SessionID, h.connectionID, req.RuleID, *req.ExpectedRevision)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionSecurityRuleRevoke, err)
	}
	return XSessionSecurityRuleRevokeResult{Version: xgwprotocol.SessionSecurityVersion, SessionID: req.SessionID, RuleID: req.RuleID, Revision: state.Revision}, nil
}

func xgwSecurityRules(rules []session.ScopedRule) []XSessionSecurityRule {
	result := make([]XSessionSecurityRule, 0, len(rules))
	for _, rule := range rules {
		origin := xgwprotocol.SessionSecurityRuleOriginManual
		if rule.Origin == session.ScopedRuleOriginLegacyImport {
			origin = xgwprotocol.SessionSecurityRuleOriginLegacyImport
		}
		result = append(result, XSessionSecurityRule{
			ID: rule.ID, Origin: origin, SourceRuleID: rule.SourceRuleID,
			ToolID: rule.ToolID, Scope: append(json.RawMessage(nil), rule.Scope...),
			Risk: rule.Risk, Effects: append([]string(nil), rule.Effects...), CreatedAt: rule.CreatedAt,
		})
	}
	return result
}

func (h *FrontendHandler) xgwSessionArchive(_ context.Context, params json.RawMessage) (any, error) {
	if h.multi == nil {
		return nil, xgwNotAvailableError(XMethodSessionArchive)
	}
	var req XSessionArchiveParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionArchive, err)
	}
	if req.SessionID == "" {
		return nil, xgwError("%s: sessionId is required", XMethodSessionArchive)
	}
	// 管理门禁：满即 busy（瞬态），绝不排队攥住门禁（tryAcquire 语义）。
	if !h.gate.tryAcquire() {
		return nil, sessionBusyError()
	}
	err := h.multi.ArchiveSession(req.SessionID, h.connectionID)
	h.gate.release()
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionArchive, err)
	}
	return XSessionArchiveResult{Archived: true}, nil
}

func (h *FrontendHandler) xgwSessionTitleGet(_ context.Context, params json.RawMessage) (any, error) {
	if h.titleReader == nil {
		return nil, xgwNotAvailableError(XMethodSessionTitleGet)
	}
	var req XSessionTitleGetParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionTitleGet, err)
	}
	if req.SessionID == "" {
		return nil, xgwError("%s: sessionId is required", XMethodSessionTitleGet)
	}
	state, err := h.titleReader.GetSessionTitle(req.SessionID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionTitleGet, err)
	}
	return XSessionTitleGetResult{Title: state.Title, TitleVersion: state.TitleVersion}, nil
}

const maxSessionTitleRunes = 80

func (h *FrontendHandler) xgwSessionTitleSet(_ context.Context, params json.RawMessage) (any, error) {
	if h.titleSource == nil {
		return nil, xgwNotAvailableError(XMethodSessionTitleSet)
	}
	var req XSessionTitleSetParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionTitleSet, err)
	}
	if req.SessionID == "" {
		return nil, xgwError("%s: sessionId is required", XMethodSessionTitleSet)
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		return nil, xgwError("%s: title is required", XMethodSessionTitleSet)
	}
	if utf8.RuneCountInString(title) > maxSessionTitleRunes {
		return nil, xgwError("%s: title must be at most %d characters", XMethodSessionTitleSet, maxSessionTitleRunes)
	}
	if err := h.titleSource.SetSessionTitle(req.SessionID, h.connectionID, title); err != nil {
		return nil, xgwError("%s: %v", XMethodSessionTitleSet, err)
	}
	return XSessionTitleSetResult{Updated: true}, nil
}

func (h *FrontendHandler) xgwSessionTitleGenerate(_ context.Context, params json.RawMessage) (any, error) {
	if h.titleGenerator == nil {
		return nil, xgwNotAvailableError(XMethodSessionTitleGenerate)
	}
	var req XSessionTitleGenerateParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionTitleGenerate, err)
	}
	if req.SessionID == "" {
		return nil, xgwError("%s: sessionId is required", XMethodSessionTitleGenerate)
	}
	title, err := h.titleGenerator.GenerateSessionTitle(req.SessionID, h.connectionID)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionTitleGenerate, err)
	}
	return XSessionTitleGenerateResult{Title: title, Source: "manual"}, nil
}

// xgwSessionModes 处理 x-goworker/session/modes（Plan B 任务3）：无 session 即取
// daemon 的 modes 声明（数据源 cfg.LLM providers，与 session/new 响应同源同形）。
// 只读、无门禁——纯展示数据，草稿面板在 session/new 之前渲染模型下拉用。
func (h *FrontendHandler) xgwSessionModes(_ context.Context, _ json.RawMessage) (any, error) {
	if h.sessions == nil {
		return nil, xgwError("%s: session capabilities unavailable", XMethodSessionModes)
	}
	state := h.sessions.SessionModes()
	if state == nil {
		return XSessionModesResult{AvailableModes: []SessionModeChoice{}}, nil
	}
	choices := make([]SessionModeChoice, 0, len(state.AvailableModes))
	for _, mode := range state.AvailableModes {
		choices = append(choices, SessionModeChoice{ID: mode.ID, Name: mode.Name, Description: mode.Description})
	}
	return XSessionModesResult{CurrentModeID: state.CurrentModeID, AvailableModes: choices}, nil
}

// xgwCommandsList serves the daemon-level slash command table without a session: the
// registry is global (plugin commands), and lazy draft pages need it before any
// session exists. Same source data as available_commands_update, so the wire list
// matches what a session receives exactly (aliases expanded, "daemon" source tag).
func (h *FrontendHandler) xgwCommandsList(_ context.Context, _ json.RawMessage) (any, error) {
	if h.commands == nil {
		return nil, xgwError("%s: command table unavailable", XMethodCommandsList)
	}
	return XCommandsResult{Commands: availableCommandsFromDomain(h.commands())}, nil
}

func (h *FrontendHandler) xgwApprovalRespond(_ context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodApprovalRespond)
	}
	var req XApprovalRespondParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodApprovalRespond, err)
	}
	decision, err := xgwDecisionFromWire(req.Decision)
	if err != nil {
		return nil, err
	}
	if err := h.runs.ResolveApproval(req.SessionID, h.connectionID, req.RequestID, decision); err != nil {
		return nil, xgwError("%s: %v", XMethodApprovalRespond, err)
	}
	return XApprovalRespondResult{Accepted: true}, nil
}

// xgwSessionAttach prepares the subscription outside h.mu, then commits its lifecycle
// reference and replacement under the connection's close barrier. Clients deduplicate
// by sequence because successive subscriptions can briefly overlap.
func (h *FrontendHandler) xgwSessionAttach(ctx context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodSessionAttach)
	}
	if h.events == nil {
		return nil, xgwError("%s: no event sink (handler not registered via registerXGWMethods)", XMethodSessionAttach)
	}
	var req XSessionAttachParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionAttach, err)
	}
	if _, err := xgwAttachMode(req.Mode); err != nil {
		return nil, err
	}
	if !h.waitDeviceTools(ctx) {
		return nil, protocol.ErrClosed
	}

	res, err := h.runs.SubscribeEvents(req.SessionID, req.AfterSeq)
	if err != nil {
		return nil, xgwError("%s: %v", XMethodSessionAttach, err)
	}
	// 测试钩子:挂在 SubscribeEvents 成功与提交临界区之间的
	// 真实锁外边界——此处 Close/detach 并发插入即生产可达交错;钩子内跑
	// Close/detach(它们取 h.mu,本 goroutine 未持锁,不会自锁)。生产恒 nil;
	// 提交临界区内的 closed 检查负责把钩子期间发生的状态变化收束为显式拒绝。
	if h.preCommitHook != nil {
		h.preCommitHook()
	}

	sub := &xgwSubscription{sub: res.Subscription, done: make(chan struct{})}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		_ = res.Subscription.Close()
		return nil, xgwError("%s: connection closed", XMethodSessionAttach)
	}
	if lifecycle, ok := h.runs.(model.SessionAttachmentLifecycle); ok && !lifecycle.RetainSessionAttachment(req.SessionID, h.connectionID, res.Runtime) {
		h.mu.Unlock()
		_ = res.Subscription.Close()
		return nil, xgwError("%s: session unavailable", XMethodSessionAttach)
	}
	h.bindDeviceToolsLocked(req.SessionID)
	if h.subs == nil {
		h.subs = make(map[string]*xgwSubscription)
	}
	old := h.subs[req.SessionID]
	h.subs[req.SessionID] = sub
	h.mu.Unlock()
	if old != nil {
		old.stop()
	}
	go h.pumpSessionEvents(req.SessionID, sub, res.Subscription.Events(), h.events)

	// Attach returns the subscription's active-run snapshot, latest sequence, and replay
	// integrity. latestSeq is descriptive only; clients advance cursors only after applying
	// events. Unknown prior history or sticky write failures mean replay is not complete.
	resp := XSessionAttachResult{LatestSeq: res.LatestSeq, ReplayIntegrity: res.ReplayIntegrity}
	if res.CurrentRun != nil {
		resp.CurrentRun = &XSessionAttachRun{RunID: res.CurrentRun.RunID, State: res.CurrentRun.State}
	}
	return resp, nil
}

// pumpSessionEvents forwards session events until the channel closes, cancellation arrives, or
// Notify fails. It checks stop before and after receiving to avoid sending stale buffered events;
// deferred cleanup removes only this subscription handle, not a replacement.
func (h *FrontendHandler) pumpSessionEvents(sessionID string, sub *xgwSubscription, ch <-chan session.SessionEvent, sink xgwEventSink) {
	defer h.clearSub(sessionID, sub)
	defer sub.stop()
	for {
		// 优先检查 cancel:done 已关就不碰通道(避免 select 双就绪时随机选中
		// 收事件,把换代后残存缓冲发出去)。
		select {
		case <-sub.done:
			return
		default:
		}
		select {
		case ev, ok := <-ch:
			if !ok {
				return
			}
			// 收后二次检查:事件入通道与 stop 竞争时宁丢不重(丢失面由换代
			// replay 覆盖,detach/Close 是客户端终事)。
			select {
			case <-sub.done:
				return
			default:
			}
			if err := h.notifySessionEvent(sessionID, ev, sink); err != nil {
				return
			}
		case <-sub.done:
			return
		}
	}
}

func (h *FrontendHandler) notifySessionEvent(sessionID string, ev session.SessionEvent, sink xgwEventSink) error {
	if ev.Type != agentSessionSecurityUpdatedEvent {
		return sink.Notify(XMethodSessionEvents, ev)
	}
	if !h.securityNotifications || !h.clientSupportsSecurityNotifications() {
		return nil
	}

	var update struct {
		SessionID string `json:"sessionId"`
		Revision  uint64 `json:"revision"`
	}
	if err := json.Unmarshal(ev.Payload, &update); err != nil {
		slog.Warn("acp: ignore malformed session security invalidation", "session", sessionID, "err", err)
		return nil
	}
	if update.SessionID != sessionID || ev.SessionID != sessionID || update.Revision == 0 {
		slog.Warn("acp: ignore mismatched session security invalidation", "session", sessionID, "event_session", ev.SessionID, "payload_session", update.SessionID, "revision", update.Revision)
		return nil
	}
	return sink.Notify(xgwprotocol.NotificationSessionSecurityUpdated, xgwprotocol.XSessionSecurityUpdatedNotification{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: sessionID, Revision: update.Revision,
	})
}

// clearSub 是泵退出自清(调用方为 pumpSessionEvents 的 defer):仅当表内仍是
// 本句柄才删——换代后旧泵退出不误删新泵(detach/Close 已先行删表,正常路径
// 本就落空;判重是「detach 后同会话立即重 attach」窗口的 belt-and-braces)。
func (h *FrontendHandler) clearSub(sessionID string, sub *xgwSubscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if cur, ok := h.subs[sessionID]; ok && cur == sub {
		delete(h.subs, sessionID)
		if lifecycle, ok := h.runs.(model.SessionAttachmentLifecycle); ok {
			lifecycle.ReleaseSessionAttachment(sessionID, h.connectionID)
		}
	}
}

func (h *FrontendHandler) xgwSessionDetach(_ context.Context, params json.RawMessage) (any, error) {
	if h.runs == nil {
		return nil, xgwNotAvailableError(XMethodSessionDetach)
	}
	var req XSessionDetachParams
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, xgwError("%s: invalid params: %v", XMethodSessionDetach, err)
	}
	if _, err := xgwAttachMode(req.Mode); err != nil {
		return nil, err
	}
	h.mu.Lock()
	sub := h.subs[req.SessionID]
	delete(h.subs, req.SessionID)
	if sub != nil {
		if lifecycle, ok := h.runs.(model.SessionAttachmentLifecycle); ok {
			lifecycle.ReleaseSessionAttachment(req.SessionID, h.connectionID)
		}
	}
	h.mu.Unlock()
	if sub != nil {
		// 先删后收,泵退出自清的判重必落空,无竞争删除;stop 关 done(协议泵
		// 立即退出)并 cancel ctx(SDK 泵退出关闭投递通道)。
		sub.stop()
	}
	return XSessionDetachResult{Detached: true}, nil
}

func (h *FrontendHandler) Close() {
	h.mu.Lock()
	h.closed = true
	h.closedForBinding.Store(true)
	probeCancel := h.deviceProbeCancel
	h.deviceProbeCancel = nil
	h.toolsReadyOnce.Do(func() {
		if h.toolsReady != nil {
			close(h.toolsReady)
		}
	})
	subs := h.subs
	h.subs = nil
	h.mu.Unlock()
	if probeCancel != nil {
		probeCancel()
	}
	for sessionID, sub := range subs {
		sub.stop()
		if lifecycle, ok := h.runs.(model.SessionAttachmentLifecycle); ok {
			lifecycle.ReleaseSessionAttachment(sessionID, h.connectionID)
		}
	}
	if h.runs != nil {
		h.runs.ReleaseConnection(h.connectionID)
		// 断连解绑客户端工具能力——连接退出即解绑 CapabilityRegistry 中
		// 本连接的全部绑定;在途的设备工具等待由「Invoke 失败→Invalidate
		// →等待重绑」语义接管(预算内重绑成功则继续执行,超时返回明确失败文本)。
		h.runs.UnbindCapabilities(h.connectionID)
	}
}
