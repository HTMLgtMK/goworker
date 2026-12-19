package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/acpworker"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// AgentPlugin 将控制操作委托给 agentcontrol，并适配宿主的会话、journal 和设备能力。
// 控制面职责与依赖边界见 ../../../docs/README.md。

// RunControlSource 编译期断言:AgentPlugin 提供唯一的连接级后台 Run 提交入口。
var _ model.RunControlSource = (*AgentPlugin)(nil)
var _ model.PromptSubmitSource = (*AgentPlugin)(nil)
var _ model.SessionAttachmentLifecycle = (*AgentPlugin)(nil)
var _ model.SessionTitleSource = (*AgentPlugin)(nil)
var _ model.SessionSecuritySource = (*AgentPlugin)(nil)

var _ agentcontrol.InternalRunner = (*AgentPlugin)(nil)

// ClientToolBinder 编译期断言:AgentPlugin 同时满足设备工具的能力代理面,
// ACP handler 优先 type-assert 它走 CapabilityRegistry + proxy,断言失败回落
// 原始 relay。
var _ model.ClientToolBinder = (*AgentPlugin)(nil)

// ConnectionBinder lets ACP register each connection's selected session in the
// BindingRegistry, the source of truth for lifecycle reference counts.
var _ model.ConnectionBinder = (*AgentPlugin)(nil)

// defaultCapabilityWaitTimeout mirrors the SDK's unexported 45s fallback when
// configuration is absent or non-positive.
const defaultCapabilityWaitTimeout = 45 * time.Second

// maxCapabilityWaitTimeout stays below the ai-core 60s tool context, leaving 5s for
// invocation after capability waiting. Values above the cap are clamped and logged.
const maxCapabilityWaitTimeout = 55 * time.Second

// RouteSession implements agentcontrol.SessionRouter. It prefers the current
// runtime, then registered sessions; after Stop it retains read-only routes so terminal
// journal state remains observable. Unknown IDs never fall back silently.
func (p *AgentPlugin) RouteSession(sessionID string) *runtimeagent.SessionRuntime {
	if cur := p.currentSession(); cur != nil {
		if sessionID == cur.ID || (sessionID == "" && p.CurrentSessionID() == "") {
			return cur
		}
	}
	if rt := p.manager.Get(sessionID); rt != nil {
		return rt
	}
	if rt, ok := p.shutdownSessions.Load(sessionID); ok {
		if stopped, ok := rt.(*runtimeagent.SessionRuntime); ok {
			return stopped
		}
	}
	return nil
}

// SessionReadOnlyReason reports why an attached session cannot be modified.
func (p *AgentPlugin) SessionReadOnlyReason(sessionID string) error {
	if rt := p.RouteSession(sessionID); rt != nil {
		return p.runtimeWorkspaceReadOnlyReason(rt)
	}
	return nil
}

// runtimeWorkspaceReadOnlyReason revalidates the pinned workspace declaration. A workspace
// can disappear after session/load, so the runtime's load-time read-only snapshot is not enough.
func (p *AgentPlugin) runtimeWorkspaceReadOnlyReason(rt *runtimeagent.SessionRuntime) error {
	if rt == nil {
		return nil
	}
	if reason := rt.ReadOnlyReason(); reason != nil {
		return reason
	}
	cwd, err := rt.DeclaredCWD()
	if err != nil {
		return err
	}
	if reason := p.workspaceReadOnlyReason(cwd); reason != nil {
		rt.SetReadOnlyReason(reason)
		return reason
	}
	return nil
}

func (p *AgentPlugin) requireWritableSessionWorkspace(sessionID string) error {
	if reason := p.SessionReadOnlyReason(sessionID); reason != nil {
		return fmt.Errorf("agent: session %q is read-only: %w", sessionID, reason)
	}
	return nil
}

// RunJournal returns the routed runtime's read-only journal. The current session's
// dependencies may not describe another runtime, so journal lookup follows routing.
func (p *AgentPlugin) RunJournal(rt *runtimeagent.SessionRuntime) agentcontrol.RunStatusJournal {
	js := p.sessionJournalStore(rt)
	if js == nil {
		return nil
	}
	return js
}

// sessionNotFoundErr wraps the runtime sentinel so callers can distinguish an
// unresolved session while preserving the protocol's stable error mapping.
func sessionNotFoundErr(sessionID string) error {
	return fmt.Errorf("agent: session %q: %w", sessionID, runtimeagent.ErrSessionNotFound)
}

// sessionJournalStore resolves the journal from the routed runtime's store.
func (p *AgentPlugin) sessionJournalStore(rt *runtimeagent.SessionRuntime) *session.RunJournalStore {
	if rt == nil || p.repo == nil {
		return nil
	}
	st := p.storeFor(rt)
	if st == nil {
		return nil
	}
	return session.NewRunJournalStore(p.repo, st)
}

// runJournalStore returns the current session's journal instance when persistence
// is enabled. Non-current runtimes are resolved by sessionJournalStore.
func (p *AgentPlugin) runJournalStore() *session.RunJournalStore {
	if js, ok := p.deps.RunEvents.(*session.RunJournalStore); ok {
		return js
	}
	return nil
}

// SessionSecurityNotificationsAvailable reports whether the revision-fenced ACP approval-mode
// and scoped-rule revocation methods publish invalidations after successful updates.
func (p *AgentPlugin) SessionSecurityNotificationsAvailable() bool { return true }

// SecurityPersistenceAvailable distinguishes volatile mode changes from persistent grants.
func (p *AgentPlugin) SecurityPersistenceAvailable(sessionID string) bool {
	return p.control.SecurityPersistenceAvailable(sessionID)
}

func (p *AgentPlugin) GetSecurityState(sessionID, connectionID string) (session.SecurityState, error) {
	return p.control.GetSecurityState(sessionID, connectionID)
}

func (p *AgentPlugin) SetApprovalModeAtRevision(sessionID, connectionID string, expectedRevision uint64, mode session.ApprovalMode) (session.SecurityState, error) {
	state, err := p.control.SetApprovalModeAtRevision(sessionID, connectionID, expectedRevision, mode)
	if err != nil {
		return session.SecurityState{}, err
	}
	p.publishSessionSecurityUpdated(sessionID, state.Revision)
	return state, nil
}

func (p *AgentPlugin) RevokeScopedRuleAtRevision(sessionID, connectionID, ruleID string, expectedRevision uint64) (session.SecurityState, error) {
	state, err := p.control.RevokeScopedRuleAtRevision(sessionID, connectionID, ruleID, expectedRevision)
	if err != nil {
		return session.SecurityState{}, err
	}
	p.publishSessionSecurityUpdated(sessionID, state.Revision)
	return state, nil
}

// StartRun submits a background run. The connection's tool source and default-tool policy
// are captured with the first idempotent submission and cannot be replaced by retries.
func (p *AgentPlugin) StartRun(sessionID, connectionID, input, requestID string, options model.RunToolOptions) (string, string, error) {
	if err := p.requireWritableSessionWorkspace(sessionID); err != nil {
		return "", "", err
	}
	// RunCallbacks stays frontend-only; title proposals ride the AfterAgent middleware,
	// which the runtime mounts from SessionDeps.TitleStore for every run.
	agentInput := core.TextInput(input)
	agentInput.Metadata.RequestID = requestID
	req := runtimeagent.RunRequest{
		Input:       agentInput,
		ToolOptions: options.ToolOptions,
		ToolSource:  options.ToolSource,
		MemoryGrant: p.admitMemoryRunGrant(sessionID, options.TransportGrant),
	}
	req.ValidateStart = p.validateRunStart(sessionID, nil)
	runID, state, err := p.control.StartRun(sessionID, connectionID, requestID, req, runtimeagent.RunCallbacks{})
	if errors.Is(err, runtimeagent.ErrSessionArchived) {
		return "", "", fmt.Errorf("agent: session %q is archived and read-only", sessionID)
	}
	return runID, state, err
}

func (p *AgentPlugin) SubmitRun(sessionID string, req runtimeagent.RunRequest, cb runtimeagent.RunCallbacks) (runtimeagent.RunHandle, error) {
	if err := p.requireWritableSessionWorkspace(sessionID); err != nil {
		return runtimeagent.RunHandle{}, err
	}
	req.ValidateStart = p.validateRunStart(sessionID, req.ValidateStart)
	h, err := p.control.SubmitRun(sessionID, req, cb)
	if errors.Is(err, runtimeagent.ErrSessionArchived) {
		return runtimeagent.RunHandle{}, fmt.Errorf("agent: session %q is archived and read-only", sessionID)
	}
	return h, err
}

// SubmitPrompt admits an Agent prompt through the same path as /agent and returns
// immediately without waiting for execution. Frontends use the returned handle for
// queue observation, terminal error reporting, and cancellation by RunID.
func (p *AgentPlugin) SubmitPrompt(ctx *model.Context, input string) (runtimeagent.RunHandle, error) {
	return p.admitAgent(ctx, input)
}

// The route pinned at admission must still be writable when its queued Run starts.
func (p *AgentPlugin) validateRunStart(sessionID string, before func() error) func() error {
	rt := p.RouteSession(sessionID)
	return func() error {
		if rt == nil || p.RouteSession(sessionID) != rt {
			return runtimeagent.ErrSessionRetired
		}
		if err := p.runtimeWorkspaceReadOnlyReason(rt); err != nil {
			return err
		}
		if before != nil {
			return before()
		}
		return nil
	}
}

// CancelRunSync 是同步入口的 Run 取消委托(Legacy 取消语义):StartRun 的
// runCtx 来自宿主,请求 ctx 取消不传播——handleAgent 的等待面显式转本方法
// 落地「调用方 ctx 取消 → 终止 Agent」。
func (p *AgentPlugin) BindMemoryAuthority(authority memory.Authority, automaticEnabled func() bool, signals chan<- memory.EvidenceSignal) error {
	if authority.OwnerID() == "" || automaticEnabled == nil {
		return fmt.Errorf("agent: memory authority and mode source are required")
	}
	if p.memoryAuthority.OwnerID() != "" {
		return fmt.Errorf("agent: memory authority is already bound")
	}
	p.memoryAuthority = authority
	p.memoryAutomaticEnabled = automaticEnabled
	p.memoryEvidenceSignals = signals
	return nil
}

func (p *AgentPlugin) admitMemoryRunGrant(sessionID string, transport memory.ACPTransportGrant) memory.RunGrant {
	if p.memoryAuthority.OwnerID() == "" || p.memoryAutomaticEnabled == nil ||
		!transport.AllowsMemoryRead() || !transport.AllowsEvidence() || !p.memoryAutomaticEnabled() {
		return memory.RunGrant{}
	}
	rt := p.RouteSession(sessionID)
	if rt == nil || rt.ID != sessionID {
		return memory.RunGrant{}
	}
	st := p.storeFor(rt)
	if st == nil {
		return memory.RunGrant{}
	}
	incarnation, err := st.EvidenceIncarnation()
	if err != nil {
		slog.Warn("agent: memory evidence admission unavailable", "session", sessionID, "err", err)
		return memory.RunGrant{}
	}
	if transport.Source() != memory.ACPTransportUnix && transport.Source() != memory.ACPTransportPipe {
		return memory.RunGrant{}
	}
	return p.memoryAuthority.IssueRunGrant(sessionID, incarnation, memory.EvidenceSourceACP, true)
}

func (p *AgentPlugin) CancelRunSync(sessionID, runID string) error {
	return p.control.CancelRunSync(sessionID, runID)
}

func (p *AgentPlugin) CancelRun(sessionID, connectionID, runID string) error {
	return p.control.CancelRun(sessionID, connectionID, runID)
}

// RunStatus 实现 RunControlSource(薄委托):run 当前状态 + 该会话
// 事件流 latest seq + 回放完整性三态 replayIntegrity。观测面三分支(active →
// journal 权威 → 幂等表回退)按权威序在 Service 内完成;journal 解析经
// RunJournal 窄接口回到本插件(被路由会话自己的事实源)。
func (p *AgentPlugin) RunStatus(sessionID, runID string) (string, uint64, string, error) {
	return p.control.RunStatus(sessionID, runID)
}

func (p *AgentPlugin) ResolveApproval(sessionID, connectionID, requestID string, decision hitl.Decision) error {
	return p.control.ResolveApproval(sessionID, connectionID, requestID, decision)
}

func (p *AgentPlugin) ReleaseConnection(connectionID string) {
	if p.control == nil {
		return
	}
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	for _, sessionID := range p.control.ReleaseConnectionSessions(connectionID) {
		p.tryReleaseSessionLocked(sessionID)
	}
}

// PendingApprovals returns the routed session's pending approvals as wire-safe snapshots.
func (p *AgentPlugin) PendingApprovals(sessionID string) ([]model.PendingApprovalInfo, error) {
	rt := p.RouteSession(sessionID)
	if rt == nil {
		return nil, sessionNotFoundErr(sessionID)
	}
	return flattenPendingApprovals(p.manager.PendingApprovals(rt.ID)), nil
}

// flattenPendingApprovals 把 agent 包的 PendingApproval 快照压成 daemon 侧扁平
// 结构(wire 最小面,见 model.PendingApprovalInfo 注释;manager 已按 RequestID
// 排序,顺序保留)。
func flattenPendingApprovals(pending []runtimeagent.PendingApproval) []model.PendingApprovalInfo {
	out := make([]model.PendingApprovalInfo, 0, len(pending))
	for _, pa := range pending {
		out = append(out, model.PendingApprovalInfo{
			RequestID:  pa.RequestID,
			SessionID:  pa.SessionID,
			RunID:      pa.RunID,
			ToolName:   pa.Request.ToolName,
			Command:    pa.Request.Command,
			RiskLevel:  pa.Request.RiskLevel,
			RiskReason: pa.Request.RiskReason,
			ExpiresAt:  pa.Request.ExpiresAt,
		})
	}
	return out
}

func (p *AgentPlugin) SubscribeEvents(sessionID string, afterSeq uint64) (agentcontrol.AttachResult, error) {
	return p.subscribeSessionEvents(sessionID, func() (agentcontrol.AttachResult, error) {
		return p.control.SubscribeEvents(sessionID, afterSeq)
	})
}

func (p *AgentPlugin) SubscribeLiveEvents(sessionID string) (agentcontrol.AttachResult, error) {
	return p.subscribeSessionEvents(sessionID, func() (agentcontrol.AttachResult, error) {
		return p.control.SubscribeLiveEvents(sessionID)
	})
}

func (p *AgentPlugin) subscribeSessionEvents(sessionID string, subscribe func() (agentcontrol.AttachResult, error)) (agentcontrol.AttachResult, error) {
	live, stop, err := p.sessionEvents.subscribe(sessionID)
	if err != nil {
		return agentcontrol.AttachResult{}, err
	}
	result, err := subscribe()
	if err != nil {
		stop()
		return agentcontrol.AttachResult{}, err
	}
	result.Subscription = newSessionEventSubscription(result.Subscription, live, stop)
	return result, nil
}

// ActiveRun returns the routed runtime's active run snapshot. A missing runtime or
// inactive session reports ok=false; this observation does not validate an attach request.
func (p *AgentPlugin) ActiveRun(sessionID string) (string, string, bool) {
	rt := p.RouteSession(sessionID)
	if rt == nil {
		return "", "", false
	}
	if run := rt.Active(); run != nil {
		return run.ID, string(run.State()), true
	}
	return "", "", false
}

// UnbindCapabilities removes the connection's capability registrations. Repeated calls
// are harmless, including calls for connections with no registered tools.
func (p *AgentPlugin) UnbindCapabilities(connectionID string) {
	p.manager.Capabilities().UnbindConnection(connectionID)
}

// CapabilityWaitTimeout converts the configured seconds to a duration. Non-positive values
// use the 45s default; values above 55s are clamped so device-tool invocation still fits
// inside the ai-core 60s execution context.
func (p *AgentPlugin) CapabilityWaitTimeout() time.Duration {
	secs := 0
	if p.cfg != nil {
		secs = p.cfg.Session.CapabilityWaitTimeout
	}
	if secs <= 0 {
		return defaultCapabilityWaitTimeout
	}
	wait := time.Duration(secs) * time.Second
	if wait > maxCapabilityWaitTimeout {
		slog.Warn("agent: capability wait timeout exceeds ai-core toolCtx budget, clamped",
			"configured", wait, "clamped_to", maxCapabilityWaitTimeout,
			"reason", "wait runs inside ai-core toolCtx (60s), budget must leave Invoke headroom")
		wait = maxCapabilityWaitTimeout
	}
	return wait
}

// ClientToolBinder is the device-tool capability surface wired by the daemon. The stdio
// worker path keeps its own relay and does not use this proxy.

// BindClientToolSpecs registers the immutable initialize-time descriptor contract for a
// specific runtime session and connection. Registry matching rejects schema or policy drift.
func (p *AgentPlugin) BindClientToolSpecs(sessionID, connectionID string, specs []runtimeagent.ClientToolSpec, caller model.DeviceCaller) bool {
	if len(specs) == 0 || caller == nil {
		return false
	}
	return p.manager.Capabilities().BindConnectionSpecs(sessionID, connectionID, specs, deviceToolExecutor{caller: caller})
}

// ClientToolSourceForSpecs builds proxies from the cached declaration snapshot without probing.
func (p *AgentPlugin) ClientToolSourceForSpecs(sessionID string, specs []runtimeagent.ClientToolSpec) func(context.Context) []core.Tool {
	if len(specs) == 0 {
		return nil
	}
	frozen := cloneRuntimeClientToolSpecs(specs)
	wait := p.CapabilityWaitTimeout()
	reg := p.manager.Capabilities()
	return func(context.Context) []core.Tool {
		return runtimeagent.NewSpecAwareClientToolProxy(reg, sessionID, frozen, wait)
	}
}

func cloneRuntimeClientToolSpecs(specs []runtimeagent.ClientToolSpec) []runtimeagent.ClientToolSpec {
	cloned := make([]runtimeagent.ClientToolSpec, len(specs))
	for i, spec := range specs {
		cloned[i] = spec
		if spec.Metadata != nil {
			cloned[i].Metadata = make(map[string]string, len(spec.Metadata))
			for key, value := range spec.Metadata {
				cloned[i].Metadata[key] = value
			}
		}
	}
	return cloned
}

// deviceToolExecutor adapts the SDK executor to x-device/call.
type deviceToolExecutor struct {
	caller model.DeviceCaller
}

func (e deviceToolExecutor) Invoke(ctx context.Context, toolName string, argsJSON []byte) (string, error) {
	result, err := acpworker.CallDeviceTool(ctx, e.caller, toolName, argsJSON)
	if errors.Is(err, protocol.ErrClosed) {
		return result, errors.Join(runtimeagent.ErrCapabilityConnectionClosed, err)
	}
	return result, err
}

// ClientToolSource returns a lazy device-tool collector for the connection. A failed or
// empty probe yields no tools; success binds proxied tools to the round's resolved session
// for twice the capability wait, then returns a client proxy. Every prompt refreshes it.
func (p *AgentPlugin) ClientToolSource(connectionID string, caller model.DeviceCaller) func(context.Context) []core.Tool {
	return func(ctx context.Context) []core.Tool {
		specs, err := acpworker.SpecDeviceTools(caller)
		if err != nil || len(specs) == 0 {
			return nil
		}
		// 能力绑定跟随本回合实际执行的会话——prompt 链携带连接级 Binding 时,
		// 命令回合解析出的 runtime(withSession 注入,经 Session.Run 的 toolCtx 流
		// 入本闭包的 ctx)才是绑定目标;无绑定路径(CLI/stdio/测试)回落 current,
		// 原语义不变。不跟随的话 prompt 路由到绑定会话、能力却绑在 current 的 id
		// 上,代理会路由到错误会话的 runtime。
		rt, rtErr := p.sessionRuntimeIn(ctx)
		if rtErr != nil || rt == nil {
			return nil
		}
		sessionID := rt.ID
		wait := p.CapabilityWaitTimeout()
		names := make([]string, 0, len(specs))
		for _, spec := range specs {
			names = append(names, spec.Name)
		}
		reg := p.manager.Capabilities()
		reg.Bind(sessionID, connectionID, names, 2*wait, deviceToolExecutor{caller: caller})
		return runtimeagent.NewClientToolProxy(reg, sessionID, specs, wait)
	}
}
