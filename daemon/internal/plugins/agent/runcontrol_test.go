package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	aisession "github.com/tinguo/goworker/ai-session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// waitForRunStatus 轮询 RunStatus 直至 want 状态或超时(P5-6 的 RunStatus 是
// 唯一跨包可用的状态观测面;StartRun 返回的 RunHandle 归 supervisor,daemon
// 侧不持句柄)。
func waitForRunStatus(t *testing.T, p *AgentPlugin, sid, runID, want string) (string, uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		state, latest, _, err := p.RunStatus(sid, runID)
		if err != nil {
			t.Fatalf("RunStatus(%s): %v", runID, err)
		}
		if state == want {
			return state, latest
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s did not reach %q in 5s, last state = %q", runID, want, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStartRunThroughPlugin(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "bg-done"})
	sid := p.CurrentSessionID() // 纯内存形态为空串,经 RouteSession 的 current 回退寻址当前会话

	runID, state, err := p.StartRun(sid, "conn-A", "hello", "req-start-1", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	if runID == "" {
		t.Fatal("StartRun returned empty runID")
	}
	// 同步段 durable-first 落盘 queued 记录后才返回,提交时状态恒为 queued。
	if state != string(runtimeagent.RunQueued) {
		t.Fatalf("submit state = %q, want %q", state, runtimeagent.RunQueued)
	}

	got, _, _, err := p.RunStatus(sid, runID)
	if err != nil {
		t.Fatalf("RunStatus: %v", err)
	}
	if got != string(runtimeagent.RunQueued) && got != string(runtimeagent.RunRunning) && got != string(runtimeagent.RunCompleted) {
		t.Fatalf("RunStatus = %q, want a live/terminal run state", got)
	}
	waitForRunStatus(t, p, sid, runID, string(runtimeagent.RunCompleted))

	if _, _, err := p.StartRun("not-a-registered-session", "conn-A", "x", "req-start-2", model.RunToolOptions{}); !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("StartRun with unknown sessionID err = %v, want ErrSessionNotFound", err)
	}
}

// TestCapabilityWaitTimeoutClampedToToolCtxBudget(P4 评审 issue2):daemon 出口
// 与 SDK 侧 resolveCapabilityWait 同型钳制——cfg.Session.CapabilityWaitTimeout
// >55s 钳到 55s 并告警(硬约束 < ai-core 工具执行 60s,55s 给 Invoke 留余量),
// <=0 兜底 45s(拍板③),1~55s 区间原样放行。
func TestCapabilityWaitTimeoutClampedToToolCtxBudget(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := &AgentPlugin{hub: hub, cfg: cfg} // 只读 cfg 面,无需 Init

	cfg.Session.CapabilityWaitTimeout = 90
	if got := p.CapabilityWaitTimeout(); got != 55*time.Second {
		t.Fatalf("CapabilityWaitTimeout = %v, want 55s(>55s 配置被钳制)", got)
	}
	cfg.Session.CapabilityWaitTimeout = 0
	if got := p.CapabilityWaitTimeout(); got != 45*time.Second {
		t.Fatalf("CapabilityWaitTimeout = %v, want 45s(拍板③默认)", got)
	}
	cfg.Session.CapabilityWaitTimeout = 30
	if got := p.CapabilityWaitTimeout(); got != 30*time.Second {
		t.Fatalf("CapabilityWaitTimeout = %v, want 30s(区间内原样放行)", got)
	}
}

// TestRequestIdempotency(P5-6):同 requestID 重试 → 同 runID(不重复起跑),
// 状态取当前快照;不同 requestID → 新 runID。
func TestRequestIdempotency(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "idem"})
	sid := p.CurrentSessionID()

	id1, st1, err := p.StartRun(sid, "conn-A", "q", "req-dup", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun #1: %v", err)
	}
	if st1 != string(runtimeagent.RunQueued) {
		t.Fatalf("submit state = %q, want queued", st1)
	}

	// 同 requestID 重试:首个 run 可能仍在跑(返回原 runID 幂等短路)或已完成
	// (返回原 runID + 终态快照)——两种时序都必须同 runID、无错误。
	id2, st2, err := p.StartRun(sid, "conn-A", "q", "req-dup", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun retry: %v", err)
	}
	if id2 != id1 {
		t.Fatalf("retry runID = %q, want original %q", id2, id1)
	}
	switch runtimeagent.RunState(st2) {
	case runtimeagent.RunQueued, runtimeagent.RunRunning, runtimeagent.RunCompleted:
	default:
		t.Fatalf("retry state = %q, want queued/running/completed", st2)
	}

	// 等首个 run 终态后再用不同 requestID:必须起新 run,不复用。
	waitForRunStatus(t, p, sid, id1, string(runtimeagent.RunCompleted))
	id3, _, err := p.StartRun(sid, "conn-A", "q", "req-other", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun #3: %v", err)
	}
	if id3 == id1 {
		t.Fatal("different requestID reused the original runID")
	}
	waitForRunStatus(t, p, sid, id3, string(runtimeagent.RunCompleted))
}

// TestAttachEnsureHubAndJournalStatus 验证持久化变体下的 P5-6 行为：① attach
// 先于 StartRun 时，SubscribeEvents 经 EnsureHub 即建 hub，SeqRange 从磁盘
// 播种；② StartRun 完成后 active 已清，RunStatus 走 journal 权威路径返回
// completed 且 latestSeq > 0；③ hub 复用同一实例，bindEvents 只创建一次；
// ④ RunStatus/SubscribeEvents 对非 current 会话诚实报错。
func TestAttachEnsureHubAndJournalStatus(t *testing.T) {
	root := t.TempDir()
	cfg := runtimeconfig.Default()
	cfg.Session.Dir = root
	cfg.Session.Enabled = true
	cfg.Memory.Enabled = false
	hub := initHub(cfg)
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })

	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: "bg-journal"}, nil
	}
	p.refreshSession()

	sid := p.CurrentSessionID()
	if sid == "" {
		t.Fatal("no current session id (store mount failed)")
	}
	if got := p.CapabilityWaitTimeout(); got != 45*time.Second {
		t.Fatalf("CapabilityWaitTimeout = %v, want 45s (拍板③默认)", got)
	}

	// ① attach 即建 hub:任何 StartRun 之前 hub 为 nil,SubscribeEvents 经
	// EnsureHub 补建(PR3 订阅契约:返回订阅句柄与游标,hub 指针经 rt.Hub()
	// 观测;EnsureHub 语义由 Service 侧编排,plugin 只余委托)。
	res, err := p.SubscribeEvents(sid, 0)
	if err != nil {
		t.Fatalf("SubscribeEvents: %v", err)
	}
	if res.Subscription == nil {
		t.Fatal("SubscribeEvents returned nil subscription")
	}
	defer func() { _ = res.Subscription.Close() }()
	evHub := p.currentSession().Hub()
	if evHub == nil {
		t.Fatal("SubscribeEvents did not create the event hub")
	}
	if res.LatestSeq != 0 {
		t.Fatalf("fresh attach latestSeq = %d, want 0 (no events yet)", res.LatestSeq)
	}

	// ② 后台 Run 完成 → RunStatus 经 journal 路径返回 completed + latestSeq>0。

	runID, _, err := p.StartRun(sid, "conn-A", "hello", "req-journal", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	_, latestSeq := waitForRunStatus(t, p, sid, runID, string(runtimeagent.RunCompleted))
	if latestSeq == 0 {
		t.Fatalf("RunStatus latestSeq = 0, want > 0 (run lifecycle events were published)")
	}

	// ③ hub 复用同一实例:StartRun 的 bindEvents 不得再建第二个 hub。
	if got := p.currentSession().Hub(); got != evHub {
		t.Fatal("EnsureHub and StartRun must share one EventHub instance (创建恰好一次)")
	}

	// ④ 未注册的 sessionID → 诚实报错(C3 后是路由层 ErrSessionNotFound 语义)。
	if _, _, _, err := p.RunStatus("bogus-session", runID); !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("RunStatus with unknown sessionID err = %v, want ErrSessionNotFound", err)
	}
	if res, err := p.SubscribeEvents("bogus-session", 0); !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("SubscribeEvents with unknown sessionID err = %v, want ErrSessionNotFound", err)
	} else if res.Subscription != nil {
		t.Fatal("SubscribeEvents with unknown sessionID must not return a subscription")
	}
	if _, _, _, err := p.RunStatus(sid, "run-1-1"); err == nil {
		t.Fatal("RunStatus with unknown runID should fail")
	}
}

// failingSeedJournal 是 EventJournal 注错 stub(第三轮评审 I3 测试面):seedErr
// 非 nil 时 SeqRange 注错(模拟 Journal 读取失败),置 nil 恢复;AppendEvent/
// ReadEvents 走内存面。
type failingSeedJournal struct {
	mu      sync.Mutex
	seedErr error
	recs    []session.EventRecord
}

var _ runtimeagent.EventJournal = (*failingSeedJournal)(nil)

func (j *failingSeedJournal) AppendEvent(rec session.EventRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.recs = append(j.recs, rec)
	return nil
}

func (j *failingSeedJournal) ReadEvents(afterSeq uint64) ([]session.EventRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []session.EventRecord
	for _, rec := range j.recs {
		if rec.Seq > afterSeq {
			out = append(out, rec)
		}
	}
	return out, nil
}

func (j *failingSeedJournal) SeqRange() (earliest, latest uint64, ok bool, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.seedErr != nil {
		return 0, 0, false, j.seedErr
	}
	if len(j.recs) == 0 {
		return 0, 0, false, nil
	}
	earliest, latest = j.recs[0].Seq, j.recs[0].Seq
	for _, rec := range j.recs[1:] {
		if rec.Seq < earliest {
			earliest = rec.Seq
		}
		if rec.Seq > latest {
			latest = rec.Seq
		}
	}
	return earliest, latest, true, nil
}

// TestEnsureHubSeedErrorPropagates(第三轮评审 I3 修复验收,daemon 面):会话
// deps.RunEvents 的 SeqRange 播种失败 → SubscribeEvents(Service 经 rt.EnsureHub
// 编排)与 StartRun(manager.StartRun ⑥ bindEvents)显式报错——绝不返回看似
// 健康的订阅或句柄;StartRun 拒绝后零残留(active 已清、幂等表未记账),恢复
// 播种后重提成功(pending/active 无残留的联合证明,同 I1 断言形态)。
func TestEnsureHubSeedErrorPropagates(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "bg-i3"})
	sid := p.CurrentSessionID() // 纯内存形态为空串,RouteSession 的 current 回退寻址

	// 注入播种注错的 EventJournal 并按会话边界重建(SessionDeps 值拷贝,必须
	// refresh 传导进 runtime 的 session deps)。
	cause := errors.New("runs dir unreadable")
	ej := &failingSeedJournal{seedErr: cause}
	p.deps.RunEvents = ej
	p.refreshSession()

	// SubscribeEvents:EnsureHub → NewEventHub 播种失败 → 显式错误,无订阅。
	res, err := p.SubscribeEvents(sid, 0)
	if err == nil {
		t.Fatal("SubscribeEvents with failing SeqRange = nil error, want error(I3:绝不返回看似健康的订阅)")
	}
	if !errors.Is(err, cause) {
		t.Fatalf("SubscribeEvents err = %v, want wrap of %v", err, cause)
	}
	if res.Subscription != nil {
		t.Fatalf("SubscribeEvents returned subscription %+v, want nil", res.Subscription)
	}

	runID, _, err := p.StartRun(sid, "conn-A", "hello", "req-i3-seed", model.RunToolOptions{})
	if err == nil {
		t.Fatal("StartRun with failing SeqRange = nil error, want error(I3)")
	}
	if !errors.Is(err, cause) {
		t.Fatalf("StartRun err = %v, want wrap of %v", err, cause)
	}
	if runID != "" {
		t.Fatalf("rejected StartRun returned runID %q, want empty", runID)
	}

	// 无残留:active 已清、幂等表未记账(被拒提交不得入表;记账断言经
	// Service.TrackedRequest——原 reqMu/runRequests 内部字段随迁 agentcontrol)。
	if act := p.RouteSession(sid).Active(); act != nil {
		t.Fatalf("active after rejected StartRun = %+v, want nil", act)
	}
	if _, tracked := p.control.TrackedRequest(p.RouteSession(sid).ID, "req-i3-seed"); tracked {
		t.Fatal("idempotency table recorded a rejected run(拒绝路径不得入表)")
	}

	// 恢复播种后重提成功 = active 清退与 pending 令牌归还没有残留的联合证明;
	// 随后走完正常生命周期。
	ej.seedErr = nil
	runID2, _, err := p.StartRun(sid, "conn-A", "hello-2", "req-i3-retry", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun after seeding recovery = %v, want nil(failed wiring left residue)", err)
	}
	waitForRunStatus(t, p, sid, runID2, string(runtimeagent.RunCompleted))
}

// ─────────────────────────────────────────────────────────────────────────────
// C3+I5 修复验收(GPT 评审):多会话路由 + requestId 组合键幂等(第二轮评审
// I5 收窄:幂等作用域是会话,跨会话冲突扫描已删)。
// ─────────────────────────────────────────────────────────────────────────────

// gatedProvider 是 daemon 侧测试的闸门 provider:首轮 Chat 关闭 started(测试
// 确认 run 已真实开工)并挂在 release 上;select ctx.Done 使 CancelRun 后的
// runCtx 取消能直接解锁(ai-runtime/agent run_lifecycle_test.go gatedProvider
// 先例的 daemon 自持版)。ChatStream 返回错误,Session 回退非流式。
type gatedProvider struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *gatedProvider) Name() string  { return "gated" }
func (p *gatedProvider) Model() string { return "m" }

func (p *gatedProvider) Chat(ctx context.Context, _ *core.ChatRequest) (*core.ChatResponse, error) {
	p.once.Do(func() { close(p.started) })
	select {
	case <-p.release:
		return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "bg-gated"}}}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *gatedProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}

// newPersistedSession 模拟 /new 的会话边界：复用 repo → repo.Create 新 store →
// 同源注入 RunJournalStore → refreshSession 注册新 id 并切换 current，返回稳定
// SessionID。不直接调 startSession，因为其全量组装会把 NewProvider 换回真实
// provider 工厂，覆盖测试注入的固定 provider；这里按 startSession 的组装序重建
// 必需段，会话边界语义与生产一致。
func newPersistedSession(t *testing.T, p *AgentPlugin, pv core.Provider) string {
	t.Helper()
	if p.repo == nil {
		t.Fatal("repo is nil: session persistence disabled (cfg.Session.Enabled=false?)")
	}
	// 走生产建边界路径（createPendingBoundSession → 初始化器建 runtime）后显式
	// 换 current——与 /new 的选轨语义一致；先切 NewProvider，runtime 在初始化器
	// 里按 p.deps 基座捕获 provider。
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return pv, nil }
	resources := p.refreshResources()
	newID, rollback, err := p.createPendingBoundSession("", resources)
	if err != nil {
		t.Fatalf("create persisted session: %v", err)
	}
	defer p.releasePendingSession(newID)
	newRT := p.manager.Get(newID)
	if newRT == nil {
		rollback()
		t.Fatalf("created session %q has no attached runtime", newID)
	}
	if err := p.swapCurrentRuntime(newRT); err != nil {
		t.Fatalf("select persisted session %q: %v", newID, err)
	}
	return newID
}

// newPersistedPlugin 构造持久化启用的插件(跨会话测试的公共底座):真实
// NewPlugin+Init(真实 startSession 建 repo/首会话),测试再按生产形状注入
// 固定 provider 重建首会话(refreshSession 同 TestAttachEnsureHubAndJournalStatus)。
func newPersistedPlugin(t *testing.T, pv core.Provider) *AgentPlugin {
	t.Helper()
	root := t.TempDir()
	cfg := runtimeconfig.Default()
	cfg.Session.Dir = root
	cfg.Session.Enabled = true
	cfg.Memory.Enabled = false
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	hub := initHub(cfg)
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return pv, nil }
	p.deps.TitleStore = nil // run-control tests do not exercise title generation.
	p.refreshSession()
	if id := p.CurrentSessionID(); id == "" {
		t.Fatal("no current session id (store mount failed)")
	}
	return p
}

func TestSessionSecurityMutationsPublishOnlyPersistedSessionScopedInvalidations(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "test"})
	sessionA := p.CurrentSessionID()
	if sessionA == "" {
		t.Fatal("missing session A")
	}
	p.BindConnectionSessionReference("security-client", sessionA)
	sessionB := newPersistedSession(t, p, fixedProvider{content: "test"})

	listenerA, stopA, err := p.sessionEvents.subscribe(sessionA)
	if err != nil {
		t.Fatalf("subscribe A: %v", err)
	}
	defer stopA()
	listenerA2, stopA2, err := p.sessionEvents.subscribe(sessionA)
	if err != nil {
		t.Fatalf("subscribe second A client: %v", err)
	}
	defer stopA2()
	listenerB, stopB, err := p.sessionEvents.subscribe(sessionB)
	if err != nil {
		t.Fatalf("subscribe B: %v", err)
	}
	defer stopB()

	state, err := p.SetApprovalModeAtRevision(sessionA, "security-client", 0, session.ApprovalModeAuto)
	if err != nil {
		t.Fatalf("set approval mode: %v", err)
	}
	select {
	case event := <-listenerA.events:
		if event.Type != "session.security.updated" {
			t.Fatalf("event type = %q, want %q", event.Type, "session.security.updated")
		}
		var notice struct {
			SessionID string `json:"sessionId"`
			Revision  uint64 `json:"revision"`
		}
		if err := json.Unmarshal(event.Payload, &notice); err != nil {
			t.Fatalf("decode invalidation payload: %v", err)
		}
		if notice.SessionID != sessionA || notice.Revision != state.Revision {
			t.Fatalf("invalidation = %+v, want session %q revision %d", notice, sessionA, state.Revision)
		}
		if strings.Contains(string(event.Payload), "approvalMode") || strings.Contains(string(event.Payload), "rules") {
			t.Fatalf("invalidation carries authoritative state: %s", event.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("successful persisted mutation did not publish an invalidation")
	}
	select {
	case event := <-listenerA2.events:
		if event.Type != "session.security.updated" {
			t.Fatalf("second client event type = %q", event.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("second client attached to session A did not receive invalidation")
	}
	select {
	case event := <-listenerB.events:
		t.Fatalf("session B received session A invalidation: %+v", event)
	default:
	}

	if _, err := p.SetApprovalModeAtRevision(sessionA, "security-client", 0, session.ApprovalModeManual); !errors.Is(err, session.ErrSecurityRevisionConflict) {
		t.Fatalf("stale mutation error = %v, want revision conflict", err)
	}
	if _, err := p.RevokeScopedRuleAtRevision(sessionA, "security-client", "missing", state.Revision); err == nil {
		t.Fatal("missing-rule mutation unexpectedly succeeded")
	}
	select {
	case event := <-listenerA.events:
		t.Fatalf("failed mutation published invalidation: %+v", event)
	default:
	}
	select {
	case event := <-listenerA2.events:
		t.Fatalf("failed mutation reached second client: %+v", event)
	default:
	}
}

func TestSessionSecurityStoreIsScopedAndRestoredAfterRestart(t *testing.T) {
	root := t.TempDir()
	cfg := runtimeconfig.Default()
	cfg.Session.Dir = root
	cfg.Session.Enabled = true
	cfg.Memory.Enabled = false

	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(initHub(cfg)); err != nil {
		t.Fatalf("Init first plugin: %v", err)
	}
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: "test"}, nil
	}
	p.refreshSession()
	sidA := p.CurrentSessionID()
	if sidA == "" {
		t.Fatal("first plugin did not mount a session")
	}
	p.BindConnectionSessionReference("security-A", sidA)
	sidB := newPersistedSession(t, p, fixedProvider{content: "test"})

	rtA, rtB := p.manager.Get(sidA), p.manager.Get(sidB)
	if rtA == nil || rtB == nil {
		t.Fatal("expected both persisted runtimes to be registered")
	}
	if err := rtA.Session().SetApprovalMode(session.ApprovalModeAcceptEdits); err != nil {
		t.Fatalf("set mode for A: %v", err)
	}
	if err := rtB.Session().SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatalf("set mode for B: %v", err)
	}
	if got := rtA.Session().SecurityState().ApprovalMode; got != session.ApprovalModeAcceptEdits {
		t.Fatalf("A approval mode = %q, want accept_edits", got)
	}
	if got := rtB.Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("B approval mode = %q, want auto", got)
	}

	if err := p.Stop(); err != nil {
		t.Fatalf("Stop first plugin: %v", err)
	}

	p2 := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p2.Init(initHub(cfg)); err != nil {
		t.Fatalf("Init restarted plugin: %v", err)
	}
	t.Cleanup(func() { _ = p2.Stop() })
	if err := p2.ensureAISessionManager(); err != nil {
		t.Fatalf("create restarted ai-session manager: %v", err)
	}
	for _, tc := range []struct {
		id   string
		want session.ApprovalMode
	}{
		{id: sidA, want: session.ApprovalModeAcceptEdits},
		{id: sidB, want: session.ApprovalModeAuto},
	} {
		id, err := aisession.ParseID(tc.id)
		if err != nil {
			t.Fatalf("ParseID(%q): %v", tc.id, err)
		}
		if _, err := p2.aiSessions.Load(context.Background(), id); err != nil {
			t.Fatalf("load session %s after restart: %v", tc.id, err)
		}
		rt := p2.manager.Get(tc.id)
		if rt == nil {
			t.Fatalf("loaded session %s has no runtime", tc.id)
		}
		if got := rt.Session().SecurityState().ApprovalMode; got != tc.want {
			t.Errorf("session %s approval mode = %q, want %q", tc.id, got, tc.want)
		}
	}

	persistedStore, ok := p2.repo.Peek(sidA)
	if !ok {
		t.Fatalf("session %s store was not opened by load", sidA)
	}
	p2.deps.SecurityStore = persistedStore
	memoryID, err := p2.createInMemoryBoundSession(t.TempDir(), "memory-connection")
	if err != nil {
		t.Fatalf("create in-memory session: %v", err)
	}
	memoryRuntime := p2.manager.Get(memoryID)
	if memoryRuntime == nil {
		t.Fatalf("in-memory session %s has no runtime", memoryID)
	}
	if err := memoryRuntime.Session().SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatalf("in-memory session SetApprovalMode: %v", err)
	}
	if got := persistedStore.SecurityState().ApprovalMode; got != session.ApprovalModeAcceptEdits {
		t.Fatalf("memory session changed persisted store mode to %q", got)
	}
}

// TestCrossSessionRunControl(C3 修复验收):Session A 后台 run 运行中,创建
// Session B 使 CurrentSessionID 已是 B → CancelRun(A)/RunStatus(A)/
// SubscribeEvents(A)/PendingApprovals(A) 全部可达且作用于 A(A 的 hub 被复用、
// A 的 run 被取消且对 B 不可见),B 的控制面不受影响。
func TestCrossSessionRunControl(t *testing.T) {
	gated := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, gated)
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-A", sidA)

	// A 的后台 run 提交并等它真实开工(started 关闭 ⇒ run.started 事件已发布)。
	runA, _, err := p.StartRun(sidA, "conn-A", "hello-A", "req-cross-A", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(A): %v", err)
	}
	select {
	case <-gated.started:
	case <-time.After(5 * time.Second):
		t.Fatal("background run did not start in time")
	}

	// 会话边界:创建 Session B,current 切到 B(A 的 runtime 保留在册)。
	sidB := newPersistedSession(t, p, fixedProvider{content: "bg-B"})
	if sidB == sidA {
		t.Fatal("new session reused session A's id")
	}
	if got := p.CurrentSessionID(); got != sidB {
		t.Fatalf("CurrentSessionID = %q, want %q (B)", got, sidB)
	}

	// C3:current=B 时,A 的控制面全部可达,且作用于 A 自己的 runtime/journal。
	hubA := p.manager.Get(sidA).Hub() // StartRun 已建;PR3 起经订阅契约观察复用
	if hubA == nil {
		t.Fatal("setup: session A's hub not created by StartRun")
	}
	res, err := p.SubscribeEvents(sidA, 0)
	if err != nil {
		t.Fatalf("SubscribeEvents(A): %v", err)
	}
	if res.LatestSeq == 0 {
		t.Fatal("SubscribeEvents(A) latestSeq = 0, want > 0 (run.started was published before the provider gate)")
	}
	if got := p.manager.Get(sidA).Hub(); got != hubA {
		t.Fatal("SubscribeEvents(A) must resolve session A's runtime and reuse its own EventHub")
	}
	_ = res.Subscription.Close()

	state, _, _, err := p.RunStatus(sidA, runA)
	if err != nil {
		t.Fatalf("RunStatus(A, runA): %v", err)
	}
	if state != string(runtimeagent.RunRunning) {
		t.Fatalf("RunStatus(A, runA) = %q, want running", state)
	}
	pending, err := p.PendingApprovals(sidA)
	if err != nil || pending == nil {
		t.Fatalf("PendingApprovals(A) = %v, %v; want empty slice without error", pending, err)
	}

	// CancelRun(A) 作用于 A:取消被接受,A 的 run 收敛 cancelled。
	if err := p.CancelRun(sidA, "conn-A", runA); err != nil {
		t.Fatalf("CancelRun(A, runA): %v", err)
	}
	close(gated.release) // 闸门放行兜底:provider 返回后 execute 层按 runCtx 归一取消态
	waitForRunStatus(t, p, sidA, runA, string(runtimeagent.RunCancelled))

	// 隔离面:A 的 run 不出现在 B 的观测面(journal 按会话隔离)。
	if _, _, _, err := p.RunStatus(sidB, runA); err == nil {
		t.Fatal("RunStatus(B, runA) must not find session A's run")
	}

	runB, _, err := p.StartRun(sidB, "conn-B", "world-B", "req-cross-B", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(B): %v", err)
	}
	waitForRunStatus(t, p, sidB, runB, string(runtimeagent.RunCompleted))
}

// TestCrossSessionRequestIdempotency(I5 修复验收,第二轮评审 I5 收窄到会话作用
// 域):A 与 B 用同 requestId、不同 Input 各自启动 → 均成功、互不影响(跨会话
// 冲突扫描已删,各自局部递增 requestID 的两客户端不再互相拒绝);同会话同
// requestID:同 Input 幂等返回原 runID/state,不同 Input → conflict。
func TestCrossSessionRequestIdempotency(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "idem-A"})
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-A", sidA)

	// A 用 req-x 提交并等终态:后续判定不被 queued/running 时序干扰。
	runA, _, err := p.StartRun(sidA, "conn-A", "payload-A", "req-x", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(A): %v", err)
	}
	waitForRunStatus(t, p, sidA, runA, string(runtimeagent.RunCompleted))

	// 会话边界:current 切到 B。
	sidB := newPersistedSession(t, p, fixedProvider{content: "idem-B"})

	// 第二轮评审 I5:B 用同 requestId、不同 Input → 独立起跑成功(幂等作用域
	// 是会话),拿到自己的新 run,绝不误返 A 的 run。

	runB, _, err := p.StartRun(sidB, "conn-B", "payload-B", "req-x", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(B, same requestID, different input): %v", err)
	}
	if runB == runA {
		t.Fatal("StartRun(B, req-x) returned session A's run (组合键失效)")
	}
	waitForRunStatus(t, p, sidB, runB, string(runtimeagent.RunCompleted))

	// A 的 run 不受 B 提交影响:同键同 Input 幂等返回原 runID 与终态快照。
	id2, st2, err := p.StartRun(sidA, "conn-A", "payload-A", "req-x", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(A, same requestID, same input): %v", err)
	}
	if id2 != runA || st2 != string(runtimeagent.RunCompleted) {
		t.Fatalf("idempotent retry = (%q, %q), want (%q, completed)", id2, st2, runA)
	}

	// 同会话(B)同 requestID(req-x):同 Input 幂等返回原 runID;不同 Input →
	// agentcontrol.ErrRequestConflict(上轮 I5 的 Input 指纹校验收窄到同键范围)。
	id3, _, err := p.StartRun(sidB, "conn-B", "payload-B", "req-x", model.RunToolOptions{})
	if err != nil || id3 != runB {
		t.Fatalf("same-key retry = (%q, %v), want (%q, nil)", id3, err, runB)
	}
	if _, _, err := p.StartRun(sidB, "conn-B", "payload-B-changed", "req-x", model.RunToolOptions{}); !errors.Is(err, agentcontrol.ErrRequestConflict) {
		t.Fatalf("same-session same-key different-input err = %v, want agentcontrol.ErrRequestConflict", err)
	}
}

// TestCrossSessionApprovalOwnership 验证 C1 修复后的审批归属：服务端归属是授权
// 事实源——其他会话的调用方应答 B 的挂起审批会得到 ErrApprovalOwnership 且审批
// 不被消费；归属会话本人应答成功并送达 Wait；resolved 后归属仍可查，迟到决策
// 报 ErrApprovalResolved；未知 requestID 报 ErrApprovalUnknown，未知会话由路由
// 层报 ErrSessionNotFound。
func TestCrossSessionApprovalOwnership(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "approval-A"})
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-A", sidA)
	sidB := newPersistedSession(t, p, fixedProvider{content: "approval-B"})

	// 会话 B 的待决审批:直接经 SDK 审批管理面注册(归属 sidB),模拟 B 的
	// run 命中 HITL(decideFunc → ApprovalManager.Wait 的落账形态)。
	mgr := p.manager.Approvals()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	decided := make(chan hitl.Decision, 1)
	go func() {
		decided <- mgr.Wait(ctx, sidB, "run-b", &hitl.InterruptRequest{
			ID:        "req-b-1",
			ToolName:  "bash",
			Command:   `{"cmd":"ls"}`,
			CreatedAt: time.Now(),
			ExpiresAt: time.Now().Add(30 * time.Second),
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := p.manager.ApprovalOwner("req-b-1"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("approval req-b-1 never registered with the manager")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// ① 越权:声明 sidA 应答归属 sidB 的审批 → agentcontrol.ErrApprovalOwnership,审批不被
	// 消费(归属原样,后续归属会话本人仍可应答)。
	err := p.ResolveApproval(sidA, "conn-A", "req-b-1", hitl.Decision{Type: hitl.DecisionApprove})
	if !errors.Is(err, agentcontrol.ErrApprovalOwnership) {
		t.Fatalf("ResolveApproval(sidA, B's approval) err = %v, want agentcontrol.ErrApprovalOwnership", err)
	}
	if owner, ok := p.manager.ApprovalOwner("req-b-1"); !ok || owner != sidB {
		t.Fatalf("ownership after rejected respond = (%q, %v), want (%q, true) (被拒决策不得消费审批)", owner, ok, sidB)
	}

	// ② 未知 requestID → ErrApprovalUnknown 语义的明确错误。
	if err := p.ResolveApproval(sidB, "conn-B", "req-missing", hitl.Decision{Type: hitl.DecisionApprove}); !errors.Is(err, runtimeagent.ErrApprovalUnknown) {
		t.Fatalf("ResolveApproval(unknown requestID) err = %v, want ErrApprovalUnknown", err)
	}

	// ③ 归属会话本人应答 → 成功,决策送达 Wait(首个有效决策获胜)。
	if err := p.ResolveApproval(sidB, "conn-B", "req-b-1", hitl.Decision{Type: hitl.DecisionApprove, Message: "go"}); err != nil {
		t.Fatalf("ResolveApproval(sidB, own approval): %v", err)
	}
	select {
	case d := <-decided:
		if d.Type != hitl.DecisionApprove || d.InterruptID != "req-b-1" {
			t.Fatalf("Wait decision = %+v, want approve for req-b-1", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after ResolveApproval")
	}

	// ④ resolved 后归属仍可查(滞留条目,宽限窗内):迟到决策报
	// ErrApprovalResolved 而非归属错误/未知——归属校验不得提前吞掉迟到语义。
	if err := p.ResolveApproval(sidB, "conn-B", "req-b-1", hitl.Decision{Type: hitl.DecisionReject}); !errors.Is(err, runtimeagent.ErrApprovalResolved) {
		t.Fatalf("late ResolveApproval err = %v, want ErrApprovalResolved", err)
	}

	if err := p.ResolveApproval("bogus-session", "conn-B", "req-b-1", hitl.Decision{Type: hitl.DecisionApprove}); !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("ResolveApproval(unknown session) err = %v, want ErrSessionNotFound", err)
	}
}

// TestActiveRunNonCurrentSession 验证第二轮评审 I1 的修复：会话 A 的后台 run
// 在途时切到会话 B，ActiveRun(A) 仍返回 A 自己的在途快照；修复前
// requireCurrentSession 对非 current 会话恒返回 false，attach 的 currentRun=null
// 与事实不符。对照：B 无在途 run、未知会话返回 false，A 终态后归位 false；该
// 快照与 attach 的 currentRun 同源于 rt.Active()。
func TestActiveRunNonCurrentSession(t *testing.T) {
	gated := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, gated)
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-A", sidA)

	// A 的后台 run 提交并等它真实开工(started 关闭 ⇒ run 已 running)。
	runA, _, err := p.StartRun(sidA, "conn-A", "hello-A", "req-active-A", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(A): %v", err)
	}
	select {
	case <-gated.started:
	case <-time.After(5 * time.Second):
		t.Fatal("background run did not start in time")
	}

	// 会话边界:current 切到 B(A 的 runtime 保留在册)。
	sidB := newPersistedSession(t, p, fixedProvider{content: "bg-B"})
	if got := p.CurrentSessionID(); got != sidB {
		t.Fatalf("CurrentSessionID = %q, want %q (B)", got, sidB)
	}

	// I1:非 current 会话的在途快照可达,且就是 A 的那个 run。
	runID, state, ok := p.ActiveRun(sidA)
	if !ok {
		t.Fatal("ActiveRun(non-current session with in-flight run) = ok=false, want true")
	}
	if runID != runA {
		t.Fatalf("ActiveRun(A) runID = %q, want %q", runID, runA)
	}
	if state != string(runtimeagent.RunRunning) {
		t.Fatalf("ActiveRun(A) state = %q, want %q", state, runtimeagent.RunRunning)
	}

	// 对照:B 无在途 run → false;未知会话 → false(快照观察,非错误)。
	if _, _, ok := p.ActiveRun(sidB); ok {
		t.Fatal("ActiveRun(B) with no run = ok=true, want false")
	}
	if _, _, ok := p.ActiveRun("bogus-session"); ok {
		t.Fatal("ActiveRun(unknown session) = ok=true, want false")
	}

	// A 的 run 终态后 active 清空:ActiveRun(A) 归位 false(active 语义与
	// RunStatus 的 active 分支同源)。
	close(gated.release)
	waitForRunStatus(t, p, sidA, runA, string(runtimeagent.RunCompleted))
	if _, _, ok := p.ActiveRun(sidA); ok {
		t.Fatal("ActiveRun(A) after the run completed = ok=true, want false (active cleared)")
	}
}

// gatedRunJournal 是 RunStateJournal 的闸门包装，挂在生产真实的 journal 写点上：
// 首个 AppendState（StartRun 同步段的 queued durable-first 记录）挂起在 release
// 上，模拟本会话慢盘；放行后透传给内嵌 store，queued/running/completed 照常
// 落账。entered 在进入 AppendState 时关闭，为测试提供「已进入同步段写点、guard
// 必被本会话 StartRun 持有」的确定性信号。
type gatedRunJournal struct {
	*session.RunJournalStore
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

var _ runtimeagent.RunStateJournal = (*gatedRunJournal)(nil)

func (j *gatedRunJournal) AppendState(rec session.RunStateRecord) error {
	j.once.Do(func() { close(j.entered) })
	<-j.release
	return j.RunJournalStore.AppendState(rec)
}

// TestCrossSessionStartRunNotBlockedByFsync 验证 DE2-I1 的会话级锁粒度：会话 A
// 的 StartRun 停在同步段 journal 写点（持 guard、fsync 挂起）期间——① 会话 B
// 的 AcquireControl/StartRun 照常完成，慢盘不再跨会话串行；② B 对 A 的接管在
// 提交前无法插入（校验与提交同临界区）；③ 放行后 A 提交完成、接管随后发生，
// 已提交的后台 Run 不被撤销，两会话各自收敛 completed。
func TestCrossSessionStartRunNotBlockedByFsync(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "cross-fsync"})
	sidA := p.CurrentSessionID()

	// 会话 A 的 Run journal 换成闸门包装(内嵌真实 store,事件面 RunEvents 不
	// 动):refreshSession 重建 current runtime,新会话本体吃进闸门 journal。
	stA := p.currentStore()
	if stA == nil {
		t.Fatal("session A has no store (persistence disabled?)")
	}
	real := session.NewRunJournalStore(p.repo, stA)
	gated := &gatedRunJournal{
		RunJournalStore: real,
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
	// 以闸门 journal 重建 session A 的 current runtime（同 id 换轨）：StartRun 无
	// Binding 时经 current 解析，闸门必须装进 current 的 journal 位；生产重建
	// （buildRuntimeWithResources）按会话绑定新 journal 实例，闸门需显式注入。
	gatedDeps := p.deps
	gatedDeps.Store = stA
	gatedDeps.RunJournal = gated
	gatedDeps.RunEvents = gated
	gatedRT := runtimeagent.NewSessionRuntime(sidA, runtimeagent.NewSession(gatedDeps))
	if err := p.swapCurrentRuntime(gatedRT); err != nil {
		t.Fatalf("swap gated runtime: %v", err)
	}
	p.BindConnectionSessionReference("conn-A", sidA)

	// A 的 StartRun 提交后停在同步段写点(guard 持有中)。
	startedA := make(chan struct{}, 1)
	var startErrA error
	var runA string
	go func() {
		id, _, err := p.StartRun(sidA, "conn-A", "slow-A", "req-fsync-A", model.RunToolOptions{})
		runA, startErrA = id, err
		close(startedA)
	}()
	select {
	case <-gated.entered:
	case <-startedA:
		t.Fatalf("StartRun(A) returned (%q, %v) before entering the queued-record write", runA, startErrA)
	case <-time.After(5 * time.Second):
		t.Fatal("StartRun(A) never reached the queued-record journal write")
	}

	// ① 跨会话独立:A 挂起期间,B 的控制面照常(先建会话 B 再获取/提交)。
	sidB := newPersistedSession(t, p, fixedProvider{content: "fast-B"})

	runB, _, err := p.StartRun(sidB, "conn-B", "fast-B", "req-fsync-B", model.RunToolOptions{})
	if err != nil {
		t.Fatalf("StartRun(B) while A's fsync is stuck: %v (跨会话控制操作被串行化,DE2-I1 回归)", err)
	}

	// A second short commit on session A must wait for the first commit.
	commit := make(chan error, 1)
	go func() { commit <- p.control.WithSessionGuard(sidA, func() error { return nil }) }()
	select {
	case <-commit:
		t.Fatal("same-session commit interleaved with run admission")
	case <-time.After(100 * time.Millisecond):
	}

	close(gated.release)
	select {
	case <-startedA:
		if startErrA != nil {
			t.Fatalf("StartRun(A) after release: %v", startErrA)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StartRun(A) did not return after the fsync gate was released")
	}
	select {
	case err := <-commit:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("same-session commit did not complete")
	}

	// 收束:A 的 run 不受接管影响继续完成;B 的 run 正常完成(两会话事件面/
	// journal 各自隔离,RunStatus 走各自会话的 journal 权威分支)。
	waitForRunStatus(t, p, sidA, runA, string(runtimeagent.RunCompleted))
	waitForRunStatus(t, p, sidB, runB, string(runtimeagent.RunCompleted))
}
