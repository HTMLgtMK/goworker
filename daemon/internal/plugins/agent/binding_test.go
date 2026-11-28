package service

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

// binding_test.go 验证连接级 binding 的路由优先级、空/悬空 binding 行为，以及
// /new 和断连时只释放发起方引用、保留仍被其他连接绑定的会话。

// TestBindingRoutesPromptToBoundSession:current 已是 B 时,Binding→A 的连接
// prompt(handleAgent)路由到 A 的 runtime/store,B 的会话不受影响。
func TestBindingRoutesPromptToBoundSession(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "echo-A"})
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-A", sidA)
	sidB := newPersistedSession(t, p, fixedProvider{content: "echo-B"})
	if sidA == sidB {
		t.Fatal("fixture produced identical session ids")
	}

	// 连接级 Binding 指向 A(非 current)。
	b := &agentcontrol.SessionBinding{}
	b.Set(sidA)
	ctx := agentcontrol.WithBinding(context.Background(), b)

	// 解析点:binding 优先命中 A 的 runtime(注册表权威,CR4),不是 current(B)。
	rt, err := p.sessionRuntimeIn(ctx)
	if err != nil {
		t.Fatalf("sessionRuntimeIn(binding→A): %v", err)
	}
	if rt != p.manager.Get(sidA) {
		t.Fatal("sessionRuntimeIn(binding→A) must resolve session A's runtime")
	}
	if rt == p.currentSession() {
		t.Fatal("sessionRuntimeIn(binding→A) must not fall back to current (B)")
	}

	// 取数点:storeFor 按被解析 runtime 取 A 自己的 store(repo 实例唯一缓存)。
	stA := p.currentStoreIn(ctx)
	if stA == nil || stA.SessionID() != sidA {
		t.Fatalf("currentStoreIn(binding→A) = %v, want session A's store", stA)
	}

	// prompt(handleAgent)落到 A:会话本体收到 user 消息,B 无消息。
	mctx, _ := newContext("hello-from-bound")
	mctx.Ctx = ctx
	if err := p.handleAgent(mctx); err != nil {
		t.Fatalf("handleAgent(binding→A): %v", err)
	}
	convA := p.manager.Get(sidA).Session().Conversation()
	if len(convA) == 0 || convA[0].Role != "user" || convA[0].Content != "hello-from-bound" {
		t.Fatalf("session A conversation = %v, want the bound prompt", convA)
	}
	if convB := p.currentSession().Session().Conversation(); len(convB) != 0 {
		t.Fatalf("session B conversation = %v, want empty (prompt must not leak to current)", convB)
	}
}

// TestBindingDanglingSessionFailsHonest:Binding 指向已被收口(注销出 manager)
// 的会话 → 解析点显式错误(ErrSessionNotFound),handleAgent 诚实失败,绝不
// 静默回落 current(那会把请求串到别的会话的工作区)。
func TestBindingDanglingSessionFailsHonest(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "x"})
	sidA := p.CurrentSessionID()
	sidB := newPersistedSession(t, p, fixedProvider{content: "x"})

	// 模拟 /new 收口对旧 id 的注销(P5-5:manager.Remove)。
	p.manager.Remove(sidA)

	b := &agentcontrol.SessionBinding{}
	b.Set(sidA)
	ctx := agentcontrol.WithBinding(context.Background(), b)

	rt, err := p.sessionRuntimeIn(ctx)
	if rt != nil || err == nil {
		t.Fatalf("sessionRuntimeIn(dangling) = %v, %v; want nil, ErrSessionNotFound", rt, err)
	}
	if !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("sessionRuntimeIn(dangling) err = %v, want wrapping ErrSessionNotFound", err)
	}

	mctx, _ := newContext("hi")
	mctx.Ctx = ctx
	err = p.handleAgent(mctx)
	if err == nil || !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("handleAgent(dangling binding) = %v, want honest session-not-found", err)
	}

	// An explicit empty binding is a draft, not permission to route to the process-wide current session.
	rtEmpty, errEmpty := p.sessionRuntimeIn(agentcontrol.WithBinding(context.Background(), &agentcontrol.SessionBinding{}))
	if rtEmpty != nil || !errors.Is(errEmpty, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("sessionRuntimeIn(empty binding) = %v, %v; want explicit session-not-found", rtEmpty, errEmpty)
	}
	rtNoBinding, errNoBinding := p.sessionRuntimeIn(context.Background())
	if errNoBinding != nil || rtNoBinding == nil {
		t.Fatal("sessionRuntimeIn(no binding) = nil, want current runtime")
	}
	if p.CurrentSessionID() != sidB {
		t.Fatalf("CurrentSessionID = %q, want %q (fallback intact)", p.CurrentSessionID(), sidB)
	}
}

func TestConnectionBoundSessionCreationProtectsDraftFromCleanup(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	sessionID, err := p.CreateBoundSessionForConnection("", "cli-test")
	if err != nil {
		t.Fatalf("CreateBoundSessionForConnection: %v", err)
	}
	if got := p.control.SessionBindings(sessionID); !reflect.DeepEqual(got, []string{"cli-test"}) {
		t.Fatalf("session bindings = %v, want [cli-test]", got)
	}

	p.cleanupEmptySession(context.Background(), sessionID)
	if p.manager.Get(sessionID) == nil {
		t.Fatal("cleanup released a session retained by the CLI connection")
	}
	if _, err := p.repo.Open(sessionID); err != nil {
		t.Fatalf("cleanup removed a bound draft session: %v", err)
	}

	p.BindConnectionSessionReference("cli-test", "")
	if p.manager.Get(sessionID) != nil {
		t.Fatal("session runtime remains registered after its final connection reference was released")
	}
}

func TestBoundCLINewReturnsToDraftWithoutCreatingSession(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	oldID := p.CurrentSessionID()
	before, err := p.repo.List(context.Background())
	if err != nil {
		t.Fatalf("list sessions before /new: %v", err)
	}

	binding := &agentcontrol.SessionBinding{}
	binding.Set(oldID)
	ctx, output := newContext()
	ctx.Ctx = agentcontrol.WithBinding(context.Background(), binding)
	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}
	if got := binding.Get(); got != "" {
		t.Fatalf("binding after /new = %q, want unbound draft", got)
	}
	if got := p.CurrentSessionID(); got != oldID {
		t.Fatalf("current session after bound CLI /new = %q, want unchanged %q", got, oldID)
	}
	after, err := p.repo.List(context.Background())
	if err != nil {
		t.Fatalf("list sessions after /new: %v", err)
	}
	if len(after) != len(before) {
		t.Fatalf("/new created a session: before=%d after=%d", len(before), len(after))
	}
	if !strings.Contains(output.String(), "draft ready") {
		t.Fatalf("/new output = %q, want draft confirmation", output.String())
	}
}

func TestEmptyBindingNewKeepsSessionDraft(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	initialID := p.CurrentSessionID()
	initialSessions, err := p.repo.List(context.Background())
	if err != nil {
		t.Fatalf("list initial sessions: %v", err)
	}
	binding := &agentcontrol.SessionBinding{}
	ctx, output := newContext()
	ctx.Ctx = agentcontrol.WithBinding(context.Background(), binding)

	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("handleNew in draft: %v", err)
	}
	if binding.Get() != "" {
		t.Fatalf("draft binding = %q, want empty", binding.Get())
	}
	if p.CurrentSessionID() != initialID {
		t.Fatalf("CurrentSessionID = %q, want unchanged %q", p.CurrentSessionID(), initialID)
	}
	if !strings.Contains(output.String(), "draft ready") {
		t.Fatalf("handleNew output = %q, want draft confirmation", output.String())
	}
	items, err := p.repo.List(context.Background())
	if err != nil {
		t.Fatalf("list sessions: %v", err)
	}
	if len(items) != len(initialSessions) {
		t.Fatalf("/new in draft changed persisted sessions from %d to %d", len(initialSessions), len(items))
	}
	for i := range items {
		if items[i].SessionID != initialSessions[i].SessionID {
			t.Fatalf("/new in draft replaced session %q with %q", initialSessions[i].SessionID, items[i].SessionID)
		}
	}
}

// TestHandleNewKeepsSessionWhileOtherConnectionBound verifies that /new only releases
// the initiating connection's binding. Another connection keeps the old session alive;
// releasing its final binding closes the runtime but preserves data for repository reopen.
func TestHandleNewKeepsSessionWhileOtherConnectionBound(t *testing.T) {
	t.Skip("ACP prompt /new is rejected; ACP behavior is covered by TestACPPromptNewRequiresStandardSessionNew")
	p := newPersistedPlugin(t, fixedProvider{content: "x"})
	sidA := p.CurrentSessionID()

	// 两连接登记绑定(与 handler CreateSession 的登记侧同款)。
	p.BindConnectionSessionReference("conn-1", sidA)
	p.BindConnectionSessionReference("conn-2", sidA)

	b1 := &agentcontrol.SessionBinding{}
	b1.Set(sidA) // 连接 1(发起方)
	b2 := &agentcontrol.SessionBinding{}
	b2.Set(sidA) // 连接 2(旁观者,Binding 连接私有,§6.2 第 4 条)

	mctx, _ := newContext()
	mctx.Ctx = agentcontrol.WithClientID(agentcontrol.WithBinding(context.Background(), b1), "conn-1")
	if err := p.handleNew(mctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}

	// TEARDOWN 语义不变:current 换到新会话;发起方 Binding 清空(回落 current
	// 语义,落到新会话)。
	sidNew := p.CurrentSessionID()
	if sidNew == sidA || sidNew == "" {
		t.Fatalf("CurrentSessionID after /new = %q, want a fresh session id", sidNew)
	}
	if p.manager.Get(sidA) == nil {
		t.Fatal("session A must stay registered while conn-2 is still bound (Plan A2 引用计数:引用未归零不收口)")
	}

	// 只摘发起方:发起方 Binding 清空(回落 current 语义,落到新会话);连接 2
	// 的 Binding 原样保留。
	if got := b1.Get(); got != "" {
		t.Fatalf("initiator binding = %q, want empty (detached)", got)
	}
	if got := b2.Get(); got != sidA {
		t.Fatalf("observer binding = %q, want %q (untouched)", got, sidA)
	}

	// 发起方的下一次解析回落 current → 新会话。
	rt1, err := p.sessionRuntimeIn(agentcontrol.WithBinding(context.Background(), b1))
	if err != nil || rt1 != p.currentSession() {
		t.Fatalf("initiator re-resolve = %v, %v; want current runtime", rt1, err)
	}

	// 旁观连接仍可 prompt 旧会话:解析命中 A 的 runtime,prompt 落到 A 的会话本体
	// (多 session 并行:A 不因发起方换轨而失活)。
	rt2, err := p.sessionRuntimeIn(agentcontrol.WithBinding(context.Background(), b2))
	if err != nil || rt2 == nil || rt2.ID != sidA {
		t.Fatalf("observer re-resolve = %v, %v; want session A runtime", rt2, err)
	}
	pmctx, _ := newContext("still-alive")
	pmctx.Ctx = agentcontrol.WithBinding(context.Background(), b2)
	if err := p.handleAgent(pmctx); err != nil {
		t.Fatalf("prompt on surviving session A: %v", err)
	}
	convA := p.manager.Get(sidA).Session().Conversation()
	if len(convA) == 0 || convA[0].Role != "user" || convA[0].Content != "still-alive" {
		t.Fatalf("session A conversation = %v, want the surviving prompt", convA)
	}

	// 旁观连接断连(ReleaseConnection,handler.Close 的收口路径):A 引用归零 →
	// 收口(runtime 注销);store 数据保留,经 repo.Open 重开拿活实例(A2.1①)。
	p.ReleaseConnection("conn-2")
	if p.manager.Get(sidA) != nil {
		t.Fatal("session A must be released after the last binding dropped (断连收口)")
	}
	st, err := p.repo.Open(sidA)
	if err != nil {
		t.Fatalf("repo.Open(released session): %v", err)
	}
	if _, err := st.Commit([]core.Message{{Role: "user", Content: "reopened", MsgID: session.NewMsgID()}}); err != nil {
		t.Fatalf("commit on reopened store: %v", err)
	}

	// 旁观者残留的 Binding 指向已收口的会话 → 诚实失败(不静默串到新会话)。
	rt2, err = p.sessionRuntimeIn(agentcontrol.WithBinding(context.Background(), b2))
	if rt2 != nil || !errors.Is(err, runtimeagent.ErrSessionNotFound) {
		t.Fatalf("observer re-resolve after release = %v, %v; want honest session-not-found", rt2, err)
	}

	// 无 Binding(CLI)的 /new 不受牵连:照常作用于 current。
	mctx2, buf := newContext()
	if err := p.handleNew(mctx2); err != nil {
		t.Fatalf("handleNew(no binding): %v", err)
	}
	if !strings.Contains(buf.String(), "New session started") {
		t.Fatalf("CLI /new output = %q", buf.String())
	}
	if got := p.CurrentSessionID(); got == sidNew {
		t.Fatalf("CLI /new did not advance current (%q)", got)
	}
}

func TestNewUnbindsOnlyTheSessionBeingReplaced(t *testing.T) {
	t.Skip("ACP prompt /new is rejected; ACP behavior is covered by TestACPPromptNewRequiresStandardSessionNew")
	p := newPersistedPlugin(t, fixedProvider{content: "x"})
	sidA := p.CurrentSessionID()
	p.BindConnectionSessionReference("conn-1", sidA)
	sidB := newPersistedSession(t, p, fixedProvider{content: "x"})

	// One connection can retain a previously loaded session while selecting another.
	p.BindConnectionSessionReference("conn-1", sidB)
	b := &agentcontrol.SessionBinding{}
	b.Set(sidB)

	mctx, _ := newContext()
	mctx.Ctx = agentcontrol.WithClientID(agentcontrol.WithBinding(context.Background(), b), "conn-1")
	if err := p.handleNew(mctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}

	if got := p.control.SessionBindings(sidA); !reflect.DeepEqual(got, []string{"conn-1"}) {
		t.Fatalf("session A bindings after /new = %v, want [conn-1]", got)
	}
	if got := p.control.SessionBindings(sidB); len(got) != 0 {
		t.Fatalf("session B bindings after /new = %v, want empty", got)
	}
	if p.manager.Get(sidA) == nil {
		t.Fatal("previously loaded session A must remain alive after /new on session B")
	}
	if p.manager.Get(sidB) != nil {
		t.Fatal("session B must be released after its final binding is removed")
	}
}

func TestReleaseConnectionReleasesAllBoundSessions(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "x"})
	sidA := p.CurrentSessionID()
	sidB := newPersistedSession(t, p, fixedProvider{content: "x"})
	p.BindConnectionSessionReference("conn-1", sidA)
	p.BindConnectionSessionReference("conn-1", sidB)
	_ = newPersistedSession(t, p, fixedProvider{content: "x"})

	p.ReleaseConnection("conn-1")
	for _, sessionID := range []string{sidA, sidB} {
		if p.manager.Get(sessionID) != nil {
			t.Errorf("session %s remains registered after disconnect", sessionID)
		}
		if got := p.control.SessionBindings(sessionID); len(got) != 0 {
			t.Errorf("session %s bindings after disconnect = %v, want empty", sessionID, got)
		}
	}
}
