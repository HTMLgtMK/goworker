package stdin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// queueTestProvider blocks the first Chat call until release so tests can submit
// followers while the head is active.
type queueTestProvider struct {
	mu          sync.Mutex
	prompts     []string
	blockFirst  bool
	entered     chan struct{}
	enteredOnce sync.Once
	release     chan struct{}
	releaseOnce sync.Once
}

func newQueueTestProvider() *queueTestProvider {
	return &queueTestProvider{blockFirst: true, entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *queueTestProvider) Name() string  { return "queue-test" }
func (p *queueTestProvider) Model() string { return "test" }

func (p *queueTestProvider) Chat(ctx context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	prompt := ""
	for _, m := range req.Messages {
		if m.Role == "user" {
			prompt = m.Content
		}
	}
	p.mu.Lock()
	p.prompts = append(p.prompts, prompt)
	block := p.blockFirst
	if block {
		p.blockFirst = false
	}
	p.mu.Unlock()
	if block {
		p.enteredOnce.Do(func() { close(p.entered) })
		select {
		case <-p.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "reply: " + prompt}}}}, nil
}

func (p *queueTestProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}

func (p *queueTestProvider) recorded() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.prompts...)
}

// promptQueueSource supplies the test-only nonblocking submission capability on
// top of the real SessionManager while keeping agentcontrol.Service's event and
// cancel surfaces.
type promptQueueSource struct {
	*agentcontrol.Service
	manager *runtimeagent.SessionManager
	mu      sync.Mutex
	lastCtx *model.Context
}

func (s *promptQueueSource) SubmitPrompt(ctx *model.Context, input string) (runtimeagent.RunHandle, error) {
	sessionID := ""
	if binding := agentcontrol.BindingFromCtx(ctx.Ctx); binding != nil {
		sessionID = binding.Get()
	}
	s.mu.Lock()
	s.lastCtx = ctx
	s.mu.Unlock()
	cb := runtimeagent.RunCallbacks{Write: ctx.Writer, Decide: ctx.Decide, Publish: ctx.Publish}
	return s.manager.StartRun(sessionID, runtimeagent.RunRequest{
		LifecycleParent: ctx.Ctx,
		ValidateStart:   ctx.Ctx.Err,
		Input:           core.TextInput(input),
	}, cb)
}

func (s *promptQueueSource) lastContext() *model.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastCtx
}

type queueTestFixture struct {
	f      *StdinFrontend
	source *promptQueueSource
	rt     *runtimeagent.SessionRuntime
	pv     *queueTestProvider
	out    *bytes.Buffer
}

func newQueueTestFixture(t *testing.T) *queueTestFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	st, err := repo.Create(ctx, session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	journal := session.NewRunJournalStore(repo, st)
	manager := runtimeagent.NewSessionManager()
	t.Cleanup(func() { manager.Close() })
	pv := newQueueTestProvider()
	t.Cleanup(func() { pv.releaseOnce.Do(func() { close(pv.release) }) })
	rt := runtimeagent.NewSessionRuntime(st.SessionID(), runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config:       runtimeconfig.Default(),
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*runtimeconfig.Config) (core.Provider, error) { return pv, nil },
		Store:        st, RunJournal: journal, RunEvents: journal,
	}))
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	control := agentcontrol.NewService(manager, eventTestRouter{manager}, nil)
	source := &promptQueueSource{Service: control, manager: manager}
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := eng.RegisterCapability(model.SessionSourceCapability, source); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.termWidth.Store(80)
	out := &bytes.Buffer{}
	f.stream.out, f.stream.errOut = out, out
	f.binding.Set(rt.ID)
	f.editor, _ = testLineEditor()
	f.editor.renderMu = &f.uiMu
	f.editor.beforeLeave = func() { restore := f.editor.suspendInput(); f.stream.finish(); restore() }
	if err := f.ensureSessionEvents(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.stopSessionEvents() })
	return &queueTestFixture{f: f, source: source, rt: rt, pv: pv, out: out}
}

func (fx *queueTestFixture) promptContext() *model.Context {
	commandCtx := agentcontrol.WithBinding(context.Background(), fx.f.binding)
	commandCtx = agentcontrol.WithCLISecurityClientID(commandCtx, fx.f.connectionID)
	events := fx.f.events
	writer := func(s string) {
		if events != nil && fx.f.binding.Get() == events.sessionID {
			events.waitLatest()
		}
		fx.f.Write(s)
	}
	decide := func(*hitl.InterruptRequest) hitl.Decision {
		return hitl.Decision{Type: hitl.DecisionReject}
	}
	return model.NewContext(commandCtx, writer, decide, nil)
}

func (fx *queueTestFixture) waitIdle(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		fx.f.runMu.Lock()
		owned := len(fx.f.ownedRuns)
		tx := len(fx.f.queuedOwned)
		fx.f.runMu.Unlock()
		if owned == 0 && tx == 0 && fx.rt.Active() == nil && len(fx.rt.PendingRuns()) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue did not settle: owned=%d queuedOwned=%d active=%v pending=%v", owned, tx, fx.rt.Active(), fx.rt.PendingRuns())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (fx *queueTestFixture) rendered() string {
	fx.f.uiMu.Lock()
	defer fx.f.uiMu.Unlock()
	return stripANSI(fx.out.String())
}

func TestPromptQueueSubmitDisplaysPendingAndPromotes(t *testing.T) {
	fx := newQueueTestFixture(t)

	fx.f.submitPrompt(fx.promptContext(), "first prompt", fx.f.events)
	select {
	case <-fx.pv.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("head never started")
	}

	fx.f.submitPrompt(fx.promptContext(), "second prompt", fx.f.events)
	if pending := fx.rt.PendingRuns(); len(pending) != 1 {
		t.Fatalf("PendingRuns = %v, want 1 follower", pending)
	}
	if got := fx.rendered(); !strings.Contains(got, "⏳ queued (1/1): second prompt") {
		t.Fatalf("missing queue notice:\n%s", got)
	}

	fx.pv.releaseOnce.Do(func() { close(fx.pv.release) })
	fx.waitIdle(t)
	if !fx.f.events.waitLatest() {
		t.Fatal("events not rendered")
	}
	if got := fx.pv.recorded(); len(got) != 2 || got[0] != "first prompt" || got[1] != "second prompt" {
		t.Fatalf("prompts = %v, want [first prompt second prompt]", got)
	}
	rendered := fx.rendered()
	for _, want := range []string{
		"▶ starting queued prompt: second prompt",
		"reply: first prompt",
		"reply: second prompt",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("missing %q in output:\n%s", want, rendered)
		}
	}
}

func TestCancelLastOwnedRunCancelsQueuedFollower(t *testing.T) {
	fx := newQueueTestFixture(t)

	fx.f.submitPrompt(fx.promptContext(), "head prompt", fx.f.events)
	select {
	case <-fx.pv.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("head never started")
	}
	fx.f.submitPrompt(fx.promptContext(), "queued prompt", fx.f.events)
	if pending := fx.rt.PendingRuns(); len(pending) != 1 {
		t.Fatalf("PendingRuns = %v, want 1 follower", pending)
	}

	fx.f.cancelLastOwnedRun()
	deadline := time.Now().Add(5 * time.Second)
	for len(fx.rt.PendingRuns()) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("follower not cancelled: %v", fx.rt.PendingRuns())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := fx.rendered(); !strings.Contains(got, "⏹ cancelled queued prompt: queued prompt") {
		t.Fatalf("missing cancel notice:\n%s", got)
	}

	fx.pv.releaseOnce.Do(func() { close(fx.pv.release) })
	fx.waitIdle(t)
	if got := fx.pv.recorded(); len(got) != 1 || got[0] != "head prompt" {
		t.Fatalf("prompts = %v, want [head prompt]", got)
	}
}

func TestPromptPreStartFailureReportsError(t *testing.T) {
	fx := newQueueTestFixture(t)
	fx.f.submitPrompt(fx.promptContext(), "head prompt", fx.f.events)
	select {
	case <-fx.pv.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("head never started")
	}
	fx.f.submitPrompt(fx.promptContext(), "blocked prompt", fx.f.events)
	fx.rt.SetReadOnlyReason(errors.New("workspace gone"))
	fx.pv.releaseOnce.Do(func() { close(fx.pv.release) })
	fx.waitIdle(t)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if got := fx.rendered(); strings.Contains(got, "error: workspace gone") {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("pre-start error not reported:\n%s", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPromptCallbacksGatedBySession(t *testing.T) {
	fx := newQueueTestFixture(t)
	fx.f.submitPrompt(fx.promptContext(), "head prompt", fx.f.events)
	select {
	case <-fx.pv.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("head never started")
	}
	ctx := fx.source.lastContext()
	if ctx == nil {
		t.Fatal("submitter did not receive a model.Context")
	}
	fx.f.binding.Set("other-session")
	before := fx.rendered()
	ctx.Writer("stale output\n")
	if after := fx.rendered(); after != before {
		t.Fatalf("output leaked after session switch:\nbefore=%q\nafter=%q", before, after)
	}
	decision := ctx.Decide(&hitl.InterruptRequest{ID: "req-1", Command: "danger"})
	if decision.Type != hitl.DecisionReject {
		t.Fatalf("cross-session decide = %q, want reject", decision.Type)
	}
	fx.pv.releaseOnce.Do(func() { close(fx.pv.release) })
	fx.waitIdle(t)
}

func TestKeyWatcherCancelRouting(t *testing.T) {
	newWatcher := func() (*keyWatcher, chan struct{}, chan struct{}, *int, *int, *bool, *bool) {
		editorCh := make(chan struct{}, 1)
		modalCh := make(chan struct{}, 1)
		idle, agent := 0, 0
		modal, active := false, true
		kw := &keyWatcher{cancelCh: editorCh, modalCancelCh: modalCh}
		kw.isModal = func() bool { return modal }
		kw.editorActive = func() bool { return active }
		kw.editorHasInput = func() bool { return true }
		kw.onIdleCancel = func() { idle++ }
		kw.attach(func() { agent++ })
		return kw, editorCh, modalCh, &idle, &agent, &modal, &active
	}
	poll := func(name string, ch chan struct{}, want bool) {
		t.Helper()
		select {
		case <-ch:
			if !want {
				t.Fatalf("%s: unexpected signal", name)
			}
		default:
			if want {
				t.Fatalf("%s: missing signal", name)
			}
		}
	}

	// Modal owns the cancel key; neither editor nor running agent is touched.
	kw, editorCh, modalCh, idle, agent, modal, active := newWatcher()
	*modal = true
	kw.Consume(key(KeyEsc))
	poll("modal", modalCh, true)
	poll("editor", editorCh, false)
	if *idle != 0 || *agent != 0 {
		t.Fatalf("modal cancel touched idle=%d agent=%d", *idle, *agent)
	}

	// Editor with typed input: Esc clears input only.
	kw, editorCh, modalCh, idle, agent, modal, active = newWatcher()
	kw.detach()
	kw.Consume(key(KeyEsc))
	poll("editor", editorCh, true)
	poll("modal", modalCh, false)
	if *idle != 0 {
		t.Fatalf("typed input cancelled prompt: idle=%d", *idle)
	}

	// Empty editor: Esc cancels the last owned prompt, no cancel signal to editor.
	kw, editorCh, modalCh, idle, agent, modal, active = newWatcher()
	kw.detach()
	kw.editorHasInput = func() bool { return false }
	kw.Consume(key(KeyCtrlC))
	poll("editor", editorCh, false)
	if *idle != 1 {
		t.Fatalf("idle cancel = %d, want 1", *idle)
	}

	// Synchronous command running (editor inactive): cancelAgent still fires.
	kw, editorCh, modalCh, idle, agent, modal, active = newWatcher()
	*active = false
	kw.Consume(key(KeyEsc))
	poll("editor", editorCh, true)
	if *agent != 1 {
		t.Fatalf("agent cancel = %d, want 1", *agent)
	}
}

func TestModalOwnsInputWhileEditorActive(t *testing.T) {
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	out := &bytes.Buffer{}
	f.stream.out, f.stream.errOut = out, out
	f.editor, _ = testLineEditor()
	f.editor.renderMu = &f.uiMu
	f.editor.beforeLeave = func() { restore := f.editor.suspendInput(); f.stream.finish(); restore() }
	f.hitlConsumer = NewHITLConsumer(f.modalCancelCh, f.Write)
	f.hitlConsumer.SetRawWriter(func(s string) { f.withTerminal(func() { fmt.Fprint(out, s) }) })
	f.keyWatcher = &keyWatcher{cancelCh: f.cancelCh, modalCancelCh: f.modalCancelCh}
	f.keyWatcher.isModal = f.modalOwnsInput
	f.keyWatcher.editorActive = func() bool { return f.editor != nil && f.editor.IsActive() }
	f.keyWatcher.editorHasInput = func() bool { return f.editor != nil && f.editor.HasInput() }
	f.keyWatcher.onIdleCancel = f.cancelLastOwnedRun
	f.stack.Push(f.keyWatcher)
	f.stack.Push(f.editor)

	readCh := readLineAsync(f.editor)
	typeString(f.editor, "draft")
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.uiMu.Lock()
		ready := string(f.editor.buf) == "draft"
		f.uiMu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("editor did not accept input")
		}
		time.Sleep(time.Millisecond)
	}

	type modalResult struct {
		decision hitl.Decision
		canceled bool
	}
	runModal := func() chan modalResult {
		ch := make(chan modalResult, 1)
		go func() {
			d, c := f.decideModal(&hitl.InterruptRequest{ID: "req-1", Command: "rm -rf /", RiskReason: "danger"})
			ch <- modalResult{d, c}
		}()
		deadline := time.Now().Add(2 * time.Second)
		for !f.hitlConsumer.active.Load() {
			if time.Now().After(deadline) {
				t.Fatal("modal did not become active")
			}
			time.Sleep(time.Millisecond)
		}
		return ch
	}

	// Approval modal: arrows must not move the hidden editor buffer, chars go to modal.
	ch := runModal()
	f.stack.dispatch(key(KeyArrowLeft))
	f.stack.dispatch(char('a'))
	f.stack.dispatch(key(KeyEnter))
	select {
	case r := <-ch:
		if r.canceled || r.decision.Type != hitl.DecisionApprove {
			t.Fatalf("modal result = %+v", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("modal did not finish")
	}
	f.uiMu.Lock()
	buf, pos, paused := string(f.editor.buf), f.editor.pos, f.editor.paused.Load()
	f.uiMu.Unlock()
	if buf != "draft" || pos != len("draft") || paused {
		t.Fatalf("editor state after modal: buf=%q pos=%d paused=%v", buf, pos, paused)
	}
	if !f.editor.IsActive() {
		t.Fatal("editor inactive after modal")
	}

	// Cancel modal: Esc aborts only the modal; the editor ReadLine is not cancelled.
	ch = runModal()
	f.stack.dispatch(key(KeyEsc))
	select {
	case r := <-ch:
		if !r.canceled {
			t.Fatal("modal not canceled")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("modal cancel timed out")
	}
	select {
	case r := <-readCh:
		t.Fatalf("editor was cancelled during modal: %+v", r)
	default:
	}

	// Editor still receives input after the modal returns.
	f.stack.dispatch(char('!'))
	f.stack.dispatch(key(KeyEnter))
	select {
	case r := <-readCh:
		if r.canceled || r.line != "draft!" {
			t.Fatalf("editor result = %+v, want draft!", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("editor did not return after modal")
	}
}

func TestModalInputFlagRoutesEscBeforeHITLActive(t *testing.T) {
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	out := &bytes.Buffer{}
	f.stream.out, f.stream.errOut = out, out
	f.editor, _ = testLineEditor()
	f.editor.renderMu = &f.uiMu
	f.hitlConsumer = NewHITLConsumer(f.modalCancelCh, f.Write)
	f.keyWatcher = &keyWatcher{cancelCh: f.cancelCh, modalCancelCh: f.modalCancelCh}
	f.keyWatcher.isModal = f.modalOwnsInput
	f.keyWatcher.editorActive = func() bool { return f.editor != nil && f.editor.IsActive() }
	f.keyWatcher.editorHasInput = func() bool { return f.editor != nil && f.editor.HasInput() }
	f.keyWatcher.onIdleCancel = func() { t.Error("idle cancel should not run while modal owns input") }
	f.stack.Push(f.keyWatcher)
	f.stack.Push(f.editor)

	f.beginModal()
	if !f.modalOwnsInput() {
		t.Fatal("modal input flag not set")
	}
	f.stack.dispatch(key(KeyEsc))
	select {
	case <-f.modalCancelCh:
	default:
		t.Fatal("Esc not routed to modal before readLine became active")
	}
	f.endModal()
	if f.modalOwnsInput() {
		t.Fatal("modal input flag not cleared")
	}
	select {
	case <-f.modalCancelCh:
		t.Fatal("stale modal cancel signal not drained")
	default:
	}
}

type cancelStub struct {
	mu        sync.Mutex
	cancelled []string
}

func (s *cancelStub) CancelRun(sessionID, connectionID, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelled = append(s.cancelled, runID)
	return nil
}

func TestCancelOwnedPromptsClearsQueue(t *testing.T) {
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	stub := &cancelStub{}
	if err := eng.RegisterCapability(model.SessionSourceCapability, stub); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.ownedRuns = []*ownedPrompt{
		{sessionID: "s", runID: "run-a", prompt: "a"},
		{sessionID: "s", runID: "run-b", prompt: "b"},
	}
	f.queuedOwned = map[string]string{"run-b": "b"}
	f.ownedPhase = true
	f.cancelOwnedPrompts()
	if got := strings.Join(stub.cancelled, ","); got != "run-b,run-a" {
		t.Fatalf("cancel order = %q, want run-b,run-a", got)
	}
	if len(f.ownedRuns) != 0 || len(f.queuedOwned) != 0 || f.ownedPhase {
		t.Fatalf("owned state not cleared: %+v %+v %v", f.ownedRuns, f.queuedOwned, f.ownedPhase)
	}
}

func TestPromptTextOnlyStripsAgentCommands(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "plain", input: "fix   this", want: "fix this"},
		{name: "agent", input: "/agent fix it", want: "fix it"},
		{name: "ai", input: "/ai fix it", want: "fix it"},
		{name: "llm", input: "/llm /tmp/foo 帮我分析这个日志", want: "/tmp/foo 帮我分析这个日志"},
		{name: "leading path", input: "/tmp/foo 帮我分析这个日志", want: "/tmp/foo 帮我分析这个日志"},
		{name: "unknown slash", input: "/unknown text", want: "/unknown text"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := promptText(tt.input); got != tt.want {
				t.Fatalf("promptText(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
