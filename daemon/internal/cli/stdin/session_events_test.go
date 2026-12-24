//go:build unix

package stdin

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type eventTestRouter struct{ *runtimeagent.SessionManager }

func (r eventTestRouter) RouteSession(id string) *runtimeagent.SessionRuntime { return r.Get(id) }

type eventTestProvider struct{ text string }

func (p eventTestProvider) Name() string  { return "test" }
func (p eventTestProvider) Model() string { return "test" }
func (p eventTestProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: p.text}}}}, nil
}
func (p eventTestProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}

func TestSessionEventsRenderManagedRunsWhileEditing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	st, err := repo.Create(ctx, session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	journal := session.NewRunJournalStore(repo, st)
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	rt := runtimeagent.NewSessionRuntime(st.SessionID(), runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config:       runtimeconfig.Default(),
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*runtimeconfig.Config) (core.Provider, error) { return eventTestProvider{"unique-response"}, nil },
		Store:        st, RunJournal: journal, RunEvents: journal,
	}))
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	control := agentcontrol.NewService(manager, eventTestRouter{manager}, nil)
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := eng.RegisterCapability(model.SessionSourceCapability, control); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.termWidth.Store(80)
	var out bytes.Buffer
	f.stream.out = &out
	f.stream.errOut = &out
	f.binding.Set(rt.ID)
	f.editor, _ = testLineEditor()
	f.editor.renderMu = &f.uiMu
	f.editor.beforeLeave = func() { restore := f.editor.suspendInput(); f.stream.finish(); restore() }
	f.editor.SetCompleter(newCompleter([]model.Command{{Name: "/cron"}, {Name: "/compact"}}))
	if err := f.ensureSessionEvents(); err != nil {
		t.Fatal(err)
	}
	defer f.stopSessionEvents()
	read := readLineAsync(f.editor)
	typeString(f.editor, "draft input")
	typeKey(f.editor, key(KeyArrowLeft))
	// FIFO barrier through the editor queue: wait for the cursor movement.
	for {
		f.uiMu.Lock()
		ready := string(f.editor.buf) == "draft input" && f.editor.pos == 10
		f.uiMu.Unlock()
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("editor did not receive input")
		case <-time.After(time.Millisecond):
		}
	}
	input := core.TextInput("cron prompt")
	input.Metadata = core.InputMetadata{Source: "scheduled", SourceID: "test-schedule", RequestID: "execution-1"}
	handle, err := control.SubmitRun(rt.ID, runtimeagent.RunRequest{Input: input, PublishInputOnStart: true}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := handle.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	if !f.events.waitLatest() {
		t.Fatal("events not rendered")
	}
	f.uiMu.Lock()
	rendered := stripANSI(out.String())
	pos, buf := f.editor.pos, string(f.editor.buf)
	f.uiMu.Unlock()
	if !strings.Contains(rendered, "Cron · test-schedule") || !strings.Contains(rendered, "cron prompt") || !strings.Contains(rendered, "unique-response") {
		t.Fatalf("missing cron output: %s", rendered)
	}
	if pos != 10 || buf != "draft input" {
		t.Fatalf("draft changed: %q @%d", buf, pos)
	}
	typeKey(f.editor, char('X'))
	typeKey(f.editor, key(KeyEnter))
	select {
	case got := <-read:
		if got.line != "draft inpuXt" || got.canceled {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal("editor stuck")
	}
	// A normal input uses the exact same event stream without cron label.
	handle, err = control.SubmitRun(rt.ID, runtimeagent.RunRequest{Input: core.TextInput("normal prompt")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := handle.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	if !f.events.waitLatest() {
		t.Fatal("normal run not rendered")
	}
	f.uiMu.Lock()
	rendered = stripANSI(out.String())
	f.uiMu.Unlock()
	if strings.Count(rendered, "Cron · test-schedule") != 1 || strings.Contains(rendered, "normal prompt") {
		t.Fatal(rendered)
	}
	if got := f.events.cursor.Load(); got != rt.Hub().LatestSeq() {
		t.Fatalf("cursor=%d", got)
	}
}

type replaySourceStub struct {
	*agentcontrol.Service
	history []core.Message
}

func (s replaySourceStub) SubscribeSessionHistory(_ context.Context, id string) ([]core.Message, agentcontrol.AttachResult, error) {
	res, err := s.SubscribeLiveEvents(id)
	return s.history, res, err
}

// Durable history is rendered once; subsequent scheduled runs use live events.
func TestResumeSessionHistoryAndEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	st, err := repo.Create(ctx, session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	journal := session.NewRunJournalStore(repo, st)
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	rt := runtimeagent.NewSessionRuntime(st.SessionID(), runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config:       runtimeconfig.Default(),
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*runtimeconfig.Config) (core.Provider, error) { return eventTestProvider{"resume reply"}, nil },
		Store:        st, RunJournal: journal, RunEvents: journal,
	}))
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	control := agentcontrol.NewService(manager, eventTestRouter{manager}, nil)
	submit := func(label string) {
		t.Helper()
		input := core.TextInput(label)
		input.Metadata = core.InputMetadata{Source: "scheduled", SourceID: label, RequestID: label}
		handle, err := control.SubmitRun(rt.ID, runtimeagent.RunRequest{Input: input, PublishInputOnStart: true}, runtimeagent.RunCallbacks{})
		if err != nil {
			t.Fatal(err)
		}
		if res, err := handle.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
			t.Fatal(res, err)
		}
	}
	submit("old-cron")
	watermark := rt.Hub().LatestSeq()
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := eng.RegisterCapability(model.SessionSourceCapability, replaySourceStub{control, st.ActiveView()}); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.termWidth.Store(80)
	var out bytes.Buffer
	f.stream.out, f.stream.errOut = &out, &out
	f.binding.Set(rt.ID)
	f.liveSessionID = rt.ID
	if err := f.ensureSessionEvents(); err != nil {
		t.Fatal(err)
	}
	defer f.stopSessionEvents()
	if got := f.events.cursor.Load(); got != watermark {
		t.Fatalf("start cursor %d, want %d", got, watermark)
	}
	submit("new-cron")
	if !f.events.waitLatest() {
		t.Fatal("new cron run missing")
	}
	f.uiMu.Lock()
	got := stripANSI(out.String())
	f.uiMu.Unlock()
	if strings.Count(got, "Cron · old-cron") != 1 || strings.Count(got, "> old-cron") != 1 || !strings.Contains(got, "Cron · new-cron") || !strings.Contains(got, "resume reply") {
		t.Fatal(got)
	}
}

// A final key event can fail without advancing latest or producing any more
// events. The TUI must warn from the integrity state, not just cursor gaps.
type finalEventFailureJournal struct {
	*session.RunJournalStore
}

func (j finalEventFailureJournal) AppendEvent(rec session.EventRecord) error {
	if rec.Type == session.EventRunFinished {
		return errors.New("injected final event write error")
	}
	return j.RunJournalStore.AppendEvent(rec)
}

func TestSessionEventIntegrityWarningWithoutFurtherEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	st, err := repo.Create(ctx, session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	journal := session.NewRunJournalStore(repo, st)
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	rt := runtimeagent.NewSessionRuntime(st.SessionID(), runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config:       runtimeconfig.Default(),
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*runtimeconfig.Config) (core.Provider, error) { return eventTestProvider{"durable-reply"}, nil },
		Store:        st, RunJournal: journal, RunEvents: finalEventFailureJournal{journal},
	}))
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	control := agentcontrol.NewService(manager, eventTestRouter{manager}, nil)
	cfg := config.Default()
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	if err := eng.RegisterCapability(model.SessionSourceCapability, control); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(eng, &cfg.Frontend.Stdin)
	f.termWidth.Store(80)
	var out bytes.Buffer
	f.stream.out, f.stream.errOut = &out, &out
	f.binding.Set(rt.ID)
	if err := f.ensureSessionEvents(); err != nil {
		t.Fatal(err)
	}
	defer f.stopSessionEvents()
	handle, err := control.SubmitRun(rt.ID, runtimeagent.RunRequest{Input: core.TextInput("prompt")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := handle.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
		t.Fatal(res, err)
	}
	if rt.Hub().ReplayIntegrity() != runtimeagent.ReplayIntegrityIncomplete || !f.events.waitLatest() {
		t.Fatal("expected incomplete history with a caught-up cursor")
	}
	for {
		f.uiMu.Lock()
		rendered := stripANSI(out.String())
		f.uiMu.Unlock()
		if strings.Contains(rendered, "session event history incomplete") {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("missing integrity warning")
		case <-time.After(5 * time.Millisecond):
		}
	}
	// Warning is sticky but not spammed, and durable history remains usable.
	f.reportReplayIntegrity(f.events, runtimeagent.ReplayIntegrityIncomplete)
	f.uiMu.Lock()
	rendered := stripANSI(out.String())
	f.uiMu.Unlock()
	if strings.Count(rendered, "session event history incomplete") != 1 {
		t.Fatalf("warning duplicated: %s", rendered)
	}
	if got := st.ActiveView(); len(got) < 2 || got[len(got)-1].Content != "durable-reply" {
		t.Fatalf("persisted history lost: %+v", got)
	}
}
