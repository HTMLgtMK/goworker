package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	aisession "github.com/tinguo/goworker/ai-session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/greeting"
)

func TestDraftGreetingBindsWithoutConversationOrRun(t *testing.T) {
	ctx := context.Background()
	realProvider := &greetingRunProvider{fixedProvider: fixedProvider{content: "ordinary answer"}}
	p := newPersistedPlugin(t, realProvider)
	p.providerFactory = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: `{"text":"Welcome GT","suggestions":["Continue"]}`}, nil
	}
	before := len(p.ListSessions())
	id, got, err := p.GenerateDraftGreeting(ctx, "conn", model.DraftGreetingRequest{DraftID: "draft", Locale: "en", Timezone: "Asia/Shanghai"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Text != "Welcome GT" || got.Source != "llm_greeting_api" {
		t.Fatalf("greeting: %+v", got)
	}
	if len(p.ListSessions()) != before {
		t.Fatal("generation created a session")
	}
	draft := agentcontrol.SessionDraft{GreetingID: id}
	other, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "other", draft)
	if err != nil {
		t.Fatal(err)
	}
	if value, err := p.GetSessionGreeting(other); err != nil || value != nil {
		t.Fatalf("cross-connection binding = %+v, %v", value, err)
	}
	sid, rollback, err := p.CreateBoundSessionWithRollbackFromDraft("", "conn", draft)
	if err != nil {
		t.Fatal(err)
	}
	st := p.storeFor(p.RouteSession(sid))
	if st == nil || len(st.OriginalMessages()) != 0 || len(st.ActiveView()) != 0 || len(st.PendingAfterCursor()) != 0 {
		t.Fatal("greeting polluted history")
	}
	if value, err := p.GetSessionGreeting(sid); err != nil || value == nil || value.Text != got.Text {
		t.Fatalf("bound greeting = %+v, %v", value, err)
	}
	if journal := p.RunJournal(p.RouteSession(sid)); journal != nil {
		_, latest, ok, err := journal.SeqRange()
		if err != nil || (ok && latest != 0) {
			t.Fatalf("greeting produced journal events: %v %d %v", ok, latest, err)
		}
	}
	if err := rollback(); err != nil {
		t.Fatal(err)
	}
	sid, _, err = p.CreateBoundSessionWithRollbackFromDraft("", "conn", draft)
	if err != nil {
		t.Fatal(err)
	}
	if value, err := p.GetSessionGreeting(sid); err != nil || value == nil || value.Text != got.Text {
		t.Fatalf("retry greeting = %+v, %v", value, err)
	}
	binding := &agentcontrol.SessionBinding{}
	binding.Set(sid)
	mctx, _ := newContext("actual first question")
	mctx.Ctx = agentcontrol.WithClientID(agentcontrol.WithBinding(ctx, binding), "conn")
	if err := p.handleAgent(mctx); err != nil {
		t.Fatal(err)
	}
	realProvider.mu.Lock()
	requests := append([][]core.Message(nil), realProvider.requests...)
	realProvider.mu.Unlock()
	if len(requests) == 0 {
		t.Fatal("first real prompt did not reach model")
	}
	for _, message := range requests[0] {
		if strings.Contains(message.Content, "Welcome GT") || strings.Contains(message.Content, "Generate a short, friendly personalized welcome") {
			t.Fatalf("greeting leaked to real model input: %+v", message)
		}
	}
	st = p.storeFor(p.RouteSession(sid))
	for _, message := range st.OriginalMessages() {
		if strings.Contains(message.Content, "Welcome GT") {
			t.Fatalf("greeting leaked into stored history: %+v", message)
		}
	}
	second, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "conn", draft)
	if err != nil {
		t.Fatal(err)
	}
	if value, err := p.GetSessionGreeting(second); err != nil || value != nil {
		t.Fatalf("reused greeting = %+v, %v", value, err)
	}
}

type greetingRunProvider struct {
	fixedProvider
	mu       sync.Mutex
	requests [][]core.Message
}

func (p *greetingRunProvider) Chat(ctx context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.mu.Lock()
	p.requests = append(p.requests, append([]core.Message(nil), req.Messages...))
	p.mu.Unlock()
	return p.fixedProvider.Chat(ctx, req)
}

// Inject the durable poison marker that an uncertain Store append would leave,
// between storage.Create and the real agent initializer. The session-package
// regression separately exercises the actual fsync/rollback failure.
type greetingPoisonOnceStorage struct {
	*session.AIStorageAdapter
	root       string
	poisonedID aisession.ID
}

func (s *greetingPoisonOnceStorage) Create(ctx context.Context, value aisession.Session) error {
	if err := s.AIStorageAdapter.Create(ctx, value); err != nil {
		return err
	}
	if s.poisonedID == "" {
		s.poisonedID = value.ID()
		marker := filepath.Join(s.root, value.ID().String(), ".security-state-poisoned")
		if err := os.WriteFile(marker, nil, 0600); err != nil {
			return errors.Join(err, s.AIStorageAdapter.Delete(ctx, value.ID()))
		}
	}
	return nil
}

func TestPoisonedGreetingCreationRollsBackAndReleasesClaim(t *testing.T) {
	ctx := context.Background()
	p := newPersistedPlugin(t, fixedProvider{content: "ordinary answer"})
	p.stopSessionCleanup()
	if p.aiSessions != nil {
		p.aiSessions.Close()
	}
	storage := &greetingPoisonOnceStorage{
		AIStorageAdapter: session.NewAIStorageAdapter(p.repo),
		root:             p.cfg.Session.Dir,
	}
	manager, err := aisession.NewSessionManager(storage, aisession.WithInitializer(p.initializeAISession))
	if err != nil {
		t.Fatal(err)
	}
	p.aiSessions = manager
	p.providerFactory = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: `{"text":"Welcome GT","suggestions":[]}`}, nil
	}

	greetingID, _, err := p.GenerateDraftGreeting(ctx, "conn", model.DraftGreetingRequest{DraftID: "draft", Locale: "en"})
	if err != nil {
		t.Fatal(err)
	}
	draft := agentcontrol.SessionDraft{GreetingID: greetingID, ApprovalMode: session.ApprovalModeManual}
	id, rollback, err := p.CreateBoundSessionWithRollbackFromDraft("", "conn", draft)
	if !errors.Is(err, session.ErrStorePoisoned) || id != "" || rollback != nil {
		t.Fatalf("poisoned creation = %q, rollback present=%t, %v", id, rollback != nil, err)
	}
	failedID := storage.poisonedID.String()
	if failedID == "" {
		t.Fatal("storage injection did not run")
	}
	if p.RouteSession(failedID) != nil {
		t.Fatal("poisoned runtime was published")
	}
	if _, ok := p.repo.Peek(failedID); ok {
		t.Fatal("poisoned Store remains mounted")
	}
	if _, err := os.Stat(filepath.Join(storage.root, failedID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("poisoned store was not deleted: %v", err)
	}
	if len(p.control.SessionBindings(failedID)) != 0 {
		t.Fatal("failed session retains a connection reference")
	}
	id, _, err = p.CreateBoundSessionWithRollbackFromDraft("", "conn", draft)
	if err != nil {
		t.Fatal(err)
	}
	greeting, err := p.GetSessionGreeting(id)
	if err != nil || greeting == nil || greeting.Text != "Welcome GT" {
		t.Fatalf("retry did not reclaim greeting: %+v, %v", greeting, err)
	}
}

func TestGreetingContextFiltersWorkspaceBeforeLimit(t *testing.T) {
	m, err := memory.NewClient(t.TempDir(), 50)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	cwd := t.TempDir()
	for i := 0; i < 6; i++ {
		if err := m.UpsertTask(&memory.Task{Cwd: cwd, Title: fmt.Sprintf("relevant-%d", i), Status: "open"}); err != nil {
			t.Fatal(err)
		}
	}
	other := t.TempDir()
	for i := 0; i < 20; i++ {
		if err := m.UpsertTask(&memory.Task{Cwd: other, Title: fmt.Sprintf("other-%d", i), Status: "open"}); err != nil {
			t.Fatal(err)
		}
	}

	builder := greeting.ContextBuilder{Enabled: true, Memory: m}
	got := builder.Build(cwd, "en", time.Now())
	if len(got.OpenTasks) != 5 {
		t.Fatalf("workspace tasks = %v, want five", got.OpenTasks)
	}
	for i, value := range got.OpenTasks {
		if want := fmt.Sprintf("relevant-%d", 5-i); value != want {
			t.Fatalf("workspace task %d = %q, want %q", i, value, want)
		}
	}
	if got := builder.Build("", "en", time.Now()); len(got.OpenTasks) != 0 {
		t.Fatalf("unspecified workspace exposed project tasks: %v", got.OpenTasks)
	}
}
