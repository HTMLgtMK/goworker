package service

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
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
