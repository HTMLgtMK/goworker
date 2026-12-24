//go:build unix

package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestGreetingCommandPreviewsFreshDraftWithoutSession(t *testing.T) {
	t.Setenv("LC_ALL", "")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANG", "zh_CN.UTF-8")
	cfg := config.Default()
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	p := NewPlugin(cfg.ToRuntime(), runtimeconfig.Paths{})
	if err := eng.Register(p); err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	rec := &greetingRunProvider{fixedProvider: fixedProvider{content: `{"text":"Preview greeting","suggestions":["Test suggestion"]}`}}
	p.providerFactory = func(*runtimeconfig.Config) (core.Provider, error) { return rec, nil }

	binding := &agentcontrol.SessionBinding{}
	binding.SetDraftApprovalMode("auto")
	cliCtx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(t.Context(), binding), "tui-test")
	call := func(ctx context.Context, line string) (string, error) {
		var out strings.Builder
		err := eng.Eval(model.NewContext(ctx, func(s string) { out.WriteString(s) }, nil, nil), line)
		return out.String(), err
	}
	count := len(p.ListSessions())
	first, err := call(cliCtx, "/greeting")
	if err != nil || !strings.Contains(first, "Preview greeting") || !strings.Contains(first, "Test suggestion") || !strings.Contains(first, "llm_greeting_api") {
		t.Fatal(first, err)
	}
	second, err := call(cliCtx, "/greeting zh-CN Asia/Shanghai")
	if err != nil || !strings.Contains(second, "llm_greeting_api") || first == second {
		t.Fatalf("second preview: %s %v", second, err)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("expected two fresh model requests, got %d", len(rec.requests))
	}
	var firstReq, secondReq map[string]any
	if err := json.Unmarshal([]byte(rec.requests[0][1].Content), &firstReq); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(rec.requests[1][1].Content), &secondReq); err != nil {
		t.Fatal(err)
	}
	if firstReq["locale"] != "zh-CN" || secondReq["locale"] != "zh-CN" || !strings.HasSuffix(secondReq["localTime"].(string), "+08:00") {
		t.Fatalf("locale/timezone: %v %v", firstReq, secondReq)
	}
	if binding.Get() != "" || binding.Draft().ApprovalMode != "auto" || len(p.ListSessions()) != count {
		t.Fatal("preview changed/created draft session")
	}
	if _, err := call(t.Context(), "/greeting"); err == nil || len(rec.requests) != 2 {
		t.Fatal("non-CLI could invoke preview")
	}
	if _, err := call(cliCtx, "/greeting en invalid/timezone"); err == nil || len(rec.requests) != 2 {
		t.Fatal("invalid timezone reached provider")
	}
	if out, err := call(cliCtx, "/greeting help"); err != nil || !strings.Contains(out, "Usage:") || len(rec.requests) != 2 {
		t.Fatal(out, err)
	}
	// A selected session remains unchanged and does not receive any preview.
	sid, err := p.CreateBoundSessionForConnection("", "tui-test")
	if err != nil {
		t.Fatal(err)
	}
	binding.Set(sid)
	st := p.storeFor(p.RouteSession(sid))
	if st == nil {
		t.Fatal("missing store")
	}
	if _, err := call(cliCtx, "/greeting"); err != nil {
		t.Fatal(err)
	}
	if len(rec.requests) != 3 || binding.Get() != sid || len(st.OriginalMessages()) != 0 || st.Greeting() != nil {
		t.Fatal("selected session polluted")
	}
}

func TestGreetingPreviewTextStripsTerminalControls(t *testing.T) {
	if got := greetingPreviewText("hello\x1b[2J\x07"); got != "hello[2J" {
		t.Fatal(got)
	}
}

// Repeating a local preview must not exhaust the cache reserved for real
// client drafts, or leave their other pending greeting IDs unclaimable.
func TestGreetingCommandPreviewDoesNotConsumeDraftCapacity(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "ordinary answer"})
	p.providerFactory = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: `{"text":"preview","suggestions":[]}`}, nil
	}
	ctx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(t.Context(), &agentcontrol.SessionBinding{}), "cli")
	id, _, err := p.GenerateDraftGreeting(t.Context(), "client", model.DraftGreetingRequest{DraftID: "real-draft", Locale: "en"})
	if err != nil {
		t.Fatal(err)
	}
	for range 140 {
		if err := p.handleGreeting(model.NewContext(ctx, func(string) {}, nil, nil)); err != nil {
			t.Fatal(err)
		}
	}
	sid, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "client", agentcontrol.SessionDraft{GreetingID: id})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.GetSessionGreeting(sid)
	if err != nil || got == nil || got.Text != "preview" {
		t.Fatalf("real greeting lost: %+v %v", got, err)
	}
}
