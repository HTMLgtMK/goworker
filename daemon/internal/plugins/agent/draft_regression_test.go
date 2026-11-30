package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

func TestDraftCreatesIsolatedInMemorySessions(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(initHub(cfg)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return fixedProvider{content: "ok"}, nil }
	for _, conn := range []string{"cli-a", "cli-b"} {
		id, err := p.CreateBoundSessionForConnection("", conn)
		if err != nil {
			t.Fatalf("create for %s: %v", conn, err)
		}
		if id == "" || p.manager.Get(id) == nil {
			t.Fatalf("runtime for %s = %q", conn, id)
		}
		bindings := p.control.SessionBindings(id)
		if len(bindings) != 1 || bindings[0] != conn {
			t.Fatalf("bindings for %s: %v", conn, bindings)
		}
		binding := &agentcontrol.SessionBinding{}
		binding.Set(id)
		ctx, _ := newContext("hello " + conn)
		ctx.Ctx = agentcontrol.WithBinding(context.Background(), binding)
		if err := p.handleAgent(ctx); err != nil {
			t.Fatalf("prompt for %s: %v", conn, err)
		}
		messages := p.manager.Get(id).Session().Conversation()
		if len(messages) == 0 || messages[0].Content != "hello "+conn {
			t.Fatalf("conversation for %s = %v", conn, messages)
		}
	}
	if got := p.manager.List(); len(got) != 2 || got[0].ID == got[1].ID {
		t.Fatalf("expected two distinct runtimes: %v", got)
	}
}

func TestConsolidateBoundSessionBeforeRelease(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	id, err := p.CreateBoundSessionForConnection("", "cli-consolidate")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ConsolidateSession(context.Background(), id); err != nil {
		t.Fatalf("consolidate session: %v", err)
	}
	if p.manager.Get(id) == nil {
		t.Fatal("consolidation released the bound session")
	}
	if err := p.ConsolidateSession(context.Background(), "missing"); err == nil {
		t.Fatal("missing session must not fall back to current")
	}
}

func TestConsolidateKeepsOtherConnectionBinding(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	id, err := p.CreateBoundSessionForConnection("", "cli-owner")
	if err != nil {
		t.Fatal(err)
	}
	p.BindConnectionSessionReference("other", id)
	if err := p.ConsolidateSession(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	p.BindConnectionSessionReference("cli-owner", "")
	if p.manager.Get(id) == nil {
		t.Fatal("released a session still bound to another connection")
	}
	bindings := p.control.SessionBindings(id)
	if len(bindings) != 1 || bindings[0] != "other" {
		t.Fatalf("remaining bindings = %v", bindings)
	}
	p.BindConnectionSessionReference("other", "")
}

func TestConsolidationKeepsSessionAliveDuringDisconnect(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	id, err := p.CreateBoundSessionForConnection("", "cli-concurrent")
	if err != nil {
		t.Fatal(err)
	}
	rt := p.manager.Get(id)
	release, err := rt.AcquireRun(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			release()
		}
	}()
	done := make(chan error, 1)
	go func() { done <- p.ConsolidateSession(context.Background(), id) }()
	deadline := time.After(5 * time.Second)
	for len(p.control.SessionBindings(id)) < 2 {
		select {
		case <-deadline:
			t.Fatal("consolidation did not retain session")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	p.BindConnectionSessionReference("cli-concurrent", "")
	if p.manager.Get(id) != rt {
		t.Fatal("disconnect released runtime during consolidation")
	}
	release()
	held = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consolidation did not finish")
	}
	if p.manager.Get(id) != nil {
		t.Fatal("temporary consolidation reference was not released")
	}
}

func TestConsolidateBoundSessionPersistsMemory(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	client, err := memory.NewClient(t.TempDir(), 10)
	if err != nil {
		t.Fatal(err)
	}
	p.memory = client
	p.deps.Memory = client
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: `{"tasks":[{"title":"test task","summary_delta":"done"}],"decisions":[]}`}, nil
	}
	id, err := p.CreateBoundSessionForConnection("", "cli-memory")
	if err != nil {
		t.Fatal(err)
	}
	store, err := p.repo.Open(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit([]core.Message{{Role: "user", Content: "complete test task", MsgID: session.NewMsgID()}}); err != nil {
		t.Fatal(err)
	}
	if err := p.ConsolidateSession(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	tasks, err := client.OpenTasks(10)
	if err != nil || len(tasks) != 1 || tasks[0].Title != "test task" {
		t.Fatalf("tasks = %v, err = %v", tasks, err)
	}
	if pending := store.PendingAfterCursor(); len(pending) != 0 {
		t.Fatalf("checkpoint did not advance cursor: %v", pending)
	}
	p.BindConnectionSessionReference("cli-memory", "")
	if p.manager.Get(id) != nil {
		t.Fatal("session still registered after release")
	}
}

func TestConsolidateBoundSessionPropagatesCheckpointError(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	client, err := memory.NewClient(t.TempDir(), 10)
	if err != nil {
		t.Fatal(err)
	}
	p.memory = client
	p.deps.Memory = client
	want := errors.New("checkpoint provider failed")
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return nil, want }
	id, err := p.CreateBoundSessionForConnection("", "cli-checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	store, err := p.repo.Open(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit([]core.Message{{Role: "user", Content: "remember this", MsgID: session.NewMsgID()}}); err != nil {
		t.Fatal(err)
	}
	if err := p.ConsolidateSession(context.Background(), id); !errors.Is(err, want) {
		t.Fatalf("consolidate error = %v, want %v", err, want)
	}
	if len(store.PendingAfterCursor()) == 0 {
		t.Fatal("failed checkpoint advanced the cursor")
	}
}

func TestDraftHistoryAndUsageDoNotCreateSession(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	binding := &agentcontrol.SessionBinding{}
	for _, name := range []string{"history", "usage"} {
		t.Run(name, func(t *testing.T) {
			ctx, output := newContext()
			ctx.Ctx = agentcontrol.WithBinding(context.Background(), binding)
			var err error
			if name == "history" {
				err = p.handleHistory(ctx)
			} else {
				err = p.handleUsage(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), "no ") {
				t.Fatalf("output = %q", output.String())
			}
			if binding.Get() != "" {
				t.Fatal("draft acquired a session")
			}
		})
	}
	binding.Set("missing")
	ctx, _ := newContext()
	ctx.Ctx = agentcontrol.WithBinding(context.Background(), binding)
	if err := p.handleHistory(ctx); err == nil {
		t.Fatal("history must reject a dangling binding")
	}
}
