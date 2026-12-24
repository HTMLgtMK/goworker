package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
)

type failingDecisionJournal struct{ *stubEventJournal }

func (j *failingDecisionJournal) AppendEvent(rec session.EventRecord) error {
	if rec.Type == session.EventAutoDecision {
		return errors.New("auto decision journal failure")
	}
	return j.stubEventJournal.AppendEvent(rec)
}

func TestAutoDecisionPublishFailureDoesNotChangeDenial(t *testing.T) {
	cfg := config.Default()
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	provider := &reviewAcceptanceProvider{}
	journal := &failingDecisionJournal{&stubEventJournal{}}
	s := NewSession(SessionDeps{
		Config: cfg, SecurityStore: newMemorySecurityStore(), RunEvents: journal,
		CollectTools: func(sb *sandbox.Config, opts ToolCollectionOptions) []core.Tool {
			return DefaultTools(sb, opts.HostTools)
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
		NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) {
			return &runtimeReviewerStub{verdict: reviewer.VerdictDeny}, nil
		},
	})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	manager := NewSessionManager()
	defer manager.Close()
	rt := NewSessionRuntime("failure-session", s)
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	handle, err := manager.StartRun("failure-session", RunRequest{Input: core.TextInput("run")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := handle.Wait(ctx)
	if err != nil || result.State != RunCompleted {
		t.Fatalf("run = %+v, err = %v", result, err)
	}
	if got := rt.eventHub().ReplayIntegrity(); got != ReplayIntegrityIncomplete {
		t.Fatalf("replay integrity = %s", got)
	}
	for _, msg := range provider.messages {
		if msg.Role == "tool" && msg.ToolCallID == "review-call" && strings.Contains(msg.Content, "reviewer denied") {
			return
		}
	}
	t.Fatalf("model did not receive denial: %+v", provider.messages)
}

func TestAutoDecisionOnInvalidPolicySnapshot(t *testing.T) {
	cfg := config.Default()
	cfg.Sandbox.Mode = "invalid-mode"
	provider := &reviewAcceptanceProvider{}
	journal := &stubEventJournal{}
	s := NewSession(SessionDeps{
		Config: cfg, SecurityStore: newMemorySecurityStore(), RunEvents: journal,
		CollectTools: func(sb *sandbox.Config, opts ToolCollectionOptions) []core.Tool {
			return DefaultTools(sb, opts.HostTools)
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
	})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	manager := NewSessionManager()
	defer manager.Close()
	if err := manager.Register(NewSessionRuntime("invalid-policy", s)); err != nil {
		t.Fatal(err)
	}
	handle, err := manager.StartRun("invalid-policy", RunRequest{Input: core.TextInput("run")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := handle.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	var decisions []session.AutoDecisionEvent
	for _, rec := range journal.snapshot() {
		if rec.Type == session.EventAutoDecision {
			var decision session.AutoDecisionEvent
			if err := json.Unmarshal(rec.Payload, &decision); err != nil {
				t.Fatal(err)
			}
			decisions = append(decisions, decision)
		}
	}
	if len(decisions) != 1 || decisions[0].Decision != "deny" || decisions[0].ReasonCode != "policy_evaluation_failed" {
		t.Fatalf("decisions = %+v", decisions)
	}
}

func TestManagedAutoDecisionEventIsReplayed(t *testing.T) {
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	store, err := repo.Create(context.Background(), session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	journal := session.NewRunJournalStore(repo, store)
	cfg := config.Default()
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	provider := &reviewAcceptanceProvider{}
	security := newMemorySecurityStore()
	s := NewSession(SessionDeps{
		Config: cfg, SecurityStore: security, RunJournal: journal, RunEvents: journal,
		CollectTools: func(sb *sandbox.Config, opts ToolCollectionOptions) []core.Tool {
			return DefaultTools(sb, opts.HostTools)
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
		NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) {
			return &runtimeReviewerStub{verdict: reviewer.VerdictDeny}, nil
		},
	})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	manager := NewSessionManager()
	defer manager.Close()
	rt := NewSessionRuntime(store.SessionID(), s)
	if err := manager.Register(rt); err != nil {
		t.Fatal(err)
	}
	handle, err := manager.StartRun(store.SessionID(), RunRequest{Input: core.TextInput("run")}, RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := handle.Wait(ctx)
	if err != nil || result.State != RunCompleted {
		t.Fatalf("run = %+v, %v", result, err)
	}
	records, err := journal.ReadEvents(0)
	if err != nil {
		t.Fatal(err)
	}
	var found int
	for _, rec := range records {
		if rec.Type != session.EventAutoDecision {
			continue
		}
		found++
		if rec.RunID != handle.RunID || rec.SessionID != store.SessionID() || rec.FromSeq != 0 {
			t.Fatalf("bad event envelope: %+v", rec)
		}
		var payload session.AutoDecisionEvent
		if err := json.Unmarshal(rec.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload.ToolCallID != "review-call" || payload.ToolName != "bash" || payload.Decision != "deny" || payload.Source != "reviewer" || payload.ReasonCode != "reviewer_deny" {
			t.Fatalf("decision = %+v", payload)
		}
		if strings.Contains(string(rec.Payload), "python") {
			t.Fatalf("operation leaked: %s", rec.Payload)
		}
	}
	if found != 1 {
		t.Fatalf("persisted decisions = %d", found)
	}
	ch, err := rt.eventHub().Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case ev := <-ch:
			if ev.Type == session.EventAutoDecision {
				return
			}
		case <-ctx.Done():
			t.Fatal("auto decision missing from replay")
		}
	}
}
