package agent

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestServiceBackendSkipsLegacyCheckpointTriggers(t *testing.T) {
	client, err := memory.NewClient(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("open legacy store: %v", err)
	}
	defer client.Close()

	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	newSession := func() (*Session, *int) {
		providerCalls := 0
		s := NewSession(SessionDeps{
			Config: cfg,
			Memory: client,
			NewProvider: func(*runtimeconfig.Config) (core.Provider, error) {
				providerCalls++
				return nil, errors.New("legacy checkpoint provider must not be created")
			},
		})
		s.conversation = []core.Message{{Role: "user", Content: "a saved conversation"}}
		return s, &providerCalls
	}

	t.Run("new", func(t *testing.T) {
		s, providerCalls := newSession()
		s.CheckpointSync(context.Background(), s.Conversation(), RunCallbacks{})
		if *providerCalls != 0 {
			t.Fatalf("/new created %d legacy checkpoint providers", *providerCalls)
		}
	})

	t.Run("task checkpoint", func(t *testing.T) {
		s, providerCalls := newSession()
		if _, err := s.Consolidate(context.Background()); err != nil {
			t.Fatalf("/task checkpoint returned error: %v", err)
		}
		if *providerCalls != 0 {
			t.Fatalf("/task checkpoint created %d legacy checkpoint providers", *providerCalls)
		}
	})

	t.Run("compact leaves only compressor provider", func(t *testing.T) {
		s, providerCalls := newSession()
		if err := s.Compact(context.Background(), RunCallbacks{}); err != nil {
			t.Fatalf("/compact returned error: %v", err)
		}
		if *providerCalls != 1 {
			t.Fatalf("/compact created %d providers, want one for compression and none for legacy checkpoint", *providerCalls)
		}
	})
}

func TestServiceBackendKeepsRewindHistoryAvailable(t *testing.T) {
	store, err := session.Open(filepath.Join(t.TempDir(), "session"))
	if err != nil {
		t.Fatalf("open session store: %v", err)
	}
	defer store.Close()

	first, err := store.Commit([]core.Message{
		{Role: "user", Content: "first turn", MsgID: "first-user"},
		{Role: "assistant", Content: "first answer", MsgID: "first-assistant"},
	})
	if err != nil {
		t.Fatalf("commit first turn: %v", err)
	}
	if err := store.Checkpoint("first turn"); err != nil {
		t.Fatalf("checkpoint first turn: %v", err)
	}
	if _, err := store.Commit([]core.Message{
		{Role: "user", Content: "second turn", MsgID: "second-user"},
		{Role: "assistant", Content: "second answer", MsgID: "second-assistant"},
	}); err != nil {
		t.Fatalf("commit second turn: %v", err)
	}

	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	s := NewSession(SessionDeps{Config: cfg, Store: store})
	if err := store.SetHead(first[1].MsgID); err != nil {
		t.Fatalf("rewind session: %v", err)
	}
	if err := s.ReloadFromStore(); err != nil {
		t.Fatalf("reload after rewind: %v", err)
	}
	view := s.Conversation()
	if len(view) != 2 || view[0].Content != "first turn" || view[1].Content != "first answer" {
		t.Fatalf("conversation after rewind = %+v, want first turn only", view)
	}
}
