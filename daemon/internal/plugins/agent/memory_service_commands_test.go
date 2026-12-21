package service

import (
	"bytes"
	"context"
	"strings"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestServiceMemoryAndTaskCommandsShareOwnerScopedItems(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Dir = t.TempDir()
	profile := &testMemoryProfile{
		owner:   memory.OwnerID("owner_0123456789abcdef0123456789abcdef"),
		dataDir: cfg.Memory.Dir,
	}
	plugin := NewPluginWithMemoryProfile(cfg, runtimeconfig.Paths{}, profile)
	if err := plugin.openServiceMemory(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.memoryStore.Close() })

	var output bytes.Buffer
	ctx := &model.Context{
		Ctx:             context.Background(),
		FrontendContext: model.FrontendContext{Writer: func(text string) { output.WriteString(text) }},
	}
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "memory-command"}
	ctx.Args = []string{"add", "remember through service"}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatal(err)
	}
	items, err := plugin.memoryService.List(ctx.Ctx, actor, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 5,
	})
	if err != nil || len(items) != 1 {
		t.Fatalf("service list after add = %+v, %v", items, err)
	}

	ctx.Args = []string{"forget", string(items[0].ID)}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatal(err)
	}
	items, err = plugin.memoryService.List(ctx.Ctx, actor, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 5,
	})
	if err != nil || len(items) != 0 {
		t.Fatalf("service list after forget = %+v, %v", items, err)
	}

	ctx.Args = []string{"start", "service task"}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatal(err)
	}
	ctx.Args = []string{"list"}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "service task") {
		t.Fatalf("task list output = %q", output.String())
	}
	ctx.Args = []string{"end"}
	if err := plugin.handleTaskLocked(ctx); err != nil {
		t.Fatal(err)
	}
	items, err = plugin.memoryService.List(ctx.Ctx, actor, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryTask}, Limit: 5,
	})
	if err != nil || len(items) != 0 {
		t.Fatalf("service task list after end = %+v, %v", items, err)
	}
}

type checkpointRequestWorker struct {
	queued chan memory.JobTriggerInput
}

func (*checkpointRequestWorker) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (w *checkpointRequestWorker) RequestMemoryJob(_ context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	w.queued <- input
	return memory.Job{ID: "extract-checkpoint", Kind: memory.JobExtract, Status: memory.JobQueued}, nil
}

func (*checkpointRequestWorker) RetryMemoryJob(context.Context, string) (memory.Job, error) {
	return memory.Job{}, memory.ErrUnavailable
}

func TestQueueServiceCheckpointRequiresWorkerAndSession(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Memory.Enabled = true
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Service.Automatic = true
	cfg.Memory.Dir = t.TempDir()
	profile := &testMemoryProfile{
		owner:   memory.OwnerID("owner_0123456789abcdef0123456789abcdef"),
		dataDir: cfg.Memory.Dir,
	}
	plugin := NewPluginWithMemoryProfile(cfg, runtimeconfig.Paths{}, profile)
	if err := plugin.openServiceMemory(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.memoryStore.Close() })

	if err := plugin.queueServiceCheckpoint(context.Background(), ""); err == nil {
		t.Fatal("empty session was admitted")
	}
	if err := plugin.queueServiceCheckpoint(context.Background(), "session-1"); err == nil {
		t.Fatal("checkpoint was admitted without a worker")
	}

	worker := &checkpointRequestWorker{queued: make(chan memory.JobTriggerInput, 1)}
	plugin.memoryWorker = newMemoryWorkerLifecycle(true, worker)
	if err := plugin.memoryWorker.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.memoryWorker.Stop() })
	if err := plugin.queueServiceCheckpoint(context.Background(), "session-1"); err != nil {
		t.Fatalf("queue service checkpoint: %v", err)
	}
	select {
	case input := <-worker.queued:
		if input != (memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: "session-1"}) {
			t.Fatalf("queued trigger = %+v", input)
		}
	default:
		t.Fatal("durable service checkpoint was not requested")
	}
}

func TestMemoryCommandUsesConfiguredServiceBackend(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Dir = t.TempDir()
	profile := &testMemoryProfile{
		owner:   memory.OwnerID("owner_0123456789abcdef0123456789abcdef"),
		dataDir: cfg.Memory.Dir,
	}
	plugin := NewPluginWithMemoryProfile(cfg, runtimeconfig.Paths{}, profile)
	if err := plugin.openServiceMemory(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plugin.memoryStore.Close() })

	var output bytes.Buffer
	ctx := &model.Context{
		Ctx:             context.Background(),
		Args:            []string{"add", "remember through service"},
		FrontendContext: model.FrontendContext{Writer: func(text string) { output.WriteString(text) }},
	}
	if err := plugin.handleMemory(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "✔ added") {
		t.Fatalf("memory command output = %q", output.String())
	}
	if plugin.memory != nil {
		t.Fatal("service mode unexpectedly opened the legacy client")
	}
}
