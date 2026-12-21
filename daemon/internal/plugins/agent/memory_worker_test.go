package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/extractor"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	sessionstore "github.com/tinguo/goworker/ai-runtime/session"
)

type memoryWorkerTestProvider struct {
	called chan struct{}
	budget chan int
}

func (*memoryWorkerTestProvider) Name() string  { return "memory-test" }
func (*memoryWorkerTestProvider) Model() string { return "memory-test-model" }
func (p *memoryWorkerTestProvider) Chat(_ context.Context, request *core.ChatRequest) (*core.ChatResponse, error) {
	var input extractor.ProviderRequest
	if err := json.Unmarshal([]byte(request.Messages[1].Content), &input); err != nil {
		return nil, err
	}
	p.budget <- request.MaxTokens
	response, err := json.Marshal(extractor.Result{Assertions: []extractor.Assertion{{
		Kind: "preference", Field: "response_language", Value: "en", AssertionType: "statement",
		SourceAliases: []string{input.Evidence[0].Alias},
	}}})
	if err != nil {
		return nil, err
	}
	p.called <- struct{}{}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Content: string(response)}}}}, nil
}
func (*memoryWorkerTestProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, http.ErrNotSupported
}

func TestWorkerPersistsExtractionTriggerBeforeRunningProvider(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	authority, err := memory.NewAuthority("owner-worker-durable-test")
	if err != nil {
		t.Fatal(err)
	}
	repository, err := sessionstore.OpenRepository(filepath.Join(root, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	persisted, err := repository.Create(ctx, sessionstore.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	incarnation, err := persisted.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	committer, err := sessionstore.NewEvidenceCommitter(persisted, authority)
	if err != nil {
		t.Fatal(err)
	}
	if _, eligible, err := committer.CommitAdmittedInput([]core.Message{{Role: "user", Content: "Remember the response language is English.", MsgID: "durable-input"}}, "durable-input", authority.IssueRunGrant(persisted.SessionID(), incarnation, memory.EvidenceSourceCLI, true)); err != nil || !eligible {
		t.Fatalf("commit evidence eligible=%v err=%v", eligible, err)
	}
	store, err := sqlite.Open(filepath.Join(root, "memory.sqlite"), authority.OwnerID())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	provider := &memoryWorkerTestProvider{called: make(chan struct{}, 1), budget: make(chan int, 1)}
	cfg := runtimeconfig.Default()
	cfg.Memory.Enabled = true
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Service.Automatic = true
	cfg.Memory.Service.ExtractTokens = 200
	cfg.Memory.Service.DailyTokens = 1000
	worker, err := newScheduledMemoryWorker(cfg, store, repository, provider, nil, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	job, err := worker.RequestMemoryJob(ctx, memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: persisted.SessionID()})
	if err != nil {
		t.Fatalf("request durable extraction: %v", err)
	}
	if job.Status != memory.JobQueued || job.ID == "" {
		t.Fatalf("trigger returned non-durable job: %+v", job)
	}
	select {
	case <-provider.called:
		t.Fatal("provider ran before scheduler admission")
	default:
	}
	if err := worker.scheduler.RunOnce(ctx); err != nil {
		t.Fatalf("process durable extraction: %v", err)
	}
	finished, err := store.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("read durable job after scheduler run: %v", err)
	}
	if finished.Status != memory.JobSucceeded || finished.UsageTokens == 0 {
		t.Fatalf("durable job after scheduler run = %+v; want succeeded with charged usage", finished)
	}
}

func TestManualCheckpointDoesNotRunModelWhenAutomaticProcessingIsDisabled(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	owner, err := memory.NewAuthority("owner-worker-test")
	if err != nil {
		t.Fatal(err)
	}
	repository, err := sessionstore.OpenRepository(filepath.Join(root, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	storeForSession, err := repository.Create(ctx, sessionstore.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := storeForSession.SessionID()
	incarnation, err := storeForSession.EvidenceIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	committer, err := sessionstore.NewEvidenceCommitter(storeForSession, owner)
	if err != nil {
		t.Fatal(err)
	}
	inputID := "worker-input"
	if _, eligible, err := committer.CommitAdmittedInput([]core.Message{{
		Role: "user", Content: "Please respond in English.", MsgID: inputID,
	}}, inputID, owner.IssueRunGrant(sessionID, incarnation, memory.EvidenceSourceCLI, true)); err != nil || !eligible {
		t.Fatalf("commit admitted input eligible=%v err=%v", eligible, err)
	}

	memoryStore, err := sqlite.Open(filepath.Join(root, "memory.sqlite"), owner.OwnerID())
	if err != nil {
		t.Fatal(err)
	}
	defer memoryStore.Close()
	provider := &memoryWorkerTestProvider{called: make(chan struct{}, 1), budget: make(chan int, 1)}
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendService
	cfg.Memory.Service.Automatic = false
	cfg.Memory.Service.ExtractTokens = 200
	cfg.Memory.Service.DailyTokens = 1000
	worker, err := newScheduledMemoryWorker(cfg, memoryStore, repository, provider, nil, func() bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	lifecycle := newMemoryWorkerLifecycle(true, worker)
	if err := lifecycle.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lifecycle.Stop() })
	if _, err := lifecycle.RequestMemoryJob(ctx, memory.JobTriggerInput{Kind: memory.JobExtract, SessionID: sessionID}); !errors.Is(err, memory.ErrUnavailable) {
		t.Fatalf("manual job trigger error = %v; want ErrUnavailable", err)
	}
	select {
	case <-provider.called:
		t.Fatal("manual-only worker called the provider")
	default:
	}
	progress, err := memoryStore.ExtractionProgress(ctx, sessionID, incarnation)
	if err != nil {
		t.Fatalf("read extraction progress: %v", err)
	}
	if progress.ReservedBatchID != "" {
		t.Fatalf("manual-only trigger reserved a model job: %+v", progress)
	}
}
