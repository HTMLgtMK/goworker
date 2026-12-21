package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const memoryServiceDatabaseName = "service.sqlite"

type memoryWorkerRunner interface {
	Run(context.Context) error
}

type memoryWorkerLifecycle struct {
	enabled bool
	runner  memoryWorkerRunner

	mu       sync.Mutex
	cancel   context.CancelFunc
	done     chan struct{}
	err      error
	stopped  bool
	requests sync.WaitGroup
}

func newMemoryWorkerLifecycle(enabled bool, runner memoryWorkerRunner) *memoryWorkerLifecycle {
	return &memoryWorkerLifecycle{enabled: enabled, runner: runner}
}

func (l *memoryWorkerLifecycle) Start() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return fmt.Errorf("memory worker: cannot start after stop")
	}
	if !l.enabled {
		return nil
	}
	if l.runner == nil {
		return fmt.Errorf("memory worker: runner is required")
	}
	if l.done != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	l.cancel = cancel
	l.done = make(chan struct{})
	go func() {
		l.err = l.runner.Run(ctx)
		close(l.done)
	}()
	return nil
}

func (l *memoryWorkerLifecycle) RequestMemoryJob(ctx context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	l.mu.Lock()
	requester, ok := l.runner.(interface {
		RequestMemoryJob(context.Context, memory.JobTriggerInput) (memory.Job, error)
	})
	if l.stopped || !l.enabled || l.done == nil || !ok {
		l.mu.Unlock()
		return memory.Job{}, memory.ErrUnavailable
	}
	select {
	case <-l.done:
		l.mu.Unlock()
		return memory.Job{}, memory.ErrUnavailable
	default:
	}
	l.requests.Add(1)
	l.mu.Unlock()
	defer l.requests.Done()
	return requester.RequestMemoryJob(ctx, input)
}

func (l *memoryWorkerLifecycle) RetryMemoryJob(ctx context.Context, jobID string) (memory.Job, error) {
	l.mu.Lock()
	requester, ok := l.runner.(interface {
		RetryMemoryJob(context.Context, string) (memory.Job, error)
	})
	if l.stopped || !l.enabled || l.done == nil || !ok {
		l.mu.Unlock()
		return memory.Job{}, memory.ErrUnavailable
	}
	select {
	case <-l.done:
		l.mu.Unlock()
		return memory.Job{}, memory.ErrUnavailable
	default:
	}
	l.requests.Add(1)
	l.mu.Unlock()
	defer l.requests.Done()
	return requester.RetryMemoryJob(ctx, jobID)
}

func (l *memoryWorkerLifecycle) Stop() error {
	l.mu.Lock()
	l.stopped = true
	cancel, done := l.cancel, l.done
	l.mu.Unlock()
	l.requests.Wait()
	if done == nil {
		return nil
	}
	cancel()
	<-done
	l.mu.Lock()
	err := l.err
	l.mu.Unlock()
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func (p *AgentPlugin) initMemoryBackend() error {
	if !p.cfg.Memory.Enabled {
		return nil
	}
	if p.memoryProfile == nil {
		if p.cfg.Memory.Backend == runtimeconfig.MemoryBackendService {
			return fmt.Errorf("agent: service memory requires an app-owned profile")
		}
		return p.openLegacyMemory()
	}

	backend, err := p.memoryProfile.ResolveBackend(p.cfg.Memory.Backend)
	if err != nil {
		return err
	}
	if backend == runtimeconfig.MemoryBackendLegacy {
		return p.openLegacyMemory()
	}
	return p.openServiceMemory()
}

func (p *AgentPlugin) openLegacyMemory() error {
	client, err := memory.NewClient(p.cfg.Memory.Dir, p.cfg.Memory.TaskKeep)
	if err != nil {
		slog.Warn("memory store init failed, memory disabled", "err", err)
		return nil
	}
	p.memory = client
	return nil
}

func (p *AgentPlugin) openServiceMemory() error {
	if p.memoryProfile == nil {
		return fmt.Errorf("agent: service memory requires an app-owned profile")
	}
	owner := p.memoryProfile.OwnerID()
	if err := owner.Validate(); err != nil {
		return fmt.Errorf("agent: invalid memory profile owner: %w", err)
	}
	dataDomain, cutover := p.memoryProfile.CutoverDomain()
	if cutover && dataDomain != runtimeconfig.MemoryBackendService {
		return fmt.Errorf("agent: unsupported memory cutover data domain %q", dataDomain)
	}
	databasePath := filepath.Join(p.memoryProfile.DataDir(), memoryServiceDatabaseName)
	var store *sqlite.Store
	var err error
	if cutover {
		store, err = sqlite.OpenExisting(databasePath, owner)
	} else {
		store, err = sqlite.Open(databasePath, owner)
	}
	if err != nil {
		return fmt.Errorf("agent: open service memory store: %w", err)
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			_ = store.Close()
		}
	}()
	if !cutover {
		if _, err := store.ImportLegacy(context.Background(), p.cfg.Memory.Dir); err != nil {
			return fmt.Errorf("agent: stage legacy memory snapshot: %w", err)
		}
	}
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		return fmt.Errorf("agent: create memory authority: %w", err)
	}
	memoryService, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher:        retriever.New(owner, store),
		Authority:       authority,
		JobRequester:    p,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		return fmt.Errorf("agent: create memory service: %w", err)
	}
	if p.memoryAuthority.OwnerID() == "" {
		p.memoryEvidenceSignalQueue = make(chan memory.EvidenceSignal, 128)
		p.memoryEvidenceSignals = p.memoryEvidenceSignalQueue
		if err := p.BindMemoryAuthority(authority, p.memoryAutomaticMode, p.memoryEvidenceSignals); err != nil {
			return fmt.Errorf("agent: bind memory authority: %w", err)
		}
	} else if p.memoryAuthority.OwnerID() != owner {
		return fmt.Errorf("agent: memory authority owner does not match profile")
	}
	if !cutover {
		if err := p.memoryProfile.ActivateCutover(runtimeconfig.MemoryBackendService); err != nil {
			return fmt.Errorf("agent: publish memory cutover: %w", err)
		}
	}
	p.memoryStore = store
	p.memoryService = memoryService
	closeOnError = false
	return nil
}

func (p *AgentPlugin) memoryAutomaticMode() bool {
	cfg := p.cfg
	if p.hub != nil && p.hub.ConfigSnapshot != nil {
		if current := p.hub.ConfigSnapshot(); current != nil {
			cfg = current
		}
	}
	return cfg != nil && cfg.Memory.Enabled && cfg.Memory.Backend == runtimeconfig.MemoryBackendService && cfg.Memory.Service.Automatic
}

func (p *AgentPlugin) registerMemoryServiceCapability(h *model.Hub) error {
	if p.memoryService == nil || h == nil || h.RegisterCapability == nil {
		return nil
	}
	return h.RegisterCapability(model.MemoryServiceCapability, model.MemoryServiceCapabilityPort(p.memoryService))
}
