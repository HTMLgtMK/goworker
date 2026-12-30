package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/extractor"
	"github.com/tinguo/goworker/ai-memory/scheduler"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	sessionstore "github.com/tinguo/goworker/ai-runtime/session"
)

type memorySchedulerEvidenceReader struct {
	repository *sessionstore.Repository
	reader     *sessionstore.EvidenceReader
	owner      memory.OwnerID
	idleAfter  time.Duration
	automatic  func() bool
}

func newMemorySchedulerEvidenceReader(repository *sessionstore.Repository, owner memory.OwnerID, idleAfter time.Duration, automatic func() bool) *memorySchedulerEvidenceReader {
	return &memorySchedulerEvidenceReader{
		repository: repository,
		reader:     sessionstore.NewEvidenceReader(repository),
		owner:      owner,
		idleAfter:  idleAfter,
		automatic:  automatic,
	}
}

func (r *memorySchedulerEvidenceReader) snapshotForSession(ctx context.Context, sessionID string) (scheduler.Snapshot, error) {
	if sessionID == "" {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: session ID is required: %w", memory.ErrInvalid)
	}
	metadata, err := r.repository.List(ctx)
	if err != nil {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: list sessions for explicit job: %w", err)
	}
	found := false
	for _, session := range metadata {
		if session.SessionID == sessionID {
			found = true
			break
		}
	}
	if !found {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: session is unavailable: %w", memory.ErrNotFound)
	}
	store, err := r.repository.Open(sessionID)
	if err != nil {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: open explicit session evidence: %w", err)
	}
	incarnation, err := store.EvidenceIncarnation()
	if err != nil {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: read explicit evidence incarnation: %w", err)
	}
	evidence, err := r.reader.Read(ctx, sessionstore.EvidenceRequest{
		OwnerID: string(r.owner), SessionID: sessionID, IncarnationID: incarnation, Limit: 128,
	})
	if err != nil {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: read explicit eligible evidence: %w", err)
	}
	if len(evidence.Originals) == 0 {
		return scheduler.Snapshot{}, fmt.Errorf("memory worker: session has no eligible evidence: %w", memory.ErrNotFound)
	}
	refs := make([]scheduler.EvidenceRef, 0, len(evidence.Originals))
	for _, original := range evidence.Originals {
		refs = append(refs, scheduler.EvidenceRef{MessageID: original.Ref.MessageID, HeadOffset: original.Ref.HeadOffset})
	}
	return scheduler.Snapshot{
		SessionID: sessionID, Incarnation: incarnation, BranchID: sessionID + ":" + incarnation,
		HeadOffset: evidence.CapturedHeadOffset, Trigger: "explicit", Refs: refs,
	}, nil
}

func (r *memorySchedulerEvidenceReader) ListEligible(ctx context.Context) ([]scheduler.Snapshot, error) {
	metadata, err := r.repository.List(ctx)
	if err != nil {
		return nil, err
	}
	if !r.automatic() {
		return nil, nil
	}

	snapshots := make([]scheduler.Snapshot, 0, len(metadata))
	for _, session := range metadata {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		store, err := r.repository.Open(session.SessionID)
		if err != nil {
			slog.Warn("memory scheduler: open session evidence", "session", session.SessionID, "err", err)
			continue
		}
		incarnation, err := store.EvidenceIncarnation()
		if err != nil {
			slog.Warn("memory scheduler: read evidence incarnation", "session", session.SessionID, "err", err)
			continue
		}
		evidence, err := r.reader.Read(ctx, sessionstore.EvidenceRequest{
			OwnerID: string(r.owner), SessionID: session.SessionID, IncarnationID: incarnation, Limit: 128,
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			slog.Warn("memory scheduler: read eligible evidence", "session", session.SessionID, "err", err)
			continue
		}
		if len(evidence.Originals) == 0 {
			continue
		}
		refs := make([]scheduler.EvidenceRef, 0, len(evidence.Originals))
		for _, original := range evidence.Originals {
			refs = append(refs, scheduler.EvidenceRef{
				MessageID: original.Ref.MessageID, HeadOffset: original.Ref.HeadOffset,
			})
		}
		idle := r.idleAfter > 0 && !session.UpdatedAt.IsZero() && time.Since(session.UpdatedAt) >= r.idleAfter
		snapshots = append(snapshots, scheduler.Snapshot{
			SessionID: session.SessionID, Incarnation: incarnation,
			BranchID:   session.SessionID + ":" + incarnation,
			HeadOffset: evidence.CapturedHeadOffset, Idle: idle, Refs: refs,
		})
	}
	return snapshots, nil
}

type memorySchedulerExtractor struct {
	reader   *sessionstore.EvidenceReader
	store    *sqlite.Store
	pipeline *extractor.Service
	timeout  time.Duration
}

func (a *memorySchedulerExtractor) Extract(ctx context.Context, batch scheduler.Batch) (scheduler.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	snapshot, err := a.reader.Read(ctx, sessionstore.EvidenceRequest{
		OwnerID: string(a.store.OwnerID()), SessionID: batch.SessionID,
		IncarnationID: batch.Incarnation, Limit: 128,
	})
	if err != nil {
		return scheduler.Result{}, err
	}
	selected := make(map[scheduler.EvidenceRef]struct{}, len(batch.Evidence))
	for _, ref := range batch.Evidence {
		selected[ref] = struct{}{}
	}
	statements := make([]extractor.UserStatement, 0, len(batch.Evidence))
	for _, original := range snapshot.Originals {
		ref := scheduler.EvidenceRef{MessageID: original.Ref.MessageID, HeadOffset: original.Ref.HeadOffset}
		if _, ok := selected[ref]; !ok {
			continue
		}
		statements = append(statements, extractor.UserStatement{
			Alias: "evidence-" + original.Ref.MessageID, Role: original.Message.Role,
			Trusted: true, Text: original.Message.Content,
		})
	}
	result, err := a.pipeline.Extract(ctx, extractor.EvidenceBatch{
		MaxOutputTokens: batch.BudgetTokens, Statements: statements,
	})
	if err != nil {
		return scheduler.Result{}, err
	}
	candidates := make([]sqlite.Candidate, 0, len(result.Assertions))
	for i, assertion := range result.Assertions {
		payload, err := json.Marshal(assertion)
		if err != nil {
			return scheduler.Result{}, fmt.Errorf("memory scheduler: encode candidate: %w", err)
		}
		candidates = append(candidates, sqlite.Candidate{
			ID: fmt.Sprintf("%s-candidate-%d", batch.ID, i+1), Payload: payload,
		})
	}
	return scheduler.Result{Candidates: candidates}, nil
}

type scheduledMemoryWorker struct {
	scheduler *scheduler.Scheduler
	evidence  *memorySchedulerEvidenceReader
	store     *sqlite.Store
	signals   <-chan memory.EvidenceSignal
	wake      chan struct{}
	automatic func() bool
	interval  time.Duration
}

func (w *scheduledMemoryWorker) RequestMemoryJob(ctx context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	if !w.automatic() {
		return memory.Job{}, memory.ErrUnavailable
	}
	if input.Kind != memory.JobExtract || input.BatchID != "" {
		return memory.Job{}, memory.ErrUnavailable
	}
	snapshot, err := w.evidence.snapshotForSession(ctx, input.SessionID)
	if err != nil {
		return memory.Job{}, err
	}
	jobID, err := w.scheduler.QueueExtraction(ctx, snapshot)
	if err != nil {
		return memory.Job{}, err
	}
	job, err := w.store.GetJob(ctx, jobID)
	if err != nil {
		return memory.Job{}, fmt.Errorf("memory worker: read persisted extraction job: %w", err)
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return job, nil
}

func (w *scheduledMemoryWorker) RetryMemoryJob(ctx context.Context, jobID string) (memory.Job, error) {
	if !w.automatic() {
		return memory.Job{}, memory.ErrUnavailable
	}
	job, err := w.store.RetryJob(ctx, jobID)
	if err != nil {
		return memory.Job{}, err
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return job, nil
}

func (w *scheduledMemoryWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	if w.automatic() {
		w.runOnce(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case signal := <-w.signals:
			if signal.SessionID != "" && w.automatic() {
				w.runOnce(ctx)
			}
		case <-w.wake:
			if w.automatic() {
				w.runOnce(ctx)
			}
		case <-ticker.C:
			if w.automatic() {
				w.runOnce(ctx)
			}
		}
	}
}

func (w *scheduledMemoryWorker) runOnce(ctx context.Context) {
	if err := w.scheduler.RunOnce(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("memory scheduler: run failed", "err", err)
	}
}

func (p *AgentPlugin) initializeMemoryWorker() error {
	if p.memoryService == nil {
		return nil
	}
	if p.repo == nil {
		if p.memoryAutomaticMode() {
			return fmt.Errorf("memory worker: automatic mode requires session persistence")
		}
		return nil
	}
	cfg := p.cfg
	if p.hub != nil && p.hub.ConfigSnapshot != nil {
		if current := p.hub.ConfigSnapshot(); current != nil {
			cfg = current
		}
	}
	if cfg == nil {
		return fmt.Errorf("memory worker: runtime configuration is required")
	}
	providerConfig := *cfg
	providerConfig.LLM = cfg.LLM.Clone()
	if cfg.Memory.Service.Automatic {
		providerConfig.LLM.Current = runtimeconfig.CurrentConfig{
			Provider: cfg.Memory.Service.ProviderName,
			Model:    cfg.Memory.Service.Model,
		}
	}
	if _, _, err := providerConfig.LLM.ResolveCurrent(); err != nil {
		return fmt.Errorf("memory worker: resolve provider: %w", err)
	}
	provider, err := p.providerFactory(&providerConfig)
	if err != nil {
		return fmt.Errorf("memory worker: create provider: %w", err)
	}
	worker, err := newScheduledMemoryWorker(&providerConfig, p.memoryStore, p.repo, provider, p.memoryEvidenceSignalQueue, p.memoryAutomaticMode)
	if err != nil {
		return err
	}
	p.memoryWorker = newMemoryWorkerLifecycle(true, worker)
	return nil
}

func (p *AgentPlugin) RequestMemoryJob(ctx context.Context, input memory.JobTriggerInput) (memory.Job, error) {
	if !p.memoryAutomaticMode() || p.memoryWorker == nil {
		return memory.Job{}, memory.ErrUnavailable
	}
	return p.memoryWorker.RequestMemoryJob(ctx, input)
}

func (p *AgentPlugin) RetryMemoryJob(ctx context.Context, jobID string) (memory.Job, error) {
	if !p.memoryAutomaticMode() || p.memoryWorker == nil {
		return memory.Job{}, memory.ErrUnavailable
	}
	return p.memoryWorker.RetryMemoryJob(ctx, jobID)
}

func (p *AgentPlugin) queueServiceCheckpoint(ctx context.Context, sessionID string) error {
	if p.memoryService == nil {
		return nil
	}
	if sessionID == "" {
		return fmt.Errorf("service-backed checkpoint requires a session")
	}
	_, err := p.memoryService.RequestJob(ctx, memory.Actor{Kind: memory.ActorHost, ID: "service-checkpoint"}, memory.JobTriggerInput{
		Kind: memory.JobExtract, SessionID: sessionID,
	})
	if err != nil {
		return fmt.Errorf("service-backed checkpoint admission failed: %w", err)
	}
	return nil
}

func (p *AgentPlugin) requestMemoryCheckpoint(ctx context.Context, sessionID string) (memory.Job, error) {
	if p.memoryService == nil {
		return memory.Job{}, memory.ErrUnavailable
	}
	return p.memoryService.RequestJob(ctx, memory.Actor{Kind: memory.ActorHost, ID: "service-checkpoint"}, memory.JobTriggerInput{
		Kind: memory.JobExtract, SessionID: sessionID,
	})
}

func newScheduledMemoryWorker(cfg *runtimeconfig.Config, store *sqlite.Store, repository *sessionstore.Repository, provider core.Provider, signals <-chan memory.EvidenceSignal, automatic func() bool) (*scheduledMemoryWorker, error) {
	if cfg == nil || store == nil || repository == nil || provider == nil {
		return nil, fmt.Errorf("memory worker: configuration, store, repository and provider are required")
	}
	idleAfter := time.Duration(cfg.Memory.Service.IdleSeconds) * time.Second
	evidence := newMemorySchedulerEvidenceReader(repository, store.OwnerID(), idleAfter, automatic)
	pipeline := extractor.New(memoryModelProvider{provider: provider})
	adapter := &memorySchedulerExtractor{
		reader: evidence.reader, store: store, pipeline: pipeline,
		timeout: time.Duration(cfg.Memory.Service.JobTimeoutSeconds) * time.Second,
	}
	worker := &scheduledMemoryWorker{
		evidence: evidence, store: store, signals: signals, wake: make(chan struct{}, 1),
		automatic: automatic, interval: time.Minute,
	}
	worker.scheduler = scheduler.New(store, evidence, adapter, scheduler.Config{
		IdleAfter: idleAfter, MinEvidence: 1, DailyTokenQuota: cfg.Memory.Service.DailyTokens,
		MaxAttempts: cfg.Memory.Service.MaxAttempts, MaxJobsPerRun: 16,
		MaxTokensPerJob: cfg.Memory.Service.ExtractTokens, ReconcileInterval: time.Minute,
	})
	return worker, nil
}
