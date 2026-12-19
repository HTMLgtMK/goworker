package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

type EvidenceRef = sqlite.EvidenceRef

type Candidate = sqlite.Candidate

type Snapshot struct {
	SessionID   string
	Incarnation string
	BranchID    string
	Generation  int64
	HeadOffset  int64
	Trigger     string
	Idle        bool
	Refs        []EvidenceRef
}

type Batch struct {
	ID           string
	SessionID    string
	Incarnation  string
	Generation   int64
	BudgetTokens int
	Evidence     []EvidenceRef
}

type Result struct {
	Candidates []Candidate
}

type EvidenceReader interface {
	ListEligible(context.Context) ([]Snapshot, error)
}

type Extractor interface {
	Extract(context.Context, Batch) (Result, error)
}

type Config struct {
	IdleAfter         time.Duration
	MinEvidence       int
	DailyTokenQuota   int
	MaxAttempts       int
	MaxJobsPerRun     int
	MaxTokensPerJob   int
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
	ReconcileInterval time.Duration
	Now               func() time.Time
}

type extractionStore interface {
	MarkDirty(context.Context, string, string, string, int64, string) (int64, error)
	ReserveExtraction(context.Context, sqlite.ExtractionReservation, time.Time) error
	CompleteExtraction(context.Context, sqlite.ExtractionCompletion) error
	ExtractionProgress(context.Context, string, string) (sqlite.ExtractionProgress, error)
	FailExtraction(context.Context, string, string, int, time.Time, time.Time) error
	RecoverableExtractions(context.Context, time.Time) ([]sqlite.ExtractionJob, error)
}

type Scheduler struct {
	store     extractionStore
	reader    EvidenceReader
	extractor Extractor
	config    Config
	runMu     chan struct{}
	hints     chan struct{}
}

func New(store *sqlite.Store, reader EvidenceReader, extractor Extractor, config Config) *Scheduler {
	if config.MinEvidence < 1 {
		config.MinEvidence = 1
	}
	if config.MaxAttempts < 1 {
		config.MaxAttempts = 3
	}
	if config.MaxJobsPerRun < 1 {
		config.MaxJobsPerRun = 1
	}
	if config.MaxTokensPerJob < 1 {
		config.MaxTokensPerJob = 8000
	}
	if config.RetryBaseDelay <= 0 {
		config.RetryBaseDelay = time.Second
	}
	if config.RetryMaxDelay <= 0 {
		config.RetryMaxDelay = time.Minute
	}
	if config.RetryMaxDelay < config.RetryBaseDelay {
		config.RetryMaxDelay = config.RetryBaseDelay
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.ReconcileInterval <= 0 {
		config.ReconcileInterval = time.Minute
	}
	return &Scheduler{
		store: store, reader: reader, extractor: extractor, config: config,
		runMu: make(chan struct{}, 1), hints: make(chan struct{}, 1),
	}
}

func (s *Scheduler) Notify() {
	select {
	case s.hints <- struct{}{}:
	default:
	}
}

func (s *Scheduler) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.config.ReconcileInterval)
	defer ticker.Stop()
	for {
		if err := s.RunOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("memory scheduler reconciliation failed")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-s.hints:
		}
	}
}

func (s *Scheduler) RunOnce(ctx context.Context) error {
	select {
	case s.runMu <- struct{}{}:
		defer func() { <-s.runMu }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := s.config.Now().UTC()
	snapshots, err := s.reader.ListEligible(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: list eligible evidence: %w", err)
	}
	jobs, err := s.store.RecoverableExtractions(ctx, now)
	if err != nil {
		return fmt.Errorf("scheduler: recover extraction jobs: %w", err)
	}
	recoverable := make(map[string]sqlite.ExtractionJob, len(jobs))
	for _, job := range jobs {
		recoverable[job.JobID] = job
	}

	admitted := 0
	for _, snapshot := range snapshots {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(snapshot.Refs) == 0 || !s.eligible(snapshot) {
			continue
		}
		generation, err := s.store.MarkDirty(ctx, snapshot.SessionID, snapshot.Incarnation, snapshot.BranchID, snapshot.HeadOffset, snapshot.Trigger)
		if err != nil {
			return fmt.Errorf("scheduler: mark session dirty: %w", err)
		}
		progress, err := s.store.ExtractionProgress(ctx, snapshot.SessionID, snapshot.Incarnation)
		if err != nil {
			return fmt.Errorf("scheduler: read extraction progress: %w", err)
		}
		remaining := unacknowledged(snapshot.Refs, progress.Acknowledged)
		if len(remaining) == 0 {
			continue
		}
		jobID := extractionJobID(snapshot.SessionID, snapshot.Incarnation, generation)
		attemptLimit := s.config.MaxAttempts
		attemptNo := 1
		if job, ok := recoverable[jobID]; ok {
			attemptLimit = job.MaxAttempts
			if attemptLimit < 1 {
				attemptLimit = s.config.MaxAttempts
			}
			if job.Status == "failed" || job.Attempts >= attemptLimit {
				continue
			}
			attemptNo = job.Attempts + 1
		}
		if admitted >= s.config.MaxJobsPerRun || s.config.DailyTokenQuota <= 0 || s.config.MaxTokensPerJob < attemptLimit {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		budgetTokens := s.config.MaxTokensPerJob / attemptLimit
		quotaAttemptBudget := s.config.DailyTokenQuota / attemptLimit
		if budgetTokens > quotaAttemptBudget {
			budgetTokens = quotaAttemptBudget
		}
		if budgetTokens < 1 {
			budgetTokens = 1
		}
		reservation := sqlite.ExtractionReservation{
			JobID: jobID, SessionID: snapshot.SessionID, Incarnation: snapshot.Incarnation,
			Generation: generation, Evidence: remaining, MaxAttempts: attemptLimit,
			DailyQuota: s.config.DailyTokenQuota, BudgetTokens: budgetTokens,
		}
		if err := s.store.ReserveExtraction(ctx, reservation, now); err != nil {
			if errors.Is(err, sqlite.ErrDailyQuotaExceeded) || errors.Is(err, sqlite.ErrRetryNotDue) {
				continue
			}
			return fmt.Errorf("scheduler: reserve extraction: %w", err)
		}
		batch := Batch{ID: jobID, SessionID: snapshot.SessionID, Incarnation: snapshot.Incarnation,
			Generation: generation, BudgetTokens: budgetTokens, Evidence: remaining}
		result, extractErr := s.extractor.Extract(ctx, batch)
		if extractErr != nil {
			persistCtx := context.WithoutCancel(ctx)
			failErr := s.failExtraction(persistCtx, jobID, "provider_error", attemptNo, attemptLimit)
			if failErr != nil {
				return errors.Join(fmt.Errorf("scheduler: extract evidence: %w", extractErr), fmt.Errorf("scheduler: record extraction failure: %w", failErr))
			}
			return fmt.Errorf("scheduler: extract evidence: %w", extractErr)
		}
		if err := ctx.Err(); err != nil {
			_ = s.failExtraction(context.WithoutCancel(ctx), jobID, "cancelled", attemptNo, attemptLimit)
			return err
		}
		batchID := jobID + "-batch"
		if err := s.store.CompleteExtraction(ctx, sqlite.ExtractionCompletion{
			JobID: jobID, BatchID: batchID, ResultValid: true, Candidates: result.Candidates,
		}); err != nil {
			return fmt.Errorf("scheduler: complete extraction: %w", err)
		}
		admitted++
	}
	return nil
}

func (s *Scheduler) failExtraction(ctx context.Context, jobID, reason string, attemptNo, attemptLimit int) error {
	now := s.config.Now().UTC()
	retryAt := now.Add(s.retryDelay(attemptNo))
	return s.store.FailExtraction(ctx, jobID, reason, attemptLimit, now, retryAt)
}

func (s *Scheduler) retryDelay(attemptNo int) time.Duration {
	delay := s.config.RetryBaseDelay
	for attempt := 1; attempt < attemptNo && delay < s.config.RetryMaxDelay; attempt++ {
		if delay > s.config.RetryMaxDelay/2 {
			return s.config.RetryMaxDelay
		}
		delay *= 2
	}
	if delay > s.config.RetryMaxDelay {
		return s.config.RetryMaxDelay
	}
	return delay
}

func (s *Scheduler) eligible(snapshot Snapshot) bool {
	if snapshot.Idle || snapshot.Trigger != "" || s.config.IdleAfter <= 0 {
		return true
	}
	return len(snapshot.Refs) >= s.config.MinEvidence
}

func extractionJobID(sessionID, incarnation string, generation int64) string {
	key := fmt.Sprintf("%s\x00%s\x00%d", sessionID, incarnation, generation)
	sum := sha256.Sum256([]byte(key))
	return "extract-" + hex.EncodeToString(sum[:16])
}

func unacknowledged(refs, acknowledged []EvidenceRef) []EvidenceRef {
	acked := make(map[EvidenceRef]struct{}, len(acknowledged))
	for _, ref := range acknowledged {
		acked[ref] = struct{}{}
	}
	remaining := make([]EvidenceRef, 0, len(refs))
	for _, ref := range refs {
		if _, ok := acked[ref]; !ok {
			remaining = append(remaining, ref)
		}
	}
	return remaining
}
