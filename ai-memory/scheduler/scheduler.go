package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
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

type ConsolidationRunner interface {
	RunConsolidation(context.Context, sqlite.ConsolidationJob) error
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
	QueueExtraction(context.Context, sqlite.ExtractionQueue) error
	ReserveExtraction(context.Context, sqlite.ExtractionReservation, time.Time) error
	CompleteExtraction(context.Context, sqlite.ExtractionCompletion) error
	ExtractionProgress(context.Context, string, string) (sqlite.ExtractionProgress, error)
	FilterRevokedEvidence(context.Context, string, string, []sqlite.EvidenceRef) ([]sqlite.EvidenceRef, error)
	FailExtraction(context.Context, string, string, int, time.Time, time.Time) error
	RecoverableExtractions(context.Context, time.Time) ([]sqlite.ExtractionJob, error)
	RecoverableConsolidations(context.Context, time.Time) ([]sqlite.ConsolidationJob, error)
	StartConsolidation(context.Context, string, int, int, int, time.Time) (int, error)
	PrepareConsolidation(context.Context, string, int, time.Time) (bool, error)
	FailConsolidation(context.Context, string, string, int, time.Time, time.Time) error
}

type Scheduler struct {
	store        extractionStore
	reader       EvidenceReader
	extractor    Extractor
	consolidator ConsolidationRunner
	config       Config
	runMu        chan struct{}
	hints        chan struct{}
}

func New(store *sqlite.Store, reader EvidenceReader, extractor Extractor, config Config, consolidators ...ConsolidationRunner) *Scheduler {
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
		consolidator: firstConsolidator(consolidators),
		runMu:        make(chan struct{}, 1), hints: make(chan struct{}, 1),
	}
}

func firstConsolidator(consolidators []ConsolidationRunner) ConsolidationRunner {
	if len(consolidators) == 0 {
		return nil
	}
	return consolidators[0]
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

func (s *Scheduler) QueueExtraction(ctx context.Context, snapshot Snapshot) (string, error) {
	if snapshot.SessionID == "" || snapshot.Incarnation == "" || snapshot.BranchID == "" || snapshot.HeadOffset < 0 {
		return "", fmt.Errorf("scheduler: invalid extraction snapshot: %w", memory.ErrInvalid)
	}
	if len(snapshot.Refs) == 0 {
		return "", fmt.Errorf("scheduler: session has no eligible evidence: %w", memory.ErrNotFound)
	}
	generation, err := s.store.MarkDirty(ctx, snapshot.SessionID, snapshot.Incarnation, snapshot.BranchID, snapshot.HeadOffset, "explicit")
	if err != nil {
		return "", fmt.Errorf("scheduler: mark explicit extraction dirty: %w", err)
	}
	progress, err := s.store.ExtractionProgress(ctx, snapshot.SessionID, snapshot.Incarnation)
	if err != nil {
		return "", fmt.Errorf("scheduler: read explicit extraction progress: %w", err)
	}
	remaining := unacknowledged(snapshot.Refs, progress.Acknowledged)
	remaining, err = s.store.FilterRevokedEvidence(ctx, snapshot.SessionID, snapshot.Incarnation, remaining)
	if err != nil {
		return "", fmt.Errorf("scheduler: filter explicit extraction evidence: %w", err)
	}
	if len(remaining) == 0 {
		return "", fmt.Errorf("scheduler: no unacknowledged evidence: %w", memory.ErrNotFound)
	}
	jobID := extractionJobID(snapshot.SessionID, snapshot.Incarnation, generation)
	if err := s.store.QueueExtraction(ctx, sqlite.ExtractionQueue{
		JobID: jobID, SessionID: snapshot.SessionID, Incarnation: snapshot.Incarnation,
		Generation: generation, Evidence: remaining, MaxAttempts: s.config.MaxAttempts, MaxQueued: 64,
	}); err != nil {
		if errors.Is(err, sqlite.ErrExtractionQueueFull) {
			return "", memory.ErrQueueFull
		}
		return "", fmt.Errorf("scheduler: persist explicit extraction: %w", err)
	}
	s.Notify()
	return jobID, nil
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
	consolidationJobs, err := s.store.RecoverableConsolidations(ctx, now)
	if err != nil {
		return fmt.Errorf("scheduler: recover consolidation jobs: %w", err)
	}
	admitted := 0
	if s.consolidator != nil && s.config.DailyTokenQuota > 0 && s.config.MaxTokensPerJob >= s.config.MaxAttempts {
		attemptBudget := s.config.MaxTokensPerJob / s.config.MaxAttempts
		quotaBudget := s.config.DailyTokenQuota / s.config.MaxAttempts
		if attemptBudget > quotaBudget {
			attemptBudget = quotaBudget
		}
		if attemptBudget < 1 {
			attemptBudget = 1
		}
		for _, job := range consolidationJobs {
			if admitted >= s.config.MaxJobsPerRun {
				break
			}
			attempt, err := s.store.StartConsolidation(ctx, job.JobID, s.config.MaxAttempts, s.config.DailyTokenQuota, attemptBudget, now)
			if errors.Is(err, sqlite.ErrDailyQuotaExceeded) || errors.Is(err, sqlite.ErrRetryNotDue) {
				continue
			}
			if err != nil {
				return fmt.Errorf("scheduler: start consolidation: %w", err)
			}
			job.Attempts = attempt
			job.BudgetTokens = attemptBudget
			ready, err := s.store.PrepareConsolidation(ctx, job.JobID, attempt, now)
			if err != nil {
				return fmt.Errorf("scheduler: prepare consolidation: %w", err)
			}
			if !ready {
				admitted++
				continue
			}
			if err := s.consolidator.RunConsolidation(ctx, job); err != nil {
				persistCtx := context.WithoutCancel(ctx)
				failErr := s.store.FailConsolidation(persistCtx, job.JobID, "provider_error", s.config.MaxAttempts, now, now.Add(s.retryDelay(attempt)))
				if failErr != nil {
					return errors.Join(fmt.Errorf("scheduler: consolidate candidates: %w", err), fmt.Errorf("scheduler: record consolidation failure: %w", failErr))
				}
				return fmt.Errorf("scheduler: consolidate candidates: %w", err)
			}
			admitted++
		}
	}
	snapshots, err := s.reader.ListEligible(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: list eligible evidence: %w", err)
	}
	for _, snapshot := range snapshots {
		if len(snapshot.Refs) == 0 || !s.eligible(snapshot) {
			continue
		}
		if _, err := s.store.MarkDirty(ctx, snapshot.SessionID, snapshot.Incarnation, snapshot.BranchID, snapshot.HeadOffset, snapshot.Trigger); err != nil {
			return fmt.Errorf("scheduler: mark session dirty: %w", err)
		}
	}
	jobs, err := s.store.RecoverableExtractions(ctx, now)
	if err != nil {
		return fmt.Errorf("scheduler: recover extraction jobs: %w", err)
	}
	recoverable := make(map[string]sqlite.ExtractionJob, len(jobs))
	for _, job := range jobs {
		recoverable[job.JobID] = job
		if admitted >= s.config.MaxJobsPerRun || (job.Status != "queued" && job.Status != "retry_wait") {
			continue
		}
		started, err := s.processQueuedExtraction(ctx, job, now)
		if err != nil {
			return err
		}
		if started {
			admitted++
		}
	}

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
		if progress.ReservedBatchID != "" {
			continue
		}
		remaining := unacknowledged(snapshot.Refs, progress.Acknowledged)
		remaining, err = s.store.FilterRevokedEvidence(ctx, snapshot.SessionID, snapshot.Incarnation, remaining)
		if err != nil {
			return fmt.Errorf("scheduler: filter revoked evidence: %w", err)
		}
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
			if errors.Is(err, sqlite.ErrDailyQuotaExceeded) || errors.Is(err, sqlite.ErrRetryNotDue) || errors.Is(err, sqlite.ErrEvidenceRevoked) {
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

func (s *Scheduler) processQueuedExtraction(ctx context.Context, job sqlite.ExtractionJob, now time.Time) (bool, error) {
	attemptLimit := job.MaxAttempts
	if attemptLimit < 1 {
		attemptLimit = s.config.MaxAttempts
	}
	if job.Attempts >= attemptLimit || s.config.DailyTokenQuota <= 0 || s.config.MaxTokensPerJob < attemptLimit {
		return false, nil
	}
	budgetTokens := s.config.MaxTokensPerJob / attemptLimit
	quotaAttemptBudget := s.config.DailyTokenQuota / attemptLimit
	if budgetTokens > quotaAttemptBudget {
		budgetTokens = quotaAttemptBudget
	}
	if budgetTokens < 1 {
		budgetTokens = 1
	}
	if err := s.store.ReserveExtraction(ctx, sqlite.ExtractionReservation{
		JobID: job.JobID, SessionID: job.SessionID, Incarnation: job.Incarnation,
		Generation: job.Generation, Evidence: job.Evidence, MaxAttempts: attemptLimit,
		DailyQuota: s.config.DailyTokenQuota, BudgetTokens: budgetTokens,
	}, now); err != nil {
		if errors.Is(err, sqlite.ErrDailyQuotaExceeded) || errors.Is(err, sqlite.ErrRetryNotDue) || errors.Is(err, sqlite.ErrEvidenceRevoked) || errors.Is(err, memory.ErrConflict) {
			return false, nil
		}
		return false, fmt.Errorf("scheduler: reserve queued extraction: %w", err)
	}
	attemptNo := job.Attempts + 1
	batch := Batch{ID: job.JobID, SessionID: job.SessionID, Incarnation: job.Incarnation,
		Generation: job.Generation, BudgetTokens: budgetTokens, Evidence: job.Evidence}
	result, err := s.extractor.Extract(ctx, batch)
	if err != nil {
		persistErr := s.failExtraction(context.WithoutCancel(ctx), job.JobID, "provider_error", attemptNo, attemptLimit)
		if persistErr != nil {
			return true, errors.Join(fmt.Errorf("scheduler: extract queued evidence: %w", err), fmt.Errorf("scheduler: record queued extraction failure: %w", persistErr))
		}
		return true, fmt.Errorf("scheduler: extract queued evidence: %w", err)
	}
	if err := ctx.Err(); err != nil {
		_ = s.failExtraction(context.WithoutCancel(ctx), job.JobID, "cancelled", attemptNo, attemptLimit)
		return true, err
	}
	if err := s.store.CompleteExtraction(ctx, sqlite.ExtractionCompletion{
		JobID: job.JobID, BatchID: job.JobID + "-batch", ResultValid: true, Candidates: result.Candidates,
	}); err != nil {
		return true, fmt.Errorf("scheduler: complete queued extraction: %w", err)
	}
	return true, nil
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
