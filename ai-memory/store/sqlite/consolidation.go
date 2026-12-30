package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

var ErrConsolidationReplayMismatch = errors.New("sqlite: consolidation replay does not match committed request")
var errForgottenIdentity = errors.New("sqlite: canonical identity is fenced by forget")

type ConsolidationReason string

type ConsolidationOperation string

const (
	ConsolidationCreate        ConsolidationOperation = "CREATE"
	ConsolidationNoop          ConsolidationOperation = "NOOP"
	ConsolidationMerge         ConsolidationOperation = "MERGE"
	ConsolidationUpdate        ConsolidationOperation = "UPDATE"
	ConsolidationSupersede     ConsolidationOperation = "SUPERSEDE"
	ConsolidationDeferConflict ConsolidationOperation = "DEFER_CONFLICT"
	ConsolidationInvalid       ConsolidationOperation = "INVALID"
)

type ConsolidationDecision struct {
	CandidateID      string
	Operation        ConsolidationOperation
	TargetID         memory.ItemID
	ExpectedRevision memory.Revision
	Input            memory.ManualInput
	ReasonCode       ConsolidationReason
}

type ConsolidationApply struct {
	JobID     string
	Attempt   int
	BatchID   string
	Decisions []ConsolidationDecision
}

type ConsolidationSourceRef struct {
	SessionID   string `json:"session_id"`
	Incarnation string `json:"incarnation"`
	MessageID   string `json:"message_id"`
	HeadOffset  int64  `json:"head_offset"`
}

type ConsolidationSource struct {
	BatchID       string
	Originals     []ConsolidationSourceRef
	ProviderInput []ConsolidationSourceRef
}

type ConsolidationSourceState string

const (
	ConsolidationSourceCurrent ConsolidationSourceState = "current"
	ConsolidationSourceInvalid ConsolidationSourceState = "invalid"
)

type ConsolidationSourceFence func(context.Context, ConsolidationSource, func(ConsolidationSourceState) error) error

type ConsolidationStatus string

const (
	ConsolidationApplied     ConsolidationStatus = "applied"
	ConsolidationInvalidated ConsolidationStatus = "invalidated"
)

type ConsolidationReceipt struct {
	Status       ConsolidationStatus
	Dispositions []string
}

type consolidationJobSnapshot struct {
	BatchID          string `json:"batch_id"`
	ForgetGeneration int64  `json:"forget_generation"`
	MaxAttempts      int    `json:"max_attempts,omitempty"`
}

func newConsolidationJobID(batchID string) string {
	sum := sha256.Sum256([]byte(batchID))
	return "consolidate-" + hex.EncodeToString(sum[:16])
}

type ConsolidationJob struct {
	JobID        string
	BatchID      string
	SessionID    string
	Incarnation  string
	Attempts     int
	BudgetTokens int
	RetryAt      int64
	Status       string
}

type interruptedConsolidation struct {
	jobID       string
	attempts    int
	maxAttempts int
}

func (s *Store) RecoverableConsolidations(ctx context.Context, now time.Time) ([]ConsolidationJob, error) {
	if err := s.writeTx(ctx, func(tx *sql.Tx) error {
		return recoverInterruptedConsolidations(ctx, tx, s.ownerID, now)
	}); err != nil {
		return nil, fmt.Errorf("sqlite: recover consolidation jobs: %w", err)
	}
	jobs, err := listRecoverableConsolidations(ctx, s.db, s.ownerID, now)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list recoverable consolidation jobs: %w", err)
	}
	return jobs, nil
}

func recoverInterruptedConsolidations(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, now time.Time) error {
	jobs, err := listInterruptedConsolidations(ctx, tx, owner)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if err := chargeAttempt(ctx, tx, string(owner), job.jobID, job.attempts, now.UTC().Unix()); err != nil {
			return err
		}
		status := "retry_wait"
		if job.attempts >= job.maxAttempts {
			status = "failed"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = ?, retry_at = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, status, now.UTC().Unix(), now.UTC().Unix(), string(owner), job.jobID); err != nil {
			return err
		}
	}
	return nil
}

func listInterruptedConsolidations(ctx context.Context, queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, owner memory.OwnerID) ([]interruptedConsolidation, error) {
	rows, err := queryer.QueryContext(ctx, `SELECT job_id, attempts, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND kind = 'consolidate' AND status = 'running'`, string(owner))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []interruptedConsolidation
	for rows.Next() {
		var job interruptedConsolidation
		var snapshotJSON []byte
		if err := rows.Scan(&job.jobID, &job.attempts, &snapshotJSON); err != nil {
			return nil, err
		}
		var snapshot consolidationJobSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return nil, fmt.Errorf("sqlite: decode interrupted consolidation snapshot: %w", err)
		}
		job.maxAttempts = snapshot.MaxAttempts
		if job.maxAttempts < 1 {
			job.maxAttempts = 3
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func listRecoverableConsolidations(ctx context.Context, queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, owner memory.OwnerID, now time.Time) ([]ConsolidationJob, error) {
	rows, err := queryer.QueryContext(ctx, `SELECT j.job_id, j.status, j.attempts, j.retry_at, b.batch_id, b.session_id, b.incarnation
		FROM memory_jobs j JOIN memory_candidate_batches b ON b.owner_id = j.owner_id
		WHERE j.owner_id = ? AND j.kind = 'consolidate' AND b.status = 'pending'
		AND (j.status = 'queued' OR (j.status = 'retry_wait' AND j.retry_at <= ?)) ORDER BY j.created_at, j.job_id`, string(owner), now.UTC().Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []ConsolidationJob
	for rows.Next() {
		var job ConsolidationJob
		if err := rows.Scan(&job.JobID, &job.Status, &job.Attempts, &job.RetryAt, &job.BatchID, &job.SessionID, &job.Incarnation); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (s *Store) StartConsolidation(ctx context.Context, jobID string, maxAttempts, dailyQuota, budgetTokens int, now time.Time) (int, error) {
	if jobID == "" || maxAttempts < 1 || dailyQuota < 1 || budgetTokens < 1 || budgetTokens > dailyQuota {
		return 0, ErrDailyQuotaExceeded
	}
	attempt := 0
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		var err error
		attempt, err = startConsolidationAttempt(ctx, tx, s.ownerID, jobID, maxAttempts, dailyQuota, budgetTokens, now)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sqlite: start consolidation attempt: %w", err)
	}
	return attempt, nil
}

func startConsolidationAttempt(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, jobID string, maxAttempts, dailyQuota, budgetTokens int, now time.Time) (int, error) {
	snapshot, attempts, err := loadRunnableConsolidation(ctx, tx, owner, jobID, maxAttempts, now)
	if err != nil {
		return 0, err
	}
	if err := validateConsolidationReservation(ctx, tx, owner, snapshot.BatchID); err != nil {
		return 0, err
	}
	budgetDay := now.UTC().Truncate(24 * time.Hour).Unix()
	if err := checkConsolidationBudget(ctx, tx, owner, budgetDay, dailyQuota, budgetTokens); err != nil {
		return 0, err
	}
	attempt := attempts + 1
	if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = 'running', attempts = ?, retry_at = 0, budget_reserved = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate'`, attempt, budgetTokens, now.UTC().Unix(), string(owner), jobID); err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_job_attempts (owner_id, job_id, attempt_no, budget_day, reserved_tokens, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'reserved', ?, ?)`, string(owner), jobID, attempt, budgetDay, budgetTokens, now.UTC().Unix(), now.UTC().Unix())
	return attempt, err
}

func loadRunnableConsolidation(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, jobID string, maxAttempts int, now time.Time) (consolidationJobSnapshot, int, error) {
	var snapshotJSON []byte
	var status string
	var attempts int
	var retryAt int64
	if err := tx.QueryRowContext(ctx, `SELECT status, attempts, retry_at, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate'`, string(owner), jobID).Scan(&status, &attempts, &retryAt, &snapshotJSON); err != nil {
		return consolidationJobSnapshot{}, 0, err
	}
	var snapshot consolidationJobSnapshot
	if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
		return snapshot, 0, fmt.Errorf("sqlite: decode consolidation job: %w", err)
	}
	if snapshot.MaxAttempts > 0 && snapshot.MaxAttempts != maxAttempts {
		return snapshot, 0, fmt.Errorf("sqlite: consolidation attempt limit changed")
	}
	if status != "queued" && status != "retry_wait" {
		return snapshot, 0, fmt.Errorf("sqlite: consolidation job is not runnable")
	}
	if retryAt > now.UTC().Unix() {
		return snapshot, 0, ErrRetryNotDue
	}
	if attempts >= maxAttempts {
		return snapshot, 0, fmt.Errorf("sqlite: consolidation retry limit reached")
	}
	return snapshot, attempts, nil
}

func validateConsolidationReservation(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string) error {
	var reservedBatch, ownerSession, ownerIncarnation string
	if err := tx.QueryRowContext(ctx, `SELECT reserved_batch_id, session_id, incarnation FROM memory_extraction_progress WHERE owner_id = ? AND reserved_batch_id = ?`, string(owner), batchID).Scan(&reservedBatch, &ownerSession, &ownerIncarnation); err != nil {
		return fmt.Errorf("sqlite: consolidation reservation is missing: %w", err)
	}
	var candidateSession, candidateIncarnation string
	if err := tx.QueryRowContext(ctx, `SELECT session_id, incarnation FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, string(owner), batchID).Scan(&candidateSession, &candidateIncarnation); err != nil {
		return err
	}
	if candidateSession != ownerSession || candidateIncarnation != ownerIncarnation {
		return fmt.Errorf("sqlite: consolidation reservation identity changed")
	}
	return nil
}

func checkConsolidationBudget(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, day int64, dailyQuota, budgetTokens int) error {
	var used int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(reserved_tokens), 0) FROM memory_job_attempts WHERE owner_id = ? AND budget_day = ?`, string(owner), day).Scan(&used); err != nil {
		return err
	}
	if used > dailyQuota-budgetTokens {
		return ErrDailyQuotaExceeded
	}
	return nil
}

func (s *Store) RecordConsolidationInputLineage(ctx context.Context, jobID string, lineage []ConsolidationSourceRef) error {
	if jobID == "" || len(lineage) > 128 {
		return fmt.Errorf("sqlite: invalid consolidation input lineage: %w", memory.ErrInvalid)
	}
	encoded, err := json.Marshal(lineage)
	if err != nil {
		return fmt.Errorf("sqlite: encode consolidation input lineage: %w", err)
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var snapshotJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, string(s.ownerID), jobID).Scan(&snapshotJSON); err != nil {
			return fmt.Errorf("sqlite: load running consolidation job: %w", err)
		}
		var snapshot consolidationJobSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return fmt.Errorf("sqlite: decode consolidation job: %w", err)
		}
		var sessionID, incarnation string
		var originalJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT session_id, incarnation, original_refs_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, string(s.ownerID), snapshot.BatchID).Scan(&sessionID, &incarnation, &originalJSON); err != nil {
			return err
		}
		var originals []ConsolidationSourceRef
		if err := json.Unmarshal(originalJSON, &originals); err != nil {
			return fmt.Errorf("sqlite: decode pinned consolidation originals: %w", err)
		}
		if err := validateConsolidationProviderLineage(ctx, tx, s.ownerID, sessionID, incarnation, originals, lineage); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `UPDATE memory_candidate_batches SET provider_input_lineage_json = ?, updated_at = ? WHERE owner_id = ? AND batch_id = ? AND status = 'pending' AND EXISTS (SELECT 1 FROM memory_extraction_progress WHERE owner_id = ? AND session_id = memory_candidate_batches.session_id AND incarnation = memory_candidate_batches.incarnation AND reserved_batch_id = ?)`, encoded, time.Now().UTC().Unix(), string(s.ownerID), snapshot.BatchID, string(s.ownerID), snapshot.BatchID)
		if err != nil {
			return fmt.Errorf("sqlite: persist consolidation input lineage: %w", err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if rows != 1 {
			return fmt.Errorf("sqlite: consolidation batch is no longer pending: %w", memory.ErrConflict)
		}
		return nil
	})
}

func validateConsolidationProviderLineage(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, sessionID, incarnation string, originals, lineage []ConsolidationSourceRef) error {
	allowed := make(map[ConsolidationSourceRef]struct{}, len(originals))
	for _, ref := range originals {
		allowed[ref] = struct{}{}
	}
	seen := make(map[ConsolidationSourceRef]struct{}, len(lineage))
	evidence := make([]EvidenceRef, 0, len(lineage))
	for _, ref := range lineage {
		if ref.SessionID != sessionID || ref.Incarnation != incarnation {
			return fmt.Errorf("sqlite: provider lineage has a foreign source identity: %w", memory.ErrInvalid)
		}
		if _, ok := allowed[ref]; !ok {
			return fmt.Errorf("sqlite: provider lineage is outside pinned originals: %w", memory.ErrInvalid)
		}
		if _, ok := seen[ref]; ok {
			return fmt.Errorf("sqlite: provider lineage contains duplicate refs: %w", memory.ErrInvalid)
		}
		seen[ref] = struct{}{}
		evidence = append(evidence, EvidenceRef{MessageID: ref.MessageID, HeadOffset: ref.HeadOffset})
	}
	revoked, err := hasRevokedEvidence(ctx, tx, owner, sessionID, incarnation, evidence)
	if err != nil {
		return err
	}
	if revoked {
		return ErrEvidenceRevoked
	}
	return nil
}

func (s *Store) PrepareConsolidation(ctx context.Context, jobID string, attempt int, now time.Time) (bool, error) {
	ready := false
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		var snapshotJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, string(s.ownerID), jobID).Scan(&snapshotJSON); err != nil {
			return err
		}
		var snapshot consolidationJobSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return fmt.Errorf("sqlite: decode consolidation job: %w", err)
		}
		var sessionID, incarnation string
		var originalJSON, providerJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT session_id, incarnation, original_refs_json, provider_input_lineage_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, string(s.ownerID), snapshot.BatchID).Scan(&sessionID, &incarnation, &originalJSON, &providerJSON); err != nil {
			return err
		}
		var generation int64
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0) FROM memory_forget_fences WHERE owner_id = ?`, string(s.ownerID)).Scan(&generation); err != nil {
			return err
		}
		for _, encoded := range [][]byte{originalJSON, providerJSON} {
			var refs []ConsolidationSourceRef
			if err := json.Unmarshal(encoded, &refs); err != nil {
				return fmt.Errorf("sqlite: decode consolidation evidence lineage: %w", err)
			}
			for _, ref := range refs {
				var revoked int
				if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
					string(s.ownerID), ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
					return err
				}
				if revoked != 0 {
					if _, err := tx.ExecContext(ctx, `UPDATE memory_candidates SET disposition = 'invalidated', updated_at = ? WHERE owner_id = ? AND batch_id = ? AND disposition = 'pending'`, now.UTC().Unix(), string(s.ownerID), snapshot.BatchID); err != nil {
						return err
					}
					if err := replanConsolidationProgress(ctx, tx, s.ownerID, sessionID, incarnation, snapshot.BatchID, now.UTC().Unix()); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `UPDATE memory_candidate_batches SET status = 'invalidated', updated_at = ? WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, now.UTC().Unix(), string(s.ownerID), snapshot.BatchID); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = 'cancelled', updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, now.UTC().Unix(), string(s.ownerID), jobID); err != nil {
						return err
					}
					return chargeAttempt(ctx, tx, string(s.ownerID), jobID, attempt, now.UTC().Unix())
				}
			}
		}
		if generation != snapshot.ForgetGeneration {
			snapshot.ForgetGeneration = generation
			updated, err := json.Marshal(snapshot)
			if err != nil {
				return fmt.Errorf("sqlite: refresh consolidation snapshot: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET evidence_snapshot_json = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, updated, now.UTC().Unix(), string(s.ownerID), jobID); err != nil {
				return err
			}
		}
		ready = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("sqlite: prepare consolidation: %w", err)
	}
	return ready, nil
}

func (s *Store) FailConsolidation(ctx context.Context, jobID, reason string, maxAttempts int, now, retryAt time.Time) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var attempts int
		if err := tx.QueryRowContext(ctx, `SELECT attempts FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, string(s.ownerID), jobID).Scan(&attempts); err != nil {
			return err
		}
		if err := chargeAttempt(ctx, tx, string(s.ownerID), jobID, attempts, now.UTC().Unix()); err != nil {
			return err
		}
		status := "retry_wait"
		deadline := retryAt.UTC().Unix()
		if retryAt.UTC().Nanosecond() > 0 {
			deadline++
		}
		if attempts >= maxAttempts {
			status, deadline = "failed", 0
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = ?, reason_code = ?, retry_at = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, status, reason, deadline, now.UTC().Unix(), string(s.ownerID), jobID); err != nil {
			return fmt.Errorf("sqlite: fail consolidation job: %w", err)
		}
		return nil
	})
}

func (s *Store) ApplyConsolidation(ctx context.Context, request ConsolidationApply, fence ConsolidationSourceFence) (ConsolidationReceipt, error) {
	if err := ctx.Err(); err != nil {
		return ConsolidationReceipt{}, err
	}
	if request.JobID == "" || request.BatchID == "" || request.JobID == request.BatchID || request.Attempt < 1 || fence == nil {
		return ConsolidationReceipt{}, fmt.Errorf("sqlite: invalid consolidation request: %w", memory.ErrInvalid)
	}
	digest, err := consolidationRequestDigest(request)
	if err != nil {
		return ConsolidationReceipt{}, err
	}
	receipt, found, err := readConsolidationReceipt(ctx, s.db, s.ownerID, request, digest)
	if err != nil || found {
		return receipt, err
	}
	source, snapshot, sessionID, incarnation, err := loadConsolidationSource(ctx, s, request)
	if err != nil {
		return ConsolidationReceipt{}, err
	}
	if err := validateConsolidationDecisions(ctx, s.db, s.ownerID, request); err != nil {
		return ConsolidationReceipt{}, err
	}

	var result ConsolidationReceipt
	var callbackCalled bool
	err = fence(ctx, source, func(state ConsolidationSourceState) error {
		callbackCalled = true
		if state != ConsolidationSourceCurrent && state != ConsolidationSourceInvalid {
			return fmt.Errorf("sqlite: unknown consolidation source state")
		}
		return s.writeTx(ctx, func(tx *sql.Tx) error {
			var err error
			result, err = applyConsolidationTransaction(ctx, tx, s.ownerID, request, digest, snapshot, state, sessionID, incarnation)
			return err
		})
	})
	if err != nil {
		return ConsolidationReceipt{}, err
	}
	if !callbackCalled {
		return ConsolidationReceipt{}, fmt.Errorf("sqlite: consolidation fence skipped commit callback")
	}
	return result, nil
}

func consolidationRequestDigest(request ConsolidationApply) (string, error) {
	encoded, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("sqlite: encode consolidation request: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

type consolidationReceiptReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readConsolidationReceipt(ctx context.Context, queryer consolidationReceiptReader, owner memory.OwnerID, request ConsolidationApply, digest string) (ConsolidationReceipt, bool, error) {
	var savedDigest string
	var savedResult []byte
	err := queryer.QueryRowContext(ctx, `SELECT request_hash, result_json FROM memory_consolidation_receipts WHERE owner_id = ? AND job_id = ? AND attempt_no = ?`, string(owner), request.JobID, request.Attempt).Scan(&savedDigest, &savedResult)
	if errors.Is(err, sql.ErrNoRows) {
		return ConsolidationReceipt{}, false, nil
	}
	if err != nil {
		return ConsolidationReceipt{}, false, fmt.Errorf("sqlite: read consolidation receipt: %w", err)
	}
	if savedDigest != digest {
		return ConsolidationReceipt{}, false, ErrConsolidationReplayMismatch
	}
	var receipt ConsolidationReceipt
	if err := json.Unmarshal(savedResult, &receipt); err != nil {
		return ConsolidationReceipt{}, false, fmt.Errorf("sqlite: decode consolidation receipt: %w", err)
	}
	return receipt, true, nil
}

func loadConsolidationSource(ctx context.Context, store *Store, request ConsolidationApply) (ConsolidationSource, consolidationJobSnapshot, string, string, error) {
	var source ConsolidationSource
	var snapshot consolidationJobSnapshot
	var sessionID, incarnation, jobStatus string
	var originalsJSON, providerJSON, snapshotJSON []byte
	err := store.db.QueryRowContext(ctx, `SELECT b.session_id, b.incarnation, b.original_refs_json, b.provider_input_lineage_json, j.evidence_snapshot_json, j.status
		FROM memory_candidate_batches b JOIN memory_jobs j ON j.owner_id = b.owner_id
		WHERE b.owner_id = ? AND b.batch_id = ? AND j.job_id = ? AND j.kind = 'consolidate'`, string(store.ownerID), request.BatchID, request.JobID).
		Scan(&sessionID, &incarnation, &originalsJSON, &providerJSON, &snapshotJSON, &jobStatus)
	if err != nil {
		return source, snapshot, "", "", fmt.Errorf("sqlite: load consolidation job: %w", err)
	}
	if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
		return source, snapshot, "", "", fmt.Errorf("sqlite: decode consolidation snapshot: %w", err)
	}
	if snapshot.BatchID != request.BatchID || jobStatus != "running" {
		return source, snapshot, "", "", fmt.Errorf("sqlite: consolidation job is not running for this batch: %w", memory.ErrConflict)
	}
	if err := json.Unmarshal(originalsJSON, &source.Originals); err != nil {
		return source, snapshot, "", "", fmt.Errorf("sqlite: decode original lineage: %w", err)
	}
	if err := json.Unmarshal(providerJSON, &source.ProviderInput); err != nil {
		return source, snapshot, "", "", fmt.Errorf("sqlite: decode provider lineage: %w", err)
	}
	source.BatchID = request.BatchID
	return source, snapshot, sessionID, incarnation, nil
}

func applyConsolidationTransaction(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, request ConsolidationApply, digest string, snapshot consolidationJobSnapshot, state ConsolidationSourceState, sessionID, incarnation string) (ConsolidationReceipt, error) {
	receipt, found, err := readConsolidationReceipt(ctx, tx, owner, request, digest)
	if err != nil || found {
		return receipt, err
	}
	if err := validateConsolidationCommitIdentity(ctx, tx, owner, request, sessionID, incarnation); err != nil {
		return ConsolidationReceipt{}, err
	}
	invalidate := state == ConsolidationSourceInvalid
	if !invalidate {
		invalidate, err = consolidationNeedsReplan(ctx, tx, owner, request.BatchID, snapshot)
		if err != nil {
			return ConsolidationReceipt{}, err
		}
	}
	if invalidate {
		receipt = ConsolidationReceipt{Status: ConsolidationInvalidated, Dispositions: make([]string, len(request.Decisions))}
		for i := range receipt.Dispositions {
			receipt.Dispositions[i] = "invalidated"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_candidates SET disposition = 'invalidated', updated_at = ? WHERE owner_id = ? AND batch_id = ? AND disposition = 'pending'`, time.Now().Unix(), string(owner), request.BatchID); err != nil {
			return ConsolidationReceipt{}, fmt.Errorf("sqlite: invalidate candidates: %w", err)
		}
	} else {
		receipt.Status = ConsolidationApplied
		for _, decision := range request.Decisions {
			if err := applyConsolidationDecision(ctx, tx, owner, request.BatchID, decision); err != nil {
				return ConsolidationReceipt{}, err
			}
			receipt.Dispositions = append(receipt.Dispositions, dispositionFor(decision.Operation))
		}
	}
	acknowledge := !invalidate
	if err := finishConsolidation(ctx, tx, owner, request, receipt, acknowledge); err != nil {
		return ConsolidationReceipt{}, err
	}
	if err := persistConsolidationReceipt(ctx, tx, owner, request, digest, receipt); err != nil {
		return ConsolidationReceipt{}, err
	}
	return receipt, nil
}

func validateConsolidationCommitIdentity(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, request ConsolidationApply, sessionID, incarnation string) error {
	var jobStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate'`, string(owner), request.JobID).Scan(&jobStatus); err != nil {
		return err
	}
	if jobStatus != "running" {
		return fmt.Errorf("sqlite: consolidation attempt is not running: %w", memory.ErrConflict)
	}
	var reservedBatch, batchStatus string
	if err := tx.QueryRowContext(ctx, `SELECT p.reserved_batch_id, b.status FROM memory_extraction_progress p JOIN memory_candidate_batches b ON b.owner_id = p.owner_id WHERE p.owner_id = ? AND p.session_id = ? AND p.incarnation = ? AND b.batch_id = ?`, string(owner), sessionID, incarnation, request.BatchID).Scan(&reservedBatch, &batchStatus); err != nil {
		return err
	}
	if reservedBatch != request.BatchID || batchStatus != "pending" {
		return fmt.Errorf("sqlite: consolidation batch reservation changed: %w", memory.ErrConflict)
	}
	var attemptStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM memory_job_attempts WHERE owner_id = ? AND job_id = ? AND attempt_no = ?`, string(owner), request.JobID, request.Attempt).Scan(&attemptStatus); err != nil {
		return fmt.Errorf("sqlite: load consolidation attempt: %w", err)
	}
	if attemptStatus != "reserved" {
		return fmt.Errorf("sqlite: consolidation attempt is not reserved: %w", memory.ErrConflict)
	}
	return nil
}

func consolidationNeedsReplan(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string, snapshot consolidationJobSnapshot) (bool, error) {
	var generation int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0) FROM memory_forget_fences WHERE owner_id = ?`, string(owner)).Scan(&generation); err != nil {
		return false, err
	}
	var originalJSON, providerJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT original_refs_json, provider_input_lineage_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(owner), batchID).Scan(&originalJSON, &providerJSON); err != nil {
		return false, err
	}
	for _, encoded := range [][]byte{originalJSON, providerJSON} {
		var refs []ConsolidationSourceRef
		if err := json.Unmarshal(encoded, &refs); err != nil {
			return false, fmt.Errorf("sqlite: decode consolidation evidence lineage: %w", err)
		}
		for _, ref := range refs {
			var revoked int
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
				string(owner), ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
				return false, err
			}
			if revoked != 0 {
				return true, nil
			}
		}
	}
	if generation != snapshot.ForgetGeneration {
		return false, fmt.Errorf("sqlite: forget generation changed during consolidation: %w", memory.ErrConflict)
	}
	return false, nil
}

func validateConsolidationDecisions(ctx context.Context, queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, owner memory.OwnerID, request ConsolidationApply) error {
	ids, err := consolidationCandidateIDs(ctx, queryer, owner, request.BatchID)
	if err != nil {
		return err
	}
	if len(request.Decisions) != len(ids) {
		return fmt.Errorf("sqlite: consolidation requires one disposition per candidate: %w", memory.ErrInvalid)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, decision := range request.Decisions {
		if err := validateConsolidationDecision(ids, seen, decision); err != nil {
			return err
		}
	}
	return nil
}

func consolidationCandidateIDs(ctx context.Context, queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, owner memory.OwnerID, batchID string) (map[string]struct{}, error) {
	rows, err := queryer.QueryContext(ctx, `SELECT candidate_id FROM memory_candidates WHERE owner_id = ? AND batch_id = ? ORDER BY candidate_id`, string(owner), batchID)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list consolidation candidates: %w", err)
	}
	defer rows.Close()
	ids := make(map[string]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids[id] = struct{}{}
	}
	return ids, rows.Err()
}

func validateConsolidationDecision(ids, seen map[string]struct{}, decision ConsolidationDecision) error {
	if _, ok := ids[decision.CandidateID]; !ok {
		return fmt.Errorf("sqlite: unknown consolidation candidate: %w", memory.ErrInvalid)
	}
	if _, ok := seen[decision.CandidateID]; ok {
		return fmt.Errorf("sqlite: duplicate consolidation disposition: %w", memory.ErrInvalid)
	}
	seen[decision.CandidateID] = struct{}{}
	switch decision.Operation {
	case ConsolidationNoop:
		if (decision.TargetID == "" && decision.ExpectedRevision != 0) || (decision.TargetID != "" && decision.ExpectedRevision == 0) {
			return fmt.Errorf("sqlite: invalid no-op target revision: %w", memory.ErrInvalid)
		}
	case ConsolidationDeferConflict:
		if (decision.TargetID == "" && decision.ExpectedRevision != 0) || (decision.TargetID != "" && decision.ExpectedRevision == 0) || decision.ReasonCode != ConsolidationReason("ambiguous") {
			return fmt.Errorf("sqlite: invalid deferred conflict: %w", memory.ErrInvalid)
		}
	case ConsolidationCreate:
		if decision.TargetID != "" || decision.ExpectedRevision != 0 {
			return fmt.Errorf("sqlite: create cannot target an item: %w", memory.ErrInvalid)
		}
	case ConsolidationInvalid:
		if decision.TargetID != "" || decision.ExpectedRevision != 0 {
			return fmt.Errorf("sqlite: invalid disposition cannot target an item: %w", memory.ErrInvalid)
		}
	case ConsolidationMerge, ConsolidationUpdate, ConsolidationSupersede:
		if decision.TargetID == "" || decision.ExpectedRevision == 0 {
			return fmt.Errorf("sqlite: update requires a target and revision: %w", memory.ErrInvalid)
		}
	default:
		return fmt.Errorf("sqlite: unsupported consolidation operation: %w", memory.ErrInvalid)
	}
	return nil
}

func applyConsolidationDecision(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string, decision ConsolidationDecision) error {
	refsJSON, evidence, err := consolidationEvidence(ctx, tx, owner, batchID)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	switch decision.Operation {
	case ConsolidationCreate:
		err = persistConsolidationCreate(ctx, tx, owner, decision, evidence, now)
	case ConsolidationNoop:
		err = validateNoopTarget(ctx, tx, owner, decision)
	case ConsolidationDeferConflict:
		err = persistConsolidationConflict(ctx, tx, owner, decision, refsJSON, now)
	case ConsolidationMerge, ConsolidationUpdate, ConsolidationSupersede:
		err = persistConsolidationTargetChange(ctx, tx, owner, decision, evidence)
	case ConsolidationInvalid:
		err = nil
	default:
		err = fmt.Errorf("sqlite: unsupported consolidation operation: %w", memory.ErrInvalid)
	}
	if errors.Is(err, errForgottenIdentity) {
		err = nil
		decision.Operation = ConsolidationInvalid
		decision.ReasonCode = ConsolidationReason("forgotten_identity")
	}
	if err != nil {
		return err
	}
	return persistCandidateDisposition(ctx, tx, owner, decision, now)
}

func consolidationEvidence(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string) ([]byte, []memory.EvidenceRef, error) {
	var refsJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT original_refs_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(owner), batchID).Scan(&refsJSON); err != nil {
		return nil, nil, err
	}
	var sourceRefs []ConsolidationSourceRef
	if err := json.Unmarshal(refsJSON, &sourceRefs); err != nil {
		return nil, nil, fmt.Errorf("sqlite: decode original evidence: %w", err)
	}
	evidence := make([]memory.EvidenceRef, 0, len(sourceRefs))
	for _, ref := range sourceRefs {
		evidence = append(evidence, memory.EvidenceRef{Owner: owner, SessionID: ref.SessionID, Incarnation: ref.Incarnation, MessageID: ref.MessageID, HeadOffset: ref.HeadOffset})
	}
	return refsJSON, evidence, nil
}

func validateNoopTarget(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, decision ConsolidationDecision) error {
	if decision.TargetID == "" {
		return nil
	}
	item, err := getItem(ctx, tx, owner, decision.TargetID)
	if err != nil {
		return err
	}
	if err := validateConsolidationTargetCurrent(item, decision.ExpectedRevision, time.Now().UTC()); err != nil {
		return fmt.Errorf("sqlite: stale no-op target: %w", err)
	}
	return nil
}

func validateConsolidationTargetCurrent(item memory.Item, expected memory.Revision, now time.Time) error {
	if item.Revision != expected || (item.ValidUntil != nil && !item.ValidUntil.After(now)) {
		return memory.ErrConflict
	}
	return nil
}

func persistConsolidationCreate(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, decision ConsolidationDecision, evidence []memory.EvidenceRef, now time.Time) error {
	if err := validateManualInput(decision.Input); err != nil {
		return err
	}
	item, taskState, err := newConsolidatedItem(owner, decision.Input, evidence, now)
	if err != nil {
		return err
	}
	if err := ensureConsolidationCreateAvailable(ctx, tx, item, now); err != nil {
		return err
	}
	provenance, err := json.Marshal(item.Evidence)
	if err != nil {
		return fmt.Errorf("sqlite: encode consolidated provenance: %w", err)
	}
	if err := insertItem(ctx, tx, item, taskState, provenance); err != nil {
		return err
	}
	return writeAudit(ctx, tx, owner, "consolidation_create", string(item.ID), nil, revisionPointer(item.Revision), string(decision.ReasonCode))
}

func ensureConsolidationCreateAvailable(ctx context.Context, tx *sql.Tx, item memory.Item, now time.Time) error {
	if item.Key == "" {
		return nil
	}
	identityKey := forgetIdentityKey(item.Owner, item.Scope, item.Category, item.Key, string(item.ID))
	var reauthorized int
	err := tx.QueryRowContext(ctx, `SELECT reauthorized FROM memory_forget_fences WHERE owner_id = ? AND identity_key = ? AND scope_kind = ? AND scope_id = ? AND category = ?`,
		string(item.Owner), identityKey, string(item.Scope.Kind), item.Scope.ID, string(item.Category)).Scan(&reauthorized)
	if err == nil && reauthorized == 0 {
		return errForgottenIdentity
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("sqlite: check forgotten identity fence: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT owner_id, item_id, legacy_id, source_type, canonical_key, category, scope_kind, scope_id, content, value_json, tags_json, status, locked, revision, provenance_json, created_at, updated_at, valid_until
		FROM memory_items WHERE owner_id = ? AND scope_kind = ? AND scope_id = ? AND category = ? AND canonical_key = ?
		AND status IN ('active', 'disputed') AND valid_until IS NOT NULL AND valid_until <= ?`,
		string(item.Owner), string(item.Scope.Kind), item.Scope.ID, string(item.Category), item.Key, now.UTC().UnixNano())
	if err != nil {
		return fmt.Errorf("sqlite: find expired consolidation targets: %w", err)
	}
	var expiredItems []memory.Item
	for rows.Next() {
		expired, err := scanItem(rows)
		if err != nil {
			_ = rows.Close()
			return err
		}
		expiredItems = append(expiredItems, expired)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, expired := range expiredItems {
		previousRevision := expired.Revision
		expired.Status = memory.ItemArchived
		expired.Revision++
		expired.UpdatedAt = nextTimestamp(expired.UpdatedAt)
		if err := updateItem(ctx, tx, expired, previousRevision); err != nil {
			return err
		}
		if err := insertRevision(ctx, tx, expired, "consolidation_expired_target"); err != nil {
			return err
		}
		if err := writeAudit(ctx, tx, item.Owner, "consolidation_expire", string(expired.ID), revisionPointer(previousRevision), revisionPointer(expired.Revision), "expired"); err != nil {
			return err
		}
	}
	return ensureNoActiveKeyConflict(ctx, tx, item)
}

func newConsolidatedItem(owner memory.OwnerID, input memory.ManualInput, evidence []memory.EvidenceRef, now time.Time) (memory.Item, any, error) {
	id, err := newSQLiteID("m_")
	if err != nil {
		return memory.Item{}, nil, err
	}
	item := memory.Item{Owner: owner, ID: memory.ItemID(id), Key: input.Key, Category: input.Category, Scope: input.Scope,
		Content: input.Content, Value: append(json.RawMessage(nil), input.Value...), Tags: append([]string(nil), input.Tags...),
		Status: memory.ItemActive, Revision: 1, Evidence: evidence, CreatedAt: now, UpdatedAt: now}
	var taskState any
	if item.Category == memory.CategoryTask {
		item.Value, err = mergeTaskState(item.Value, taskStateFromValue(item.Value))
		if err != nil {
			return memory.Item{}, nil, err
		}
		taskState = taskStateFromValue(item.Value)
	}
	return item, taskState, nil
}

func persistConsolidationConflict(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, decision ConsolidationDecision, refsJSON []byte, now time.Time) error {
	if decision.TargetID != "" {
		item, err := getItem(ctx, tx, owner, decision.TargetID)
		if err != nil {
			return err
		}
		if err := validateConsolidationTargetCurrent(item, decision.ExpectedRevision, now); err != nil {
			return fmt.Errorf("sqlite: stale conflict target: %w", err)
		}
	}
	conflictID, err := newSQLiteID("c_")
	if err != nil {
		return err
	}
	var target any = ""
	var revision any
	if decision.TargetID != "" {
		target, revision = string(decision.TargetID), int64(decision.ExpectedRevision)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO memory_conflicts (owner_id, conflict_id, candidate_id, target_item_id, expected_revision, source_refs_json, reason_code, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, 'ambiguous', 'open', ?, ?)`, string(owner), conflictID, decision.CandidateID, target, revision, refsJSON, now.Unix(), now.Unix()); err != nil {
		return fmt.Errorf("sqlite: persist consolidation conflict: %w", err)
	}
	return nil
}

func persistConsolidationTargetChange(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, decision ConsolidationDecision, evidence []memory.EvidenceRef) error {
	current, err := getItem(ctx, tx, owner, decision.TargetID)
	if err != nil {
		return err
	}
	if err := validateConsolidationTargetCurrent(current, decision.ExpectedRevision, time.Now().UTC()); err != nil {
		return fmt.Errorf("sqlite: stale consolidation target: %w", err)
	}
	if current.Locked {
		return fmt.Errorf("sqlite: locked target cannot be automatically changed: %w", memory.ErrUnauthorized)
	}
	if err := validateManualInput(decision.Input); err != nil {
		return err
	}
	if current.Category != decision.Input.Category || current.Key != decision.Input.Key || current.Scope != decision.Input.Scope {
		return fmt.Errorf("sqlite: consolidation cannot change target identity: %w", memory.ErrInvalid)
	}
	if decision.Operation == ConsolidationSupersede {
		return supersedeConsolidationItem(ctx, tx, owner, current, decision, evidence)
	}
	return updateConsolidationItem(ctx, tx, owner, current, decision, evidence)
}

func supersedeConsolidationItem(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, current memory.Item, decision ConsolidationDecision, evidence []memory.EvidenceRef) error {
	updated := current
	updated.Status = memory.ItemSuperseded
	updated.Evidence = append(append([]memory.EvidenceRef(nil), current.Evidence...), evidence...)
	updated.Revision++
	updated.UpdatedAt = nextTimestamp(current.UpdatedAt)
	if err := updateItem(ctx, tx, updated, current.Revision); err != nil {
		return err
	}
	if err := persistConsolidationProvenance(ctx, tx, updated); err != nil {
		return err
	}
	if err := insertRevision(ctx, tx, updated, "automatic_consolidation"); err != nil {
		return err
	}
	if err := writeAudit(ctx, tx, owner, "consolidation_supersede", string(updated.ID), revisionPointer(current.Revision), revisionPointer(updated.Revision), string(decision.ReasonCode)); err != nil {
		return err
	}
	created, taskState, err := newConsolidatedItem(owner, decision.Input, evidence, time.Now().UTC())
	if err != nil {
		return err
	}
	if err := ensureConsolidationCreateAvailable(ctx, tx, created, created.CreatedAt); err != nil {
		return err
	}
	provenance, err := json.Marshal(created.Evidence)
	if err != nil {
		return fmt.Errorf("sqlite: encode consolidated provenance: %w", err)
	}
	if err := insertItem(ctx, tx, created, taskState, provenance); err != nil {
		return err
	}
	return writeAudit(ctx, tx, owner, "consolidation_create", string(created.ID), nil, revisionPointer(created.Revision), string(decision.ReasonCode))
}

func updateConsolidationItem(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, current memory.Item, decision ConsolidationDecision, evidence []memory.EvidenceRef) error {
	updated := current
	updated.Content = decision.Input.Content
	updated.Value = append(json.RawMessage(nil), decision.Input.Value...)
	updated.Tags = append([]string(nil), decision.Input.Tags...)
	updated.Evidence = append(updated.Evidence, evidence...)
	updated.Revision++
	updated.UpdatedAt = nextTimestamp(current.UpdatedAt)
	if updated.Category == memory.CategoryTask {
		value, err := mergeTaskState(updated.Value, taskStateFromValue(updated.Value))
		if err != nil {
			return err
		}
		updated.Value = value
	}
	if err := updateItem(ctx, tx, updated, current.Revision); err != nil {
		return err
	}
	if err := persistConsolidationProvenance(ctx, tx, updated); err != nil {
		return err
	}
	if err := insertRevision(ctx, tx, updated, "automatic_consolidation"); err != nil {
		return err
	}
	return writeAudit(ctx, tx, owner, "consolidation_update", string(updated.ID), revisionPointer(current.Revision), revisionPointer(updated.Revision), string(decision.ReasonCode))
}

func persistConsolidationProvenance(ctx context.Context, tx *sql.Tx, item memory.Item) error {
	provenance, err := json.Marshal(item.Evidence)
	if err != nil {
		return fmt.Errorf("sqlite: encode consolidated provenance: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE memory_items SET provenance_json = ? WHERE owner_id = ? AND item_id = ? AND revision = ?`,
		provenance, string(item.Owner), string(item.ID), int64(item.Revision))
	if err != nil {
		return fmt.Errorf("sqlite: persist consolidated provenance: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlite: inspect consolidated provenance: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("sqlite: consolidated item changed while persisting provenance: %w", memory.ErrConflict)
	}
	return nil
}

func persistCandidateDisposition(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, decision ConsolidationDecision, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE memory_candidates SET disposition = ?, reason_code = ?, updated_at = ? WHERE owner_id = ? AND candidate_id = ? AND disposition = 'pending'`, dispositionFor(decision.Operation), string(decision.ReasonCode), now.Unix(), string(owner), decision.CandidateID); err != nil {
		return fmt.Errorf("sqlite: set candidate disposition: %w", err)
	}
	return nil
}

func dispositionFor(operation ConsolidationOperation) string {
	switch operation {
	case ConsolidationNoop:
		return "noop"
	case ConsolidationDeferConflict:
		return "deferred"
	case ConsolidationCreate, ConsolidationMerge, ConsolidationUpdate, ConsolidationSupersede:
		return "applied"
	case ConsolidationInvalid:
		return "invalid"
	default:
		return "invalid"
	}
}

func replanConsolidationProgress(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, sessionID, incarnation, batchID string, now int64) error {
	var batchGeneration, dirtyGeneration, progressGeneration int64
	if err := tx.QueryRowContext(ctx, `SELECT b.generation, d.generation, p.generation
		FROM memory_candidate_batches b
		JOIN memory_dirty_sessions d ON d.owner_id = b.owner_id AND d.session_id = b.session_id AND d.incarnation = b.incarnation
		JOIN memory_extraction_progress p ON p.owner_id = b.owner_id AND p.session_id = b.session_id AND p.incarnation = b.incarnation
		WHERE b.owner_id = ? AND b.batch_id = ?`, string(owner), batchID).Scan(&batchGeneration, &dirtyGeneration, &progressGeneration); err != nil {
		return fmt.Errorf("sqlite: load consolidation replan generation: %w", err)
	}
	nextGeneration := max(batchGeneration, dirtyGeneration, progressGeneration) + 1
	if _, err := tx.ExecContext(ctx, `UPDATE memory_dirty_sessions SET generation = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ?`, nextGeneration, string(owner), sessionID, incarnation); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE memory_extraction_progress SET generation = ?, reserved_batch_id = '', updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`, nextGeneration, now, string(owner), sessionID, incarnation, batchID)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("sqlite: consolidation reservation changed during replan: %w", memory.ErrConflict)
	}
	return nil
}

func finishConsolidation(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, request ConsolidationApply, receipt ConsolidationReceipt, acknowledge bool) error {
	var sessionID, incarnation string
	var refsJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT session_id, incarnation, original_refs_json FROM memory_candidate_batches WHERE owner_id = ? AND batch_id = ?`, string(owner), request.BatchID).Scan(&sessionID, &incarnation, &refsJSON); err != nil {
		return err
	}
	if acknowledge {
		var refs []EvidenceRef
		if err := json.Unmarshal(refsJSON, &refs); err != nil {
			return err
		}
		acked, err := appendEvidenceRefs(tx, string(owner), sessionID, incarnation, refs)
		if err != nil {
			return err
		}
		encoded, err := json.Marshal(acked)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_extraction_progress SET acknowledged_refs_json = ?, reserved_batch_id = '', updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`, encoded, time.Now().Unix(), string(owner), sessionID, incarnation, request.BatchID); err != nil {
			return err
		}
	} else if receipt.Status == ConsolidationInvalidated {
		if err := replanConsolidationProgress(ctx, tx, owner, sessionID, incarnation, request.BatchID, time.Now().Unix()); err != nil {
			return err
		}
	} else if _, err := tx.ExecContext(ctx, `UPDATE memory_extraction_progress SET reserved_batch_id = '', updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`, time.Now().Unix(), string(owner), sessionID, incarnation, request.BatchID); err != nil {
		return err
	}
	batchStatus, jobStatus := "applied", "succeeded"
	if receipt.Status == ConsolidationInvalidated {
		batchStatus, jobStatus = "invalidated", "cancelled"
	}
	if _, err := tx.ExecContext(ctx, `UPDATE memory_candidate_batches SET status = ?, updated_at = ? WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, batchStatus, time.Now().Unix(), string(owner), request.BatchID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status = 'running'`, jobStatus, time.Now().Unix(), string(owner), request.JobID); err != nil {
		return err
	}
	if err := chargeAttempt(ctx, tx, string(owner), request.JobID, request.Attempt, time.Now().UTC().Unix()); err != nil {
		return err
	}
	return nil
}

func persistConsolidationReceipt(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, request ConsolidationApply, hash string, receipt ConsolidationReceipt) error {
	encoded, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_consolidation_receipts (owner_id, job_id, attempt_no, request_hash, result_json, created_at) VALUES (?, ?, ?, ?, ?, ?)`, string(owner), request.JobID, request.Attempt, hash, encoded, time.Now().UTC().Unix())
	return err
}
