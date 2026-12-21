package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

var (
	ErrDailyQuotaExceeded  = errors.New("sqlite: daily extraction quota exceeded")
	ErrRetryNotDue         = errors.New("sqlite: extraction retry is not due")
	ErrEvidenceRevoked     = errors.New("sqlite: extraction evidence was revoked")
	ErrExtractionQueueFull = errors.New("sqlite: extraction queue is full")
)

type EvidenceRef struct {
	MessageID  string `json:"message_id"`
	HeadOffset int64  `json:"head_offset"`
}

type Candidate struct {
	ID      string          `json:"id"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type ExtractionReservation struct {
	JobID        string
	SessionID    string
	Incarnation  string
	Generation   int64
	Evidence     []EvidenceRef
	MaxAttempts  int
	DailyQuota   int
	BudgetTokens int
}

type ExtractionQueue struct {
	JobID       string
	SessionID   string
	Incarnation string
	Generation  int64
	Evidence    []EvidenceRef
	MaxAttempts int
	MaxQueued   int
}

type ExtractionCompletion struct {
	JobID         string
	BatchID       string
	ResultValid   bool
	Candidates    []Candidate
	ProviderInput []EvidenceRef
}

type ExtractionProgress struct {
	Acknowledged    []EvidenceRef
	ReservedBatchID string
	Generation      int64
}

type ExtractionJob struct {
	JobID       string
	SessionID   string
	Incarnation string
	Generation  int64
	Evidence    []EvidenceRef
	Attempts    int
	MaxAttempts int
	RetryAt     int64
	Status      string
}

type extractionSnapshot struct {
	SessionID   string        `json:"session_id"`
	Incarnation string        `json:"incarnation"`
	Generation  int64         `json:"generation"`
	Evidence    []EvidenceRef `json:"evidence"`
	MaxAttempts int           `json:"max_attempts"`
}

func (s *Store) MarkDirty(ctx context.Context, sessionID, incarnation, branchID string, headOffset int64, trigger string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var generation int64
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO memory_dirty_sessions
			(owner_id, session_id, incarnation, branch_id, head_offset, generation, trigger, debounce_until)
			VALUES (?, ?, ?, ?, ?, 1, ?, 0)
			ON CONFLICT(owner_id, session_id, incarnation) DO UPDATE SET
			branch_id = excluded.branch_id, head_offset = excluded.head_offset,
			generation = CASE WHEN memory_dirty_sessions.branch_id <> excluded.branch_id
				OR memory_dirty_sessions.head_offset <> excluded.head_offset THEN memory_dirty_sessions.generation + 1
				ELSE memory_dirty_sessions.generation END,
			trigger = excluded.trigger`, string(s.ownerID), sessionID, incarnation, branchID, headOffset, trigger)
		if err != nil {
			return fmt.Errorf("sqlite: mark extraction dirty: %w", err)
		}
		return tx.QueryRow(`SELECT generation FROM memory_dirty_sessions WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), sessionID, incarnation).Scan(&generation)
	})
	if err != nil {
		return 0, fmt.Errorf("sqlite: mark extraction dirty: %w", err)
	}
	return generation, nil
}

func (s *Store) QueueExtraction(ctx context.Context, queue ExtractionQueue) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if queue.JobID == "" || queue.SessionID == "" || queue.Incarnation == "" || queue.Generation < 1 || len(queue.Evidence) == 0 || queue.MaxAttempts < 1 || queue.MaxQueued < 1 {
		return fmt.Errorf("sqlite: invalid extraction queue request: %w", memory.ErrInvalid)
	}
	snapshotJSON, err := json.Marshal(extractionSnapshot{
		SessionID: queue.SessionID, Incarnation: queue.Incarnation, Generation: queue.Generation,
		Evidence: queue.Evidence, MaxAttempts: queue.MaxAttempts,
	})
	if err != nil {
		return fmt.Errorf("sqlite: encode queued extraction snapshot: %w", err)
	}
	now := time.Now().UTC().Unix()
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var generation int64
		if err := tx.QueryRowContext(ctx, `SELECT generation FROM memory_dirty_sessions WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), queue.SessionID, queue.Incarnation).Scan(&generation); err != nil {
			return fmt.Errorf("sqlite: read queued extraction generation: %w", err)
		}
		if generation != queue.Generation {
			return fmt.Errorf("sqlite: queued extraction generation changed: %w", memory.ErrConflict)
		}
		for _, ref := range queue.Evidence {
			var revoked int
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
				string(s.ownerID), queue.SessionID, queue.Incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
				return fmt.Errorf("sqlite: check queued extraction evidence: %w", err)
			}
			if revoked != 0 {
				return ErrEvidenceRevoked
			}
		}
		var reserved string
		err := tx.QueryRowContext(ctx, `SELECT reserved_batch_id FROM memory_extraction_progress WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), queue.SessionID, queue.Incarnation).Scan(&reserved)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("sqlite: read queued extraction reservation: %w", err)
		}
		if err == nil && reserved != "" {
			if reserved == queue.JobID {
				return nil
			}
			return fmt.Errorf("sqlite: another extraction is reserved: %w", memory.ErrConflict)
		}
		var existingKind, existingStatus string
		var existingSnapshot []byte
		err = tx.QueryRowContext(ctx, `SELECT kind, status, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ?`,
			string(s.ownerID), queue.JobID).Scan(&existingKind, &existingStatus, &existingSnapshot)
		if err == nil {
			if existingKind == string(memory.JobExtract) && (existingStatus == string(memory.JobQueued) || existingStatus == string(memory.JobRunning) || existingStatus == string(memory.JobRetryWait)) && bytes.Equal(existingSnapshot, snapshotJSON) {
				return fmt.Errorf("sqlite: queued extraction lost its progress reservation: %w", memory.ErrConflict)
			}
			return fmt.Errorf("sqlite: extraction job ID already exists: %w", memory.ErrConflict)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("sqlite: inspect queued extraction: %w", err)
		}
		var pending int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND kind = 'extract' AND status IN ('queued', 'running', 'retry_wait')`, string(s.ownerID)).Scan(&pending); err != nil {
			return fmt.Errorf("sqlite: count queued extractions: %w", err)
		}
		if pending >= queue.MaxQueued {
			return ErrExtractionQueueFull
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO memory_jobs
			(owner_id, job_id, kind, status, attempts, evidence_snapshot_json, budget_reserved, retry_at, created_at, updated_at)
			VALUES (?, ?, 'extract', 'queued', 0, ?, 0, 0, ?, ?)`, string(s.ownerID), queue.JobID, snapshotJSON, now, now); err != nil {
			return fmt.Errorf("sqlite: persist queued extraction: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO memory_extraction_progress
			(owner_id, session_id, incarnation, acknowledged_refs_json, reserved_batch_id, generation, updated_at)
			VALUES (?, ?, ?, '[]', ?, ?, ?)
			ON CONFLICT(owner_id, session_id, incarnation) DO UPDATE SET
			reserved_batch_id = excluded.reserved_batch_id, generation = excluded.generation, updated_at = excluded.updated_at
			WHERE memory_extraction_progress.reserved_batch_id = ''`,
			string(s.ownerID), queue.SessionID, queue.Incarnation, queue.JobID, queue.Generation, now); err != nil {
			return fmt.Errorf("sqlite: reserve queued extraction: %w", err)
		}
		return nil
	})
}

func (s *Store) FilterRevokedEvidence(ctx context.Context, sessionID, incarnation string, refs []EvidenceRef) ([]EvidenceRef, error) {
	remaining := make([]EvidenceRef, 0, len(refs))
	for _, ref := range refs {
		var revoked int
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
			string(s.ownerID), sessionID, incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
			return nil, fmt.Errorf("sqlite: filter revoked evidence: %w", err)
		}
		if revoked == 0 {
			remaining = append(remaining, ref)
		}
	}
	return remaining, nil
}

func (s *Store) ReserveExtraction(ctx context.Context, reservation ExtractionReservation, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if reservation.JobID == "" || reservation.SessionID == "" || reservation.Incarnation == "" || len(reservation.Evidence) == 0 {
		return fmt.Errorf("sqlite: extraction reservation requires job, session, incarnation, and evidence")
	}
	if reservation.MaxAttempts < 1 {
		reservation.MaxAttempts = 1
	}
	if reservation.DailyQuota < 1 || reservation.BudgetTokens < 1 || reservation.BudgetTokens > reservation.DailyQuota {
		return ErrDailyQuotaExceeded
	}
	snapshotJSON, err := json.Marshal(extractionSnapshot{
		SessionID: reservation.SessionID, Incarnation: reservation.Incarnation,
		Generation: reservation.Generation, Evidence: reservation.Evidence, MaxAttempts: reservation.MaxAttempts,
	})
	if err != nil {
		return fmt.Errorf("sqlite: encode extraction snapshot: %w", err)
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var generation int64
		if err := tx.QueryRow(`SELECT generation FROM memory_dirty_sessions WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), reservation.SessionID, reservation.Incarnation).Scan(&generation); err != nil {
			return fmt.Errorf("sqlite: read dirty generation: %w", err)
		}
		if generation != reservation.Generation {
			return fmt.Errorf("sqlite: extraction generation changed")
		}
		for _, ref := range reservation.Evidence {
			var revoked int
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
				string(s.ownerID), reservation.SessionID, reservation.Incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
				return err
			}
			if revoked != 0 {
				return ErrEvidenceRevoked
			}
		}
		var reserved string
		err := tx.QueryRow(`SELECT reserved_batch_id FROM memory_extraction_progress WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), reservation.SessionID, reservation.Incarnation).Scan(&reserved)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("sqlite: read extraction reservation: %w", err)
		}
		if err == nil && reserved != "" && reserved != reservation.JobID {
			return fmt.Errorf("sqlite: another extraction is reserved")
		}
		if _, err := tx.Exec(`INSERT INTO memory_extraction_progress (owner_id, session_id, incarnation, generation)
			VALUES (?, ?, ?, ?) ON CONFLICT(owner_id, session_id, incarnation) DO UPDATE SET generation = excluded.generation`,
			string(s.ownerID), reservation.SessionID, reservation.Incarnation, reservation.Generation); err != nil {
			return fmt.Errorf("sqlite: initialize extraction progress: %w", err)
		}

		var attempts int
		var kind, status string
		var retryAt int64
		var priorSnapshotJSON []byte
		err = tx.QueryRow(`SELECT kind, status, attempts, retry_at, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ?`,
			string(s.ownerID), reservation.JobID).Scan(&kind, &status, &attempts, &retryAt, &priorSnapshotJSON)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("sqlite: inspect extraction job: %w", err)
		}
		if err == nil {
			if kind != "extract" {
				return fmt.Errorf("sqlite: job ID belongs to %q job, not extraction", kind)
			}
			if status != "retry_wait" && status != "queued" {
				return fmt.Errorf("sqlite: extraction job is not retryable")
			}
			if retryAt > now.Unix() {
				return ErrRetryNotDue
			}
			var prior extractionSnapshot
			if err := json.Unmarshal(priorSnapshotJSON, &prior); err != nil {
				return fmt.Errorf("sqlite: decode prior extraction snapshot: %w", err)
			}
			if prior.SessionID != reservation.SessionID || prior.Incarnation != reservation.Incarnation ||
				prior.Generation != reservation.Generation || prior.MaxAttempts != reservation.MaxAttempts ||
				!sameEvidenceRefs(prior.Evidence, reservation.Evidence) {
				return fmt.Errorf("sqlite: extraction job identity changed")
			}
		} else {
			attempts = 0
		}
		if attempts >= reservation.MaxAttempts {
			return fmt.Errorf("sqlite: extraction retry limit reached")
		}

		attemptTime := now.UTC()
		budgetDay := attemptTime.Truncate(24 * time.Hour).Unix()
		var usedToday int
		if err := tx.QueryRow(`SELECT COALESCE(SUM(reserved_tokens), 0) FROM memory_job_attempts
			WHERE owner_id = ? AND budget_day = ?`, string(s.ownerID), budgetDay).Scan(&usedToday); err != nil {
			return fmt.Errorf("sqlite: read daily extraction usage: %w", err)
		}
		if usedToday > reservation.DailyQuota-reservation.BudgetTokens {
			return ErrDailyQuotaExceeded
		}
		attemptNo := attempts + 1
		// No authoritative usage is returned, so each attempt is charged its full allowance.
		result, err := tx.Exec(`INSERT INTO memory_jobs
			(owner_id, job_id, kind, status, attempts, evidence_snapshot_json, budget_reserved, retry_at, created_at, updated_at)
			VALUES (?, ?, 'extract', 'running', 1, ?, ?, 0, ?, ?)
			ON CONFLICT(owner_id, job_id) DO UPDATE SET status = 'running', attempts = memory_jobs.attempts + 1,
			evidence_snapshot_json = excluded.evidence_snapshot_json, budget_reserved = excluded.budget_reserved,
			retry_at = 0, updated_at = excluded.updated_at
			WHERE memory_jobs.kind = 'extract' AND memory_jobs.status IN ('retry_wait', 'queued') AND memory_jobs.attempts < ?`,
			string(s.ownerID), reservation.JobID, snapshotJSON, reservation.BudgetTokens, attemptTime.Unix(), attemptTime.Unix(), reservation.MaxAttempts)
		if err != nil {
			return fmt.Errorf("sqlite: reserve extraction job: %w", err)
		}
		if rows, err := result.RowsAffected(); err != nil {
			return err
		} else if rows != 1 {
			return fmt.Errorf("sqlite: extraction job identity changed")
		}
		if _, err := tx.Exec(`INSERT INTO memory_job_attempts
			(owner_id, job_id, attempt_no, budget_day, reserved_tokens, status, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, 'reserved', ?, ?)`, string(s.ownerID), reservation.JobID, attemptNo, budgetDay,
			reservation.BudgetTokens, attemptTime.Unix(), attemptTime.Unix()); err != nil {
			return fmt.Errorf("sqlite: reserve extraction attempt budget: %w", err)
		}
		if _, err := tx.Exec(`UPDATE memory_extraction_progress SET reserved_batch_id = ?, generation = ?, updated_at = ?
			WHERE owner_id = ? AND session_id = ? AND incarnation = ?`, reservation.JobID, reservation.Generation,
			now.Unix(), string(s.ownerID), reservation.SessionID, reservation.Incarnation); err != nil {
			return fmt.Errorf("sqlite: reserve extraction progress: %w", err)
		}
		return nil
	})
}

func (s *Store) CompleteExtraction(ctx context.Context, completion ExtractionCompletion) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !completion.ResultValid || completion.JobID == "" || completion.BatchID == "" {
		return fmt.Errorf("sqlite: invalid extraction completion")
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var snapshot extractionSnapshot
		var snapshotJSON []byte
		var attempts int
		if err := tx.QueryRow(`SELECT evidence_snapshot_json, attempts FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'extract' AND status = 'running'`,
			string(s.ownerID), completion.JobID).Scan(&snapshotJSON, &attempts); err != nil {
			return fmt.Errorf("sqlite: load running extraction: %w", err)
		}
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return fmt.Errorf("sqlite: decode extraction snapshot: %w", err)
		}
		sessionID, incarnation := snapshot.SessionID, snapshot.Incarnation
		evidence := snapshot.Evidence
		var dirtyGeneration int64
		if err := tx.QueryRow(`SELECT generation FROM memory_dirty_sessions WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), sessionID, incarnation).Scan(&dirtyGeneration); err != nil {
			return fmt.Errorf("sqlite: read completion generation: %w", err)
		}
		var progressGeneration int64
		var reserved string
		if err := tx.QueryRow(`SELECT generation, reserved_batch_id FROM memory_extraction_progress WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
			string(s.ownerID), sessionID, incarnation).Scan(&progressGeneration, &reserved); err != nil {
			return fmt.Errorf("sqlite: read completion reservation: %w", err)
		}
		if dirtyGeneration != progressGeneration || reserved != completion.JobID {
			return fmt.Errorf("sqlite: extraction generation or reservation changed")
		}
		originalLineage := make([]ConsolidationSourceRef, 0, len(evidence))
		for _, ref := range evidence {
			originalLineage = append(originalLineage, ConsolidationSourceRef{SessionID: sessionID, Incarnation: incarnation, MessageID: ref.MessageID, HeadOffset: ref.HeadOffset})
		}
		refsJSON, err := json.Marshal(originalLineage)
		if err != nil {
			return fmt.Errorf("sqlite: encode candidate evidence: %w", err)
		}
		providerRefs := completion.ProviderInput
		if providerRefs == nil {
			providerRefs = evidence
		}
		if err := validateProviderInputLineage(providerRefs, evidence); err != nil {
			return err
		}
		revoked, err := hasRevokedEvidence(ctx, tx, s.ownerID, sessionID, incarnation, evidence)
		if err != nil {
			return err
		}
		if revoked {
			return cancelExtractionForRevokedEvidence(ctx, tx, s.ownerID, completion.JobID, snapshot, attempts, dirtyGeneration, progressGeneration, time.Now().UTC().Unix())
		}
		now := time.Now().UTC().Unix()
		if len(completion.Candidates) > 0 {
			if completion.JobID == completion.BatchID {
				return fmt.Errorf("sqlite: extraction job and candidate batch IDs must differ")
			}
			lineage := make([]ConsolidationSourceRef, 0, len(providerRefs))
			for _, ref := range providerRefs {
				lineage = append(lineage, ConsolidationSourceRef{SessionID: sessionID, Incarnation: incarnation, MessageID: ref.MessageID, HeadOffset: ref.HeadOffset})
			}
			providerJSON, err := json.Marshal(lineage)
			if err != nil {
				return fmt.Errorf("sqlite: encode provider input lineage: %w", err)
			}
			if _, err := tx.Exec(`INSERT INTO memory_candidate_batches
				(owner_id, batch_id, session_id, incarnation, generation, original_refs_json, provider_input_lineage_json, status, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)`, string(s.ownerID), completion.BatchID, sessionID, incarnation, progressGeneration, refsJSON, providerJSON, now, now); err != nil {
				return fmt.Errorf("sqlite: insert candidate batch: %w", err)
			}
			for _, candidate := range completion.Candidates {
				if candidate.ID == "" {
					return fmt.Errorf("sqlite: candidate ID is required")
				}
				payload, err := json.Marshal(candidate)
				if err != nil {
					return fmt.Errorf("sqlite: encode candidate: %w", err)
				}
				if _, err := tx.Exec(`INSERT INTO memory_candidates (owner_id, candidate_id, batch_id, payload_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`, string(s.ownerID), candidate.ID, completion.BatchID, payload, now, now); err != nil {
					return fmt.Errorf("sqlite: insert candidate: %w", err)
				}
			}
			var forgetGeneration int64
			if err := tx.QueryRow(`SELECT COALESCE(MAX(generation), 0) FROM memory_forget_fences WHERE owner_id = ?`, string(s.ownerID)).Scan(&forgetGeneration); err != nil {
				return fmt.Errorf("sqlite: read consolidation forget generation: %w", err)
			}
			jobID := newConsolidationJobID(completion.BatchID)
			snapshot, err := json.Marshal(consolidationJobSnapshot{BatchID: completion.BatchID, ForgetGeneration: forgetGeneration, MaxAttempts: snapshot.MaxAttempts})
			if err != nil {
				return fmt.Errorf("sqlite: encode consolidation job: %w", err)
			}
			if _, err := tx.Exec(`INSERT INTO memory_jobs (owner_id, job_id, kind, status, evidence_snapshot_json, created_at, updated_at) VALUES (?, ?, 'consolidate', 'queued', ?, ?, ?)`, string(s.ownerID), jobID, snapshot, now, now); err != nil {
				return fmt.Errorf("sqlite: create consolidation job: %w", err)
			}
			if _, err := tx.Exec(`UPDATE memory_extraction_progress SET reserved_batch_id = ?, updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND generation = ? AND reserved_batch_id = ?`, completion.BatchID, now, string(s.ownerID), sessionID, incarnation, progressGeneration, completion.JobID); err != nil {
				return fmt.Errorf("sqlite: hand off candidate reservation: %w", err)
			}
		} else {
			acknowledged, err := appendEvidenceRefs(tx, string(s.ownerID), sessionID, incarnation, evidence)
			if err != nil {
				return err
			}
			acknowledgedJSON, err := json.Marshal(acknowledged)
			if err != nil {
				return fmt.Errorf("sqlite: encode acknowledged evidence: %w", err)
			}
			if _, err := tx.Exec(`UPDATE memory_extraction_progress SET acknowledged_refs_json = ?, reserved_batch_id = '', updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND generation = ? AND reserved_batch_id = ?`, acknowledgedJSON, now, string(s.ownerID), sessionID, incarnation, progressGeneration, completion.JobID); err != nil {
				return fmt.Errorf("sqlite: acknowledge extraction evidence: %w", err)
			}
		}
		if err := chargeAttempt(ctx, tx, string(s.ownerID), completion.JobID, attempts, now); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE memory_jobs SET status = 'succeeded', updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'extract' AND status = 'running'`,
			now, string(s.ownerID), completion.JobID); err != nil {
			return fmt.Errorf("sqlite: complete extraction job: %w", err)
		}
		return nil
	})
}

func validateProviderInputLineage(providerInput, originals []EvidenceRef) error {
	allowed := make(map[EvidenceRef]struct{}, len(originals))
	for _, ref := range originals {
		allowed[ref] = struct{}{}
	}
	seen := make(map[EvidenceRef]struct{}, len(providerInput))
	for _, ref := range providerInput {
		if _, ok := allowed[ref]; !ok {
			return fmt.Errorf("sqlite: provider input is outside pinned originals: %w", memory.ErrInvalid)
		}
		if _, ok := seen[ref]; ok {
			return fmt.Errorf("sqlite: provider input contains duplicate evidence: %w", memory.ErrInvalid)
		}
		seen[ref] = struct{}{}
	}
	return nil
}

func hasRevokedEvidence(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, owner memory.OwnerID, sessionID, incarnation string, refs []EvidenceRef) (bool, error) {
	for _, ref := range refs {
		var revoked int
		if err := queryer.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
			string(owner), sessionID, incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
			return false, err
		}
		if revoked != 0 {
			return true, nil
		}
	}
	return false, nil
}

func cancelExtractionForRevokedEvidence(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, jobID string, snapshot extractionSnapshot, attempts int, dirtyGeneration, progressGeneration int64, now int64) error {
	if err := chargeAttempt(ctx, tx, string(owner), jobID, attempts, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = 'cancelled', reason_code = 'evidence_revoked', updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'extract' AND status = 'running'`, now, string(owner), jobID); err != nil {
		return err
	}
	nextGeneration := max(snapshot.Generation, dirtyGeneration, progressGeneration) + 1
	if _, err := tx.ExecContext(ctx, `UPDATE memory_dirty_sessions SET generation = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ?`, nextGeneration, string(owner), snapshot.SessionID, snapshot.Incarnation); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE memory_extraction_progress SET generation = ?, reserved_batch_id = '', updated_at = ? WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`, nextGeneration, now, string(owner), snapshot.SessionID, snapshot.Incarnation, jobID)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("sqlite: revoked extraction reservation changed: %w", memory.ErrConflict)
	}
	return nil
}

func (s *Store) ExtractionBudget(ctx context.Context, jobID string) (reservedTokens, chargedTokens int, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT budget_reserved, usage_tokens FROM memory_jobs WHERE owner_id = ? AND job_id = ?`,
		string(s.ownerID), jobID).Scan(&reservedTokens, &chargedTokens)
	if err != nil {
		return 0, 0, fmt.Errorf("sqlite: read extraction budget: %w", err)
	}
	return reservedTokens, chargedTokens, nil
}

func (s *Store) ExtractionProgress(ctx context.Context, sessionID, incarnation string) (ExtractionProgress, error) {
	var progress ExtractionProgress
	var acknowledged []byte
	err := s.db.QueryRowContext(ctx, `SELECT acknowledged_refs_json, reserved_batch_id, generation
		FROM memory_extraction_progress WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
		string(s.ownerID), sessionID, incarnation).Scan(&acknowledged, &progress.ReservedBatchID, &progress.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return progress, nil
	}
	if err != nil {
		return ExtractionProgress{}, fmt.Errorf("sqlite: read extraction progress: %w", err)
	}
	if err := json.Unmarshal(acknowledged, &progress.Acknowledged); err != nil {
		return ExtractionProgress{}, fmt.Errorf("sqlite: decode acknowledged evidence: %w", err)
	}
	return progress, nil
}

func (s *Store) FailExtraction(ctx context.Context, jobID, reason string, maxAttempts int, now, retryAt time.Time) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var attempts int
		var snapshotJSON []byte
		if err := tx.QueryRow(`SELECT attempts, evidence_snapshot_json FROM memory_jobs WHERE owner_id = ? AND job_id = ? AND kind = 'extract' AND status = 'running'`,
			string(s.ownerID), jobID).Scan(&attempts, &snapshotJSON); err != nil {
			return fmt.Errorf("sqlite: load failed extraction: %w", err)
		}
		var snapshot extractionSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return fmt.Errorf("sqlite: decode failed extraction snapshot: %w", err)
		}
		now = now.UTC()
		if err := chargeAttempt(ctx, tx, string(s.ownerID), jobID, attempts, now.Unix()); err != nil {
			return err
		}
		status := "retry_wait"
		if attempts >= maxAttempts {
			status = "failed"
		}
		retryDeadline := int64(0)
		if status == "retry_wait" {
			retryDeadline = retryAt.UTC().Unix()
			if retryAt.UTC().Nanosecond() > 0 {
				retryDeadline++
			}
		}
		if _, err := tx.Exec(`UPDATE memory_jobs SET status = ?, reason_code = ?, retry_at = ?, updated_at = ? WHERE owner_id = ? AND job_id = ? AND kind = 'extract' AND status = 'running'`,
			status, reason, retryDeadline, now.Unix(), string(s.ownerID), jobID); err != nil {
			return fmt.Errorf("sqlite: record extraction failure: %w", err)
		}
		if _, err := tx.Exec(`UPDATE memory_extraction_progress SET reserved_batch_id = '' WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`,
			string(s.ownerID), snapshot.SessionID, snapshot.Incarnation, jobID); err != nil {
			return fmt.Errorf("sqlite: release failed extraction reservation: %w", err)
		}
		return nil
	})
}

func recoverInterruptedExtractions(ctx context.Context, tx *sql.Tx, owner string, now int64) error {
	rows, err := tx.QueryContext(ctx, `SELECT job_id, status, attempts, evidence_snapshot_json FROM memory_jobs
		WHERE owner_id = ? AND kind = 'extract' AND status IN ('running', 'retry_wait')`, owner)
	if err != nil {
		return fmt.Errorf("sqlite: list interrupted extraction jobs: %w", err)
	}
	var interrupted []ExtractionJob
	for rows.Next() {
		var job ExtractionJob
		var snapshotJSON []byte
		if err := rows.Scan(&job.JobID, &job.Status, &job.Attempts, &snapshotJSON); err != nil {
			_ = rows.Close()
			return fmt.Errorf("sqlite: scan interrupted extraction job: %w", err)
		}
		var snapshot extractionSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			_ = rows.Close()
			return fmt.Errorf("sqlite: decode interrupted extraction snapshot: %w", err)
		}
		job.SessionID = snapshot.SessionID
		job.Incarnation = snapshot.Incarnation
		job.Generation = snapshot.Generation
		job.Evidence = snapshot.Evidence
		job.MaxAttempts = snapshot.MaxAttempts
		interrupted = append(interrupted, job)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("sqlite: iterate interrupted extraction jobs: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("sqlite: close interrupted extraction jobs: %w", err)
	}
	for _, job := range interrupted {
		status := job.Status
		if job.Attempts >= job.MaxAttempts {
			status = "failed"
		}
		if job.Status == "running" {
			if status != "failed" {
				status = "retry_wait"
			}
			if err := chargeAttempt(ctx, tx, owner, job.JobID, job.Attempts, now); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE memory_extraction_progress SET reserved_batch_id = '', updated_at = ?
				WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND reserved_batch_id = ?`,
				now, owner, job.SessionID, job.Incarnation, job.JobID); err != nil {
				return fmt.Errorf("sqlite: release interrupted extraction reservation: %w", err)
			}
		}
		if status != job.Status || job.Status == "running" {
			if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = ?, retry_at = 0, updated_at = ?
				WHERE owner_id = ? AND job_id = ? AND status = ?`, status, now, owner, job.JobID, job.Status); err != nil {
				return fmt.Errorf("sqlite: recover interrupted extraction job: %w", err)
			}
		}
	}
	return nil
}

func (s *Store) RecoverableExtractions(ctx context.Context, now time.Time) ([]ExtractionJob, error) {
	if err := s.writeTx(ctx, func(tx *sql.Tx) error {
		return recoverInterruptedExtractions(ctx, tx, string(s.ownerID), now.UTC().Unix())
	}); err != nil {
		return nil, fmt.Errorf("sqlite: recover interrupted extractions: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT job_id, status, attempts, retry_at, evidence_snapshot_json FROM memory_jobs
		WHERE owner_id = ? AND kind = 'extract' AND
		(status IN ('queued', 'running', 'failed') OR (status = 'retry_wait' AND retry_at <= ?)) ORDER BY created_at, job_id`,
		string(s.ownerID), now.UTC().Unix())
	if err != nil {
		return nil, fmt.Errorf("sqlite: list recoverable extractions: %w", err)
	}
	defer rows.Close()
	var jobs []ExtractionJob
	for rows.Next() {
		var job ExtractionJob
		var snapshotJSON []byte
		if err := rows.Scan(&job.JobID, &job.Status, &job.Attempts, &job.RetryAt, &snapshotJSON); err != nil {
			return nil, fmt.Errorf("sqlite: scan recoverable extraction: %w", err)
		}
		var snapshot extractionSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			return nil, fmt.Errorf("sqlite: decode recoverable extraction: %w", err)
		}
		job.SessionID = snapshot.SessionID
		job.Incarnation = snapshot.Incarnation
		job.Generation = snapshot.Generation
		job.Evidence = snapshot.Evidence
		job.MaxAttempts = snapshot.MaxAttempts
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate recoverable extractions: %w", err)
	}
	return jobs, nil
}

func chargeAttempt(ctx context.Context, tx *sql.Tx, owner, jobID string, attemptNo int, now int64) error {
	result, err := tx.ExecContext(ctx, `UPDATE memory_job_attempts SET status = 'charged', updated_at = ?
		WHERE owner_id = ? AND job_id = ? AND attempt_no = ? AND status = 'reserved'`, now, owner, jobID, attemptNo)
	if err != nil {
		return fmt.Errorf("sqlite: charge extraction attempt: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlite: verify extraction attempt charge: %w", err)
	}
	if changed != 1 {
		return fmt.Errorf("sqlite: extraction attempt budget is not reserved")
	}
	var usage int
	if err := tx.QueryRowContext(ctx, `SELECT SUM(reserved_tokens) FROM memory_job_attempts WHERE owner_id = ? AND job_id = ?`, owner, jobID).Scan(&usage); err != nil {
		return fmt.Errorf("sqlite: total extraction job charges: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET usage_tokens = ?, budget_reserved = 0 WHERE owner_id = ? AND job_id = ?`, usage, owner, jobID); err != nil {
		return fmt.Errorf("sqlite: persist extraction job charges: %w", err)
	}
	return nil
}

func sameEvidenceRefs(left, right []EvidenceRef) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func appendEvidenceRefs(tx *sql.Tx, owner, sessionID, incarnation string, refs []EvidenceRef) ([]EvidenceRef, error) {
	var raw []byte
	if err := tx.QueryRow(`SELECT acknowledged_refs_json FROM memory_extraction_progress WHERE owner_id = ? AND session_id = ? AND incarnation = ?`,
		owner, sessionID, incarnation).Scan(&raw); err != nil {
		return nil, fmt.Errorf("sqlite: read acknowledged evidence: %w", err)
	}
	var current []EvidenceRef
	if err := json.Unmarshal(raw, &current); err != nil {
		return nil, fmt.Errorf("sqlite: decode acknowledged evidence: %w", err)
	}
	seen := make(map[EvidenceRef]struct{}, len(current)+len(refs))
	for _, ref := range current {
		seen[ref] = struct{}{}
	}
	for _, ref := range refs {
		if _, ok := seen[ref]; !ok {
			current = append(current, ref)
			seen[ref] = struct{}{}
		}
	}
	return current, nil
}
