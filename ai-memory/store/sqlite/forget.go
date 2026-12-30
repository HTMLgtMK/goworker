package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func invalidateForgottenEvidenceWork(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, purgedItems []memory.Item, evidence []memory.EvidenceRef, now time.Time) error {
	batches, err := forgottenEvidenceBatches(ctx, tx, owner, evidence)
	if err != nil {
		return err
	}
	batchByID := make(map[string]forgottenCandidateBatch, len(batches))
	candidateIDs := make(map[string]struct{})
	for _, batch := range batches {
		batchByID[batch.BatchID] = batch
		ids, err := candidateIDsForBatch(ctx, tx, owner, batch.BatchID)
		if err != nil {
			return err
		}
		for _, id := range ids {
			candidateIDs[id] = struct{}{}
		}
	}
	purgedIDs := make(map[string]struct{}, len(purgedItems))
	for _, item := range purgedItems {
		purgedIDs[string(item.ID)] = struct{}{}
	}
	conflicts, err := forgottenConflicts(ctx, tx, owner, purgedIDs, evidence)
	if err != nil {
		return err
	}
	for _, conflict := range conflicts {
		candidateIDs[conflict.CandidateID] = struct{}{}
		if conflict.BatchID != "" && conflict.BatchStatus == "pending" {
			batchByID[conflict.BatchID] = forgottenCandidateBatch{
				BatchID: conflict.BatchID, SessionID: conflict.SessionID, Incarnation: conflict.Incarnation,
			}
		}
	}
	for _, batch := range batchByID {
		if err := replanConsolidationProgress(ctx, tx, owner, batch.SessionID, batch.Incarnation, batch.BatchID, now.UTC().Unix()); err != nil {
			return fmt.Errorf("sqlite: release forgotten consolidation reservation: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_candidate_batches SET status = 'invalidated', updated_at = ? WHERE owner_id = ? AND batch_id = ? AND status = 'pending'`, now.UTC().Unix(), string(owner), batch.BatchID); err != nil {
			return fmt.Errorf("sqlite: invalidate forgotten candidate batch: %w", err)
		}
		if err := cancelForgottenConsolidationJobs(ctx, tx, owner, batch.BatchID, now.UTC()); err != nil {
			return err
		}
	}
	for candidateID := range candidateIDs {
		if _, err := tx.ExecContext(ctx, `UPDATE memory_candidates SET disposition = 'invalidated', payload_json = '{}', reason_code = 'evidence_revoked', updated_at = ? WHERE owner_id = ? AND candidate_id = ?`,
			now.UTC().Unix(), string(owner), candidateID); err != nil {
			return fmt.Errorf("sqlite: purge forgotten candidate: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_conflicts SET status = 'dismissed', decision = 'dismiss', resolution = 'DISMISS', revision = revision + 1, source_refs_json = '[]', reason_code = 'evidence_revoked', updated_at = ?
			WHERE owner_id = ? AND candidate_id = ? AND status = 'open'`, now.UTC().Unix(), string(owner), candidateID); err != nil {
			return fmt.Errorf("sqlite: purge forgotten conflict: %w", err)
		}
	}
	return nil
}

type forgottenConflict struct {
	CandidateID string
	BatchID     string
	BatchStatus string
	SessionID   string
	Incarnation string
}

func forgottenConflicts(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, purgedIDs map[string]struct{}, evidence []memory.EvidenceRef) ([]forgottenConflict, error) {
	rows, err := tx.QueryContext(ctx, `SELECT c.candidate_id, c.target_item_id, c.source_refs_json, b.batch_id, b.status, b.session_id, b.incarnation
		FROM memory_conflicts c JOIN memory_candidates m ON m.owner_id = c.owner_id AND m.candidate_id = c.candidate_id
		JOIN memory_candidate_batches b ON b.owner_id = m.owner_id AND b.batch_id = m.batch_id
		WHERE c.owner_id = ? AND c.status = 'open'`, string(owner))
	if err != nil {
		return nil, fmt.Errorf("sqlite: list conflicts for forget: %w", err)
	}
	defer rows.Close()
	var affected []forgottenConflict
	for rows.Next() {
		var conflict forgottenConflict
		var targetID string
		var refsJSON []byte
		if err := rows.Scan(&conflict.CandidateID, &targetID, &refsJSON, &conflict.BatchID, &conflict.BatchStatus, &conflict.SessionID, &conflict.Incarnation); err != nil {
			return nil, fmt.Errorf("sqlite: scan conflict for forget: %w", err)
		}
		_, targetPurged := purgedIDs[targetID]
		var refs []ConsolidationSourceRef
		if err := json.Unmarshal(refsJSON, &refs); err != nil {
			return nil, fmt.Errorf("sqlite: decode conflict lineage for forget: %w", err)
		}
		if targetPurged || overlapsForgottenEvidence(conflict.SessionID, conflict.Incarnation, evidence, refs) {
			affected = append(affected, conflict)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate conflicts for forget: %w", err)
	}
	return affected, nil
}

func candidateIDsForBatch(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT candidate_id FROM memory_candidates WHERE owner_id = ? AND batch_id = ?`, string(owner), batchID)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list candidates for forget: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

type forgottenCandidateBatch struct {
	BatchID     string
	SessionID   string
	Incarnation string
}

type forgottenEvidenceIdentity struct {
	sessionID   string
	incarnation string
	messageID   string
	headOffset  int64
}

func collectForgottenLineage(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, target memory.Item) ([]memory.Item, []memory.EvidenceRef, error) {
	rows, err := tx.QueryContext(ctx, `SELECT owner_id, item_id, legacy_id, source_type, canonical_key, category, scope_kind, scope_id, content, value_json, tags_json, status, locked, revision, provenance_json, created_at, updated_at, valid_until
		FROM memory_items WHERE owner_id = ?`, string(owner))
	if err != nil {
		return nil, nil, fmt.Errorf("sqlite: list owner items for forget: %w", err)
	}
	items := make([]memory.Item, 0)
	for rows.Next() {
		item, err := scanItem(rows)
		if err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}

	purgeIDs := map[memory.ItemID]struct{}{target.ID: {}}
	refs := make(map[forgottenEvidenceIdentity]memory.EvidenceRef)
	addRefs := func(item memory.Item) error {
		for _, ref := range item.Evidence {
			if ref.Owner != owner {
				return fmt.Errorf("sqlite: item evidence belongs to another owner: %w", memory.ErrOwnerMismatch)
			}
			key := forgottenEvidenceIdentity{ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset}
			refs[key] = ref
		}
		return nil
	}
	if err := addRefs(target); err != nil {
		return nil, nil, err
	}
	for changed := true; changed; {
		changed = false
		for _, item := range items {
			if _, purging := purgeIDs[item.ID]; purging || !hasEvidenceIntersection(item.Evidence, refs) {
				continue
			}
			if err := addRefs(item); err != nil {
				return nil, nil, err
			}
			purgeIDs[item.ID] = struct{}{}
			changed = true
		}
	}
	purge := make([]memory.Item, 0, len(purgeIDs))
	for _, item := range items {
		if _, ok := purgeIDs[item.ID]; ok {
			purge = append(purge, item)
		}
	}
	evidence := make([]memory.EvidenceRef, 0, len(refs))
	for _, ref := range refs {
		evidence = append(evidence, ref)
	}
	return purge, evidence, nil
}

func hasEvidenceIntersection(evidence []memory.EvidenceRef, refs map[forgottenEvidenceIdentity]memory.EvidenceRef) bool {
	for _, ref := range evidence {
		if _, found := refs[forgottenEvidenceIdentity{ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset}]; found {
			return true
		}
	}
	return false
}

func forgottenEvidenceBatches(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, evidence []memory.EvidenceRef) ([]forgottenCandidateBatch, error) {
	rows, err := tx.QueryContext(ctx, `SELECT batch_id, session_id, incarnation, original_refs_json, provider_input_lineage_json
		FROM memory_candidate_batches WHERE owner_id = ? AND status = 'pending'`, string(owner))
	if err != nil {
		return nil, fmt.Errorf("sqlite: list pending candidate batches for forget: %w", err)
	}
	defer rows.Close()
	var batches []forgottenCandidateBatch
	for rows.Next() {
		var batch forgottenCandidateBatch
		var originalsJSON, providerJSON []byte
		if err := rows.Scan(&batch.BatchID, &batch.SessionID, &batch.Incarnation, &originalsJSON, &providerJSON); err != nil {
			return nil, fmt.Errorf("sqlite: scan pending candidate batch for forget: %w", err)
		}
		for _, encoded := range [][]byte{originalsJSON, providerJSON} {
			var refs []ConsolidationSourceRef
			if err := json.Unmarshal(encoded, &refs); err != nil {
				return nil, fmt.Errorf("sqlite: decode candidate lineage for forget: %w", err)
			}
			if overlapsForgottenEvidence(batch.SessionID, batch.Incarnation, evidence, refs) {
				batches = append(batches, batch)
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate candidate batches for forget: %w", err)
	}
	return batches, nil
}

func overlapsForgottenEvidence(sessionID, incarnation string, evidence []memory.EvidenceRef, refs []ConsolidationSourceRef) bool {
	for _, evidenceRef := range evidence {
		if evidenceRef.SessionID != sessionID || evidenceRef.Incarnation != incarnation {
			continue
		}
		for _, ref := range refs {
			if ref.SessionID == evidenceRef.SessionID && ref.Incarnation == evidenceRef.Incarnation &&
				ref.MessageID == evidenceRef.MessageID && ref.HeadOffset == evidenceRef.HeadOffset {
				return true
			}
		}
	}
	return false
}

func cancelForgottenConsolidationJobs(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, batchID string, now time.Time) error {
	rows, err := tx.QueryContext(ctx, `SELECT job_id, status, attempts, evidence_snapshot_json FROM memory_jobs
		WHERE owner_id = ? AND kind = 'consolidate' AND status IN ('queued', 'running', 'retry_wait')`, string(owner))
	if err != nil {
		return fmt.Errorf("sqlite: list consolidation jobs for forget: %w", err)
	}
	type job struct {
		id       string
		status   string
		attempts int
	}
	var affected []job
	for rows.Next() {
		var current job
		var snapshotJSON []byte
		if err := rows.Scan(&current.id, &current.status, &current.attempts, &snapshotJSON); err != nil {
			_ = rows.Close()
			return fmt.Errorf("sqlite: scan consolidation job for forget: %w", err)
		}
		var snapshot consolidationJobSnapshot
		if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
			_ = rows.Close()
			return fmt.Errorf("sqlite: decode consolidation job for forget: %w", err)
		}
		if snapshot.BatchID == batchID {
			affected = append(affected, current)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("sqlite: iterate consolidation jobs for forget: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("sqlite: close consolidation jobs for forget: %w", err)
	}
	for _, current := range affected {
		if current.status == "running" && current.attempts > 0 {
			if err := chargeAttempt(ctx, tx, string(owner), current.id, current.attempts, now.Unix()); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET status = 'cancelled', reason_code = 'evidence_revoked', retry_at = 0, updated_at = ?
			WHERE owner_id = ? AND job_id = ? AND kind = 'consolidate' AND status IN ('queued', 'running', 'retry_wait')`,
			now.Unix(), string(owner), current.id); err != nil {
			return fmt.Errorf("sqlite: cancel forgotten consolidation job: %w", err)
		}
	}
	return nil
}
