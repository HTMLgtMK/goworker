package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func (s *Store) ListRevisions(ctx context.Context, itemID memory.ItemID, after memory.Revision, limit int) ([]memory.Item, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("sqlite: begin revision read: %w", err)
	}
	defer tx.Rollback()
	if _, err := getItem(ctx, tx, s.ownerID, itemID); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT revision, category, scope_kind, scope_id, canonical_key, content,
		value_json, tags_json, status, locked, provenance_json, created_at
		FROM memory_revisions WHERE owner_id = ? AND item_id = ? AND revision > ?
		ORDER BY revision LIMIT ?`, string(s.ownerID), string(itemID), int64(after), limit)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list item revisions: %w", err)
	}
	defer rows.Close()
	items := make([]memory.Item, 0)
	for rows.Next() {
		var item memory.Item
		var revision int64
		var category, scopeKind, scopeID, key, content, status string
		var value, tagsJSON, provenance []byte
		var locked int
		var createdAt int64
		if err := rows.Scan(&revision, &category, &scopeKind, &scopeID, &key, &content, &value, &tagsJSON, &status, &locked, &provenance, &createdAt); err != nil {
			return nil, fmt.Errorf("sqlite: scan item revision: %w", err)
		}
		item.Owner = s.ownerID
		item.ID = itemID
		item.Revision = memory.Revision(revision)
		item.Category = memory.Category(category)
		item.Scope = memory.Scope{Kind: memory.ScopeKind(scopeKind), ID: scopeID}
		item.Key = key
		item.Content = content
		item.Value = append([]byte(nil), value...)
		item.Status = memory.ItemStatus(status)
		item.Locked = locked == 1
		item.CreatedAt = fromUnixNano(createdAt)
		item.UpdatedAt = item.CreatedAt
		if err := json.Unmarshal(tagsJSON, &item.Tags); err != nil {
			return nil, fmt.Errorf("sqlite: decode revision tags: %w", err)
		}
		if err := json.Unmarshal(provenance, &item.Evidence); err != nil {
			return nil, fmt.Errorf("sqlite: decode revision evidence: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate item revisions: %w", err)
	}
	return items, nil
}

func (s *Store) ListConflicts(ctx context.Context, query memory.ConflictQuery) ([]memory.Conflict, error) {
	statement := `SELECT conflict_id, candidate_id, target_item_id, expected_revision, source_refs_json, reason_code, status, decision, revision, resolution, created_at, updated_at
		FROM memory_conflicts WHERE owner_id = ?`
	args := []any{string(s.ownerID)}
	if query.Status != "" {
		statement += ` AND status = ?`
		args = append(args, string(query.Status))
	}
	if query.AfterID != "" {
		statement += ` AND conflict_id > ?`
		args = append(args, query.AfterID)
	}
	statement += ` ORDER BY conflict_id LIMIT ?`
	args = append(args, query.Limit)
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list memory conflicts: %w", err)
	}
	defer rows.Close()
	conflicts := make([]memory.Conflict, 0)
	for rows.Next() {
		conflict, err := scanConflict(rows, s.ownerID)
		if err != nil {
			return nil, err
		}
		conflicts = append(conflicts, conflict)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate memory conflicts: %w", err)
	}
	return conflicts, nil
}

func (s *Store) GetConflict(ctx context.Context, id string) (memory.Conflict, error) {
	if id == "" {
		return memory.Conflict{}, fmt.Errorf("sqlite: conflict ID is required: %w", memory.ErrInvalid)
	}
	return getConflict(ctx, s.db, s.ownerID, id)
}

func (s *Store) ResolveConflict(ctx context.Context, input memory.ResolveConflictInput) (memory.Conflict, error) {
	if input.ConflictID == "" || input.ExpectedConflictRevision == 0 {
		return memory.Conflict{}, fmt.Errorf("sqlite: conflict ID and expected revision are required: %w", memory.ErrInvalid)
	}
	var resolved memory.Conflict
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		current, err := getConflict(ctx, tx, s.ownerID, input.ConflictID)
		if err != nil {
			return err
		}
		if current.Status != memory.ConflictOpen || current.Revision != input.ExpectedConflictRevision {
			return fmt.Errorf("sqlite: conflict revision is stale: %w", memory.ErrConflict)
		}
		var target memory.Item
		if current.TargetID != "" {
			if input.ExpectedTargetRevision == 0 || input.ExpectedTargetRevision != current.ExpectedTargetRevision {
				return fmt.Errorf("sqlite: conflict target revision does not match: %w", memory.ErrConflict)
			}
			target, err = getItem(ctx, tx, s.ownerID, current.TargetID)
			if err != nil {
				return fmt.Errorf("sqlite: conflict target is unavailable: %w", memory.ErrConflict)
			}
			if target.Revision != input.ExpectedTargetRevision {
				return fmt.Errorf("sqlite: conflict target revision is stale: %w", memory.ErrConflict)
			}
		} else if input.ExpectedTargetRevision != 0 {
			return fmt.Errorf("sqlite: conflict has no target revision: %w", memory.ErrInvalid)
		}

		decision := ""
		status := memory.ConflictResolved
		switch input.Resolution {
		case memory.ConflictKeepExisting:
			decision = "defer"
		case memory.ConflictDismiss:
			decision = "dismiss"
			status = memory.ConflictDismissed
		case memory.ConflictAcceptCandidate, memory.ConflictMerge:
			if input.Input == nil {
				return fmt.Errorf("sqlite: accepted conflict resolution requires an item value: %w", memory.ErrInvalid)
			}
			if err := validateManualInput(*input.Input); err != nil {
				return err
			}
			if err := applyConflictResolution(ctx, tx, s.ownerID, current, target, input); err != nil {
				return err
			}
			decision = "apply"
		default:
			return fmt.Errorf("sqlite: unsupported conflict resolution: %w", memory.ErrInvalid)
		}
		resolved = current
		resolved.Status = status
		resolved.Resolution = input.Resolution
		resolved.Revision++
		resolved.UpdatedAt = time.Now().UTC()
		result, err := tx.ExecContext(ctx, `UPDATE memory_conflicts SET status = ?, decision = ?, resolution = ?, revision = ?, updated_at = ?
			WHERE owner_id = ? AND conflict_id = ? AND status = 'open' AND revision = ?`,
			string(status), decision, string(input.Resolution), int64(resolved.Revision), resolved.UpdatedAt.Unix(), string(s.ownerID), input.ConflictID, int64(input.ExpectedConflictRevision))
		if err != nil {
			return fmt.Errorf("sqlite: update resolved conflict: %w", err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if rows != 1 {
			return fmt.Errorf("sqlite: conflict changed during resolution: %w", memory.ErrConflict)
		}
		return writeAudit(ctx, tx, s.ownerID, "conflict_resolve", input.ConflictID, revisionPointer(input.ExpectedConflictRevision), revisionPointer(resolved.Revision), string(input.Resolution))
	})
	if err != nil {
		return memory.Conflict{}, err
	}
	return resolved, nil
}

func applyConflictResolution(ctx context.Context, tx *sql.Tx, owner memory.OwnerID, conflict memory.Conflict, target memory.Item, input memory.ResolveConflictInput) error {
	refs := make([]memory.EvidenceRef, 0, len(conflict.SourceRefs))
	for _, ref := range conflict.SourceRefs {
		refs = append(refs, memory.EvidenceRef{
			Owner: owner, SessionID: ref.SessionID, Incarnation: ref.Incarnation,
			MessageID: ref.MessageID, HeadOffset: ref.HeadOffset,
		})
	}
	if err := validateUnrevokedEvidence(ctx, tx, owner, refs); err != nil {
		return err
	}
	manual := *input.Input
	if conflict.TargetID != "" {
		if manual.Key != target.Key || manual.Category != target.Category || manual.Scope != target.Scope {
			return fmt.Errorf("sqlite: conflict resolution cannot change target identity: %w", memory.ErrInvalid)
		}
		updated := target
		updated.Content = manual.Content
		updated.Value = append(json.RawMessage(nil), manual.Value...)
		updated.Tags = append([]string(nil), manual.Tags...)
		updated.Evidence = append(updated.Evidence, refs...)
		updated.Revision++
		updated.UpdatedAt = nextTimestamp(target.UpdatedAt)
		if updated.Category == memory.CategoryTask {
			value, err := mergeTaskState(updated.Value, taskStateFromValue(target.Value))
			if err != nil {
				return err
			}
			updated.Value = value
		}
		if err := updateItem(ctx, tx, updated, target.Revision); err != nil {
			return err
		}
		if err := persistConsolidationProvenance(ctx, tx, updated); err != nil {
			return err
		}
		if err := insertRevision(ctx, tx, updated, "conflict_resolution"); err != nil {
			return err
		}
		return writeAudit(ctx, tx, owner, "conflict_apply", string(target.ID), revisionPointer(target.Revision), revisionPointer(updated.Revision), string(input.Resolution))
	}
	item, taskState, err := newConsolidatedItem(owner, manual, refs, time.Now().UTC())
	if err != nil {
		return err
	}
	if err := ensureConsolidationCreateAvailable(ctx, tx, item, item.CreatedAt); err != nil {
		return err
	}
	provenance, err := json.Marshal(item.Evidence)
	if err != nil {
		return fmt.Errorf("sqlite: encode conflict provenance: %w", err)
	}
	if err := insertItem(ctx, tx, item, taskState, provenance); err != nil {
		return err
	}
	return writeAudit(ctx, tx, owner, "conflict_apply", string(item.ID), nil, revisionPointer(item.Revision), string(input.Resolution))
}

func validateUnrevokedEvidence(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, owner memory.OwnerID, refs []memory.EvidenceRef) error {
	for _, ref := range refs {
		var revoked int
		if err := queryer.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM memory_revoked_evidence WHERE owner_id = ? AND session_id = ? AND incarnation = ? AND message_id = ? AND head_offset = ?)`,
			string(owner), ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset).Scan(&revoked); err != nil {
			return fmt.Errorf("sqlite: check conflict evidence revocation: %w", err)
		}
		if revoked != 0 {
			return fmt.Errorf("sqlite: conflict evidence was forgotten: %w", memory.ErrConflict)
		}
	}
	return nil
}

func getConflict(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, owner memory.OwnerID, id string) (memory.Conflict, error) {
	conflict, err := scanConflict(queryer.QueryRowContext(ctx, `SELECT conflict_id, candidate_id, target_item_id, expected_revision, source_refs_json, reason_code, status, decision, revision, resolution, created_at, updated_at
		FROM memory_conflicts WHERE owner_id = ? AND conflict_id = ?`, string(owner), id), owner)
	if err == sql.ErrNoRows {
		return memory.Conflict{}, fmt.Errorf("sqlite: conflict %q: %w", id, memory.ErrNotFound)
	}
	return conflict, err
}

func scanConflict(scanner interface{ Scan(...any) error }, owner memory.OwnerID) (memory.Conflict, error) {
	var conflict memory.Conflict
	var targetID sql.NullString
	var targetRevision sql.NullInt64
	var sourceJSON []byte
	var status, decision, resolution string
	var revision int64
	var createdAt, updatedAt int64
	if err := scanner.Scan(&conflict.ID, &conflict.CandidateID, &targetID, &targetRevision, &sourceJSON, &conflict.ReasonCode,
		&status, &decision, &revision, &resolution, &createdAt, &updatedAt); err != nil {
		return memory.Conflict{}, err
	}
	if targetID.Valid {
		conflict.TargetID = memory.ItemID(targetID.String)
	}
	if targetRevision.Valid {
		conflict.ExpectedTargetRevision = memory.Revision(targetRevision.Int64)
	}
	conflict.Status = memory.ConflictStatus(status)
	conflict.Revision = memory.Revision(revision)
	conflict.Resolution = memory.ConflictResolution(resolution)
	if conflict.Resolution == "" {
		switch decision {
		case "apply":
			conflict.Resolution = memory.ConflictAcceptCandidate
		case "defer":
			conflict.Resolution = memory.ConflictKeepExisting
		case "dismiss":
			conflict.Resolution = memory.ConflictDismiss
		}
	}
	var refs []ConsolidationSourceRef
	if err := json.Unmarshal(sourceJSON, &refs); err != nil {
		return memory.Conflict{}, fmt.Errorf("sqlite: decode conflict source references: %w", err)
	}
	conflict.SourceRefs = make([]memory.EvidenceRef, 0, len(refs))
	for _, ref := range refs {
		conflict.SourceRefs = append(conflict.SourceRefs, memory.EvidenceRef{
			Owner: owner, SessionID: ref.SessionID, Incarnation: ref.Incarnation,
			MessageID: ref.MessageID, HeadOffset: ref.HeadOffset,
		})
	}
	conflict.CreatedAt = time.Unix(createdAt, 0).UTC()
	conflict.UpdatedAt = time.Unix(updatedAt, 0).UTC()
	return conflict, nil
}

var _ memory.ConflictStore = (*Store)(nil)
