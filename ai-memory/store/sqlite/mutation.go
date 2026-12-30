package sqlite

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func (s *Store) Remember(ctx context.Context, input memory.ManualInput) (memory.Item, error) {
	if err := validateManualInput(input); err != nil {
		return memory.Item{}, err
	}
	itemID, err := newSQLiteID("m_")
	if err != nil {
		return memory.Item{}, err
	}
	now := time.Now().UTC()
	item := memory.Item{
		Owner:     s.ownerID,
		ID:        memory.ItemID(itemID),
		Key:       input.Key,
		Category:  input.Category,
		Scope:     input.Scope,
		Content:   input.Content,
		Value:     append(json.RawMessage(nil), input.Value...),
		Tags:      append([]string(nil), input.Tags...),
		Status:    memory.ItemActive,
		Revision:  1,
		CreatedAt: now,
		UpdatedAt: now,
	}
	var taskState any
	if item.Category == memory.CategoryTask {
		item.Value, err = mergeTaskState(item.Value, "open")
		if err != nil {
			return memory.Item{}, err
		}
		taskState = "open"
	}
	if err := s.writeTx(ctx, func(tx *sql.Tx) error {
		if err := ensureNoActiveKeyConflict(ctx, tx, item); err != nil {
			return err
		}
		if err := insertItem(ctx, tx, item, taskState, nil); err != nil {
			return err
		}
		identityKey := forgetIdentityKey(s.ownerID, item.Scope, item.Category, item.Key, string(item.ID))
		if _, err := tx.ExecContext(ctx, `UPDATE memory_forget_fences SET reauthorized = 1 WHERE owner_id = ? AND identity_key = ? AND scope_kind = ? AND scope_id = ? AND category = ?`,
			string(s.ownerID), identityKey, string(item.Scope.Kind), item.Scope.ID, string(item.Category)); err != nil {
			return fmt.Errorf("sqlite: authorize explicit remembered identity: %w", err)
		}
		return writeAudit(ctx, tx, s.ownerID, "remember", string(item.ID), nil, revisionPointer(item.Revision), "manual_remember")
	}); err != nil {
		return memory.Item{}, err
	}
	return item, nil
}

func (s *Store) Update(ctx context.Context, input memory.UpdateInput) (memory.Item, error) {
	if err := validateManualInput(input.ManualInput); err != nil {
		return memory.Item{}, err
	}
	if strings.TrimSpace(string(input.ItemID)) == "" || input.ExpectedRevision == 0 {
		return memory.Item{}, fmt.Errorf("sqlite: item ID and expected revision are required: %w", memory.ErrInvalid)
	}
	var updated memory.Item
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		current, err := getItem(ctx, tx, s.ownerID, input.ItemID)
		if err != nil {
			return err
		}
		if current.Revision != input.ExpectedRevision {
			return fmt.Errorf("sqlite: item revision is %d, expected %d: %w", current.Revision, input.ExpectedRevision, memory.ErrConflict)
		}
		if current.Key != input.Key || current.Category != input.Category || current.Scope != input.Scope {
			return fmt.Errorf("sqlite: item identity cannot be changed: %w", memory.ErrInvalid)
		}
		if err := ensureNoActiveKeyConflict(ctx, tx, memory.Item{
			Owner: current.Owner, ID: current.ID, Key: input.Key, Category: input.Category, Scope: input.Scope, Status: current.Status,
		}); err != nil {
			return err
		}
		updatedAt := time.Now().UTC()
		if !updatedAt.After(current.UpdatedAt) {
			updatedAt = current.UpdatedAt.Add(time.Nanosecond)
		}
		updated = current
		updated.Content = input.Content
		updated.Value = append(json.RawMessage(nil), input.Value...)
		updated.Tags = append([]string(nil), input.Tags...)
		updated.Revision++
		updated.UpdatedAt = updatedAt
		if updated.Category == memory.CategoryTask {
			state := taskStateFromValue(current.Value)
			updated.Value, err = mergeTaskState(updated.Value, state)
			if err != nil {
				return err
			}
		}
		if err := updateItem(ctx, tx, updated, current.Revision); err != nil {
			return err
		}
		if err := insertRevision(ctx, tx, updated, "manual_update"); err != nil {
			return err
		}
		if err := writeAudit(ctx, tx, s.ownerID, "update", string(updated.ID), revisionPointer(current.Revision), revisionPointer(updated.Revision), "manual_update"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return memory.Item{}, err
	}
	return updated, nil
}

func (s *Store) Archive(ctx context.Context, itemID memory.ItemID, expected memory.Revision) (memory.Item, error) {
	if strings.TrimSpace(string(itemID)) == "" || expected == 0 {
		return memory.Item{}, fmt.Errorf("sqlite: item ID and expected revision are required: %w", memory.ErrInvalid)
	}
	var archived memory.Item
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		current, err := getItem(ctx, tx, s.ownerID, itemID)
		if err != nil {
			return err
		}
		if current.Revision != expected {
			return fmt.Errorf("sqlite: item revision is %d, expected %d: %w", current.Revision, expected, memory.ErrConflict)
		}
		archived = current
		archived.Status = memory.ItemArchived
		if archived.Category == memory.CategoryTask {
			archived.Value, err = mergeTaskState(archived.Value, "closed")
			if err != nil {
				return err
			}
		}
		archived.Revision++
		archived.UpdatedAt = nextTimestamp(current.UpdatedAt)
		if err := updateItem(ctx, tx, archived, current.Revision); err != nil {
			return err
		}
		if err := insertRevision(ctx, tx, archived, "manual_archive"); err != nil {
			return err
		}
		return writeAudit(ctx, tx, s.ownerID, "archive", string(itemID), revisionPointer(current.Revision), revisionPointer(archived.Revision), "manual_archive")
	})
	if err != nil {
		return memory.Item{}, err
	}
	return archived, nil
}

func (s *Store) Forget(ctx context.Context, itemID memory.ItemID, expected memory.Revision) error {
	if strings.TrimSpace(string(itemID)) == "" || expected == 0 {
		return fmt.Errorf("sqlite: item ID and expected revision are required: %w", memory.ErrInvalid)
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		item, err := getItem(ctx, tx, s.ownerID, itemID)
		if err != nil {
			return err
		}
		if item.Revision != expected {
			return fmt.Errorf("sqlite: item revision is %d, expected %d: %w", item.Revision, expected, memory.ErrConflict)
		}
		purge, evidence, err := collectForgottenLineage(ctx, tx, s.ownerID, item)
		if err != nil {
			return err
		}
		generation, err := nextForgetGeneration(ctx, tx, s.ownerID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, forgotten := range purge {
			identityKey := forgetIdentityKey(s.ownerID, forgotten.Scope, forgotten.Category, forgotten.Key, string(forgotten.ID))
			if _, err := tx.ExecContext(ctx, `INSERT INTO memory_forget_fences (owner_id, identity_key, scope_kind, scope_id, category, generation, created_at, reauthorized) VALUES (?, ?, ?, ?, ?, ?, ?, 0) ON CONFLICT(owner_id, identity_key, scope_kind, scope_id, category) DO UPDATE SET generation = excluded.generation, created_at = excluded.created_at, reauthorized = 0`, string(s.ownerID), identityKey, string(forgotten.Scope.Kind), forgotten.Scope.ID, string(forgotten.Category), generation, now.UnixNano()); err != nil {
				return fmt.Errorf("sqlite: write forget fence: %w", err)
			}
		}
		for _, ref := range evidence {
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO memory_revoked_evidence (owner_id, session_id, incarnation, message_id, head_offset, generation) VALUES (?, ?, ?, ?, ?, ?)`, string(s.ownerID), ref.SessionID, ref.Incarnation, ref.MessageID, ref.HeadOffset, generation); err != nil {
				return fmt.Errorf("sqlite: revoke forgotten evidence: %w", err)
			}
		}
		if err := invalidateForgottenEvidenceWork(ctx, tx, s.ownerID, purge, evidence, now); err != nil {
			return err
		}
		for _, forgotten := range purge {
			operation, reason := "forget_derived", "derived_evidence_revoked"
			if forgotten.ID == item.ID {
				operation, reason = "forget", "manual_forget"
			}
			if err := writeAudit(ctx, tx, s.ownerID, operation, string(forgotten.ID), revisionPointer(forgotten.Revision), nil, reason); err != nil {
				return err
			}
			result, err := tx.ExecContext(ctx, `DELETE FROM memory_items WHERE owner_id = ? AND item_id = ? AND revision = ?`, string(s.ownerID), string(forgotten.ID), forgotten.Revision)
			if err != nil {
				return fmt.Errorf("sqlite: purge forgotten item: %w", err)
			}
			rows, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("sqlite: inspect forgotten item purge: %w", err)
			}
			if rows != 1 {
				return fmt.Errorf("sqlite: forgotten item changed during purge: %w", memory.ErrConflict)
			}
		}
		return nil
	})
}

func (s *Store) Get(ctx context.Context, itemID memory.ItemID) (memory.Item, error) {
	if strings.TrimSpace(string(itemID)) == "" {
		return memory.Item{}, fmt.Errorf("sqlite: item ID is required: %w", memory.ErrInvalid)
	}
	return getItem(ctx, s.db, s.ownerID, itemID)
}

func (s *Store) Search(ctx context.Context, query memory.SearchQuery) ([]memory.Item, error) {
	if err := query.Scope.Validate(); err != nil {
		return nil, err
	}
	for _, category := range query.Categories {
		if err := category.Validate(); err != nil {
			return nil, err
		}
	}
	limit := query.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	statement := `SELECT owner_id, item_id, legacy_id, source_type, canonical_key, category, scope_kind, scope_id, content, value_json, tags_json, status, locked, revision, provenance_json, created_at, updated_at, valid_until FROM memory_items WHERE owner_id = ? AND scope_kind = ? AND scope_id = ? AND (valid_until IS NULL OR valid_until > ?)`
	args := []any{string(s.ownerID), string(query.Scope.Kind), query.Scope.ID, time.Now().UTC().UnixNano()}
	if query.IncludeHistory {
		statement += ` AND (status = 'active' OR (category = 'task' AND status = 'archived'))`
	} else {
		statement += ` AND status = 'active'`
	}
	if len(query.Categories) > 0 {
		placeholders := make([]string, 0, len(query.Categories))
		for _, category := range query.Categories {
			placeholders = append(placeholders, "?")
			args = append(args, string(category))
		}
		statement += ` AND category IN (` + strings.Join(placeholders, ",") + `)`
	}
	statement += ` ORDER BY updated_at DESC, item_id LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: search memory items: %w", err)
	}
	defer rows.Close()
	items := make([]memory.Item, 0)
	for rows.Next() {
		item, err := scanItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate memory search: %w", err)
	}
	return items, nil
}

func validateManualInput(input memory.ManualInput) error {
	if err := input.Scope.Validate(); err != nil {
		return err
	}
	if err := input.Category.Validate(); err != nil {
		return err
	}
	if input.Category == memory.CategoryLegacy {
		return fmt.Errorf("sqlite: legacy items are import-only: %w", memory.ErrInvalid)
	}
	return nil
}

func ensureNoActiveKeyConflict(ctx context.Context, tx *sql.Tx, item memory.Item) error {
	if item.Key == "" || item.Status != memory.ItemActive {
		return nil
	}
	var existingID string
	err := tx.QueryRowContext(ctx, `SELECT item_id FROM memory_items WHERE owner_id = ? AND scope_kind = ? AND scope_id = ? AND category = ? AND canonical_key = ? AND status IN ('active', 'disputed') AND item_id <> ? LIMIT 1`, string(item.Owner), string(item.Scope.Kind), item.Scope.ID, string(item.Category), item.Key, string(item.ID)).Scan(&existingID)
	if err == nil {
		return fmt.Errorf("sqlite: canonical key %q already exists: %w", item.Key, memory.ErrConflict)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("sqlite: check canonical key uniqueness: %w", err)
	}
	return nil
}

func insertItem(ctx context.Context, tx *sql.Tx, item memory.Item, taskState any, provenance []byte) error {
	if provenance == nil {
		provenance = []byte("[]")
	}
	tags, err := json.Marshal(item.Tags)
	if err != nil {
		return fmt.Errorf("sqlite: encode item tags: %w", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_items (
		owner_id, item_id, legacy_id, source_type, canonical_key, category, scope_kind, scope_id,
		content, value_json, tags_json, status, task_state, locked, revision, provenance_json,
		created_at, updated_at, valid_until
	) VALUES (?, ?, '', 'manual', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(item.Owner), string(item.ID), item.Key, string(item.Category), string(item.Scope.Kind), item.Scope.ID,
		item.Content, nullableBytes(item.Value), tags, string(item.Status), taskState, boolInt(item.Locked), int64(item.Revision),
		provenance, item.CreatedAt.UTC().UnixNano(), item.UpdatedAt.UTC().UnixNano(), nullableTime(item.ValidUntil))
	if err != nil {
		return fmt.Errorf("sqlite: insert memory item: %w", err)
	}
	return insertRevision(ctx, tx, item, "manual_remember")
}

func updateItem(ctx context.Context, tx *sql.Tx, item memory.Item, expected memory.Revision) error {
	tags, err := json.Marshal(item.Tags)
	if err != nil {
		return fmt.Errorf("sqlite: encode item tags: %w", err)
	}
	var taskState any
	if item.Category == memory.CategoryTask {
		taskState = taskStateFromValue(item.Value)
	}
	result, err := tx.ExecContext(ctx, `UPDATE memory_items SET content = ?, value_json = ?, tags_json = ?, status = ?, task_state = ?, revision = ?, updated_at = ? WHERE owner_id = ? AND item_id = ? AND revision = ?`,
		item.Content, nullableBytes(item.Value), tags, string(item.Status), taskState, int64(item.Revision), item.UpdatedAt.UTC().UnixNano(), string(item.Owner), string(item.ID), int64(expected))
	if err != nil {
		return fmt.Errorf("sqlite: update memory item: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlite: inspect updated item: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("sqlite: item changed during update: %w", memory.ErrConflict)
	}
	return nil
}

func insertRevision(ctx context.Context, tx *sql.Tx, item memory.Item, reason string) error {
	tags, err := json.Marshal(item.Tags)
	if err != nil {
		return fmt.Errorf("sqlite: encode revision tags: %w", err)
	}
	if item.Evidence == nil {
		item.Evidence = []memory.EvidenceRef{}
	}
	evidence, err := json.Marshal(item.Evidence)
	if err != nil {
		return fmt.Errorf("sqlite: encode revision evidence: %w", err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_revisions (
		owner_id, item_id, revision, category, scope_kind, scope_id, canonical_key, content,
		value_json, tags_json, status, locked, provenance_json, reason_code, created_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(item.Owner), string(item.ID), int64(item.Revision), string(item.Category), string(item.Scope.Kind), item.Scope.ID,
		item.Key, item.Content, nullableBytes(item.Value), tags, string(item.Status), boolInt(item.Locked), evidence, reason, item.UpdatedAt.UTC().UnixNano())
	if err != nil {
		return fmt.Errorf("sqlite: append memory revision: %w", err)
	}
	return nil
}

func getItem(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, ownerID memory.OwnerID, itemID memory.ItemID) (memory.Item, error) {
	row := queryer.QueryRowContext(ctx, `SELECT owner_id, item_id, legacy_id, source_type, canonical_key, category, scope_kind, scope_id, content, value_json, tags_json, status, locked, revision, provenance_json, created_at, updated_at, valid_until FROM memory_items WHERE owner_id = ? AND item_id = ?`, string(ownerID), string(itemID))
	item, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return memory.Item{}, fmt.Errorf("sqlite: item %q: %w", itemID, memory.ErrNotFound)
	}
	return item, err
}

func scanItem(scanner interface{ Scan(...any) error }) (memory.Item, error) {
	var item memory.Item
	var ownerID, itemID, legacyID, sourceType, key, category, scopeKind, scopeID, content, status string
	var value, tagsJSON, provenance []byte
	var locked int
	var revision, createdAt, updatedAt int64
	var validUntil sql.NullInt64
	if err := scanner.Scan(&ownerID, &itemID, &legacyID, &sourceType, &key, &category, &scopeKind, &scopeID, &content, &value, &tagsJSON, &status, &locked, &revision, &provenance, &createdAt, &updatedAt, &validUntil); err != nil {
		return memory.Item{}, err
	}
	item.Owner = memory.OwnerID(ownerID)
	item.ID = memory.ItemID(itemID)
	item.Key = key
	item.Category = memory.Category(category)
	item.Scope = memory.Scope{Kind: memory.ScopeKind(scopeKind), ID: scopeID}
	item.Content = content
	item.Value = append(json.RawMessage(nil), value...)
	item.Status = memory.ItemStatus(status)
	item.Locked = locked == 1
	item.Revision = memory.Revision(revision)
	item.CreatedAt = fromUnixNano(createdAt)
	item.UpdatedAt = fromUnixNano(updatedAt)
	if validUntil.Valid {
		value := fromUnixNano(validUntil.Int64)
		item.ValidUntil = &value
	}
	if err := json.Unmarshal(tagsJSON, &item.Tags); err != nil {
		return memory.Item{}, fmt.Errorf("sqlite: decode item tags: %w", err)
	}
	if len(provenance) > 0 {
		if err := json.Unmarshal(provenance, &item.Evidence); err != nil {
			return memory.Item{}, fmt.Errorf("sqlite: decode item evidence: %w", err)
		}
	}
	return item, nil
}

func writeAudit(ctx context.Context, tx *sql.Tx, ownerID memory.OwnerID, operation, itemID string, prior, next *memory.Revision, reason string) error {
	auditID, err := newSQLiteID("a_")
	if err != nil {
		return err
	}
	var priorValue, nextValue any
	if prior != nil {
		priorValue = int64(*prior)
	}
	if next != nil {
		nextValue = int64(*next)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO memory_audit (owner_id, audit_id, operation, source_type, item_id, prior_revision, new_revision, reason_code, created_at) VALUES (?, ?, ?, 'manual', ?, ?, ?, ?, ?)`, string(ownerID), auditID, operation, itemID, priorValue, nextValue, reason, time.Now().UTC().UnixNano())
	if err != nil {
		return fmt.Errorf("sqlite: write memory audit: %w", err)
	}
	return nil
}

func forgetIdentityKey(owner memory.OwnerID, scope memory.Scope, category memory.Category, key, itemID string) string {
	identity := key
	if identity == "" {
		identity = itemID
	}
	hash := sha256.Sum256([]byte(strings.Join([]string{string(owner), string(scope.Kind), scope.ID, string(category), identity}, "\x00")))
	return hex.EncodeToString(hash[:])
}

func nextForgetGeneration(ctx context.Context, tx *sql.Tx, ownerID memory.OwnerID) (int64, error) {
	var generation int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0) + 1 FROM memory_forget_fences WHERE owner_id = ?`, string(ownerID)).Scan(&generation); err != nil {
		return 0, fmt.Errorf("sqlite: read forget generation: %w", err)
	}
	return generation, nil
}

func mergeTaskState(value json.RawMessage, state string) (json.RawMessage, error) {
	fields := make(map[string]json.RawMessage)
	if len(value) > 0 {
		if err := json.Unmarshal(value, &fields); err != nil || fields == nil {
			return nil, fmt.Errorf("sqlite: task value must be a JSON object: %w", memory.ErrInvalid)
		}
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("sqlite: encode task state: %w", err)
	}
	fields["status"] = encoded
	merged, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("sqlite: encode task value: %w", err)
	}
	return merged, nil
}

func taskStateFromValue(value json.RawMessage) string {
	var task struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(value, &task)
	if task.Status != "closed" {
		return "open"
	}
	return "closed"
}

func newSQLiteID(prefix string) (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("sqlite: generate identifier: %w", err)
	}
	return prefix + hex.EncodeToString(bytes[:]), nil
}

func nullableBytes(value []byte) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC().UnixNano()
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func fromUnixNano(value int64) time.Time {
	if value == 0 {
		return time.Time{}
	}
	return time.Unix(0, value).UTC()
}

func nextTimestamp(current time.Time) time.Time {
	now := time.Now().UTC()
	if !now.After(current) {
		return current.Add(time.Nanosecond)
	}
	return now
}

func revisionPointer(revision memory.Revision) *memory.Revision {
	return &revision
}
