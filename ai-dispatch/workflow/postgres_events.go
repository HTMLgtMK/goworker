package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func appendWorkflowEventTx(ctx context.Context, tx *sql.Tx, workflowID string, event WorkflowEvent) error {
	if event.ID == "" || event.Type == "" || event.WorkflowID != workflowID {
		return errors.New("workflow: invalid workflow event")
	}
	var sequence int64
	err := tx.QueryRowContext(ctx, `UPDATE workflows SET next_event_sequence=next_event_sequence+1 WHERE id=$1 RETURNING next_event_sequence-1`, workflowID).Scan(&sequence)
	if err != nil {
		return fmt.Errorf("workflow: allocate event sequence: %w", err)
	}
	event.Sequence = sequence
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now().UTC()
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("workflow: encode workflow event: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_events (id,workflow_id,sequence,event_type,occurred_at,payload_json) VALUES ($1,$2,$3,$4,$5,$6::jsonb)`, event.ID, workflowID, sequence, string(event.Type), event.OccurredAt, string(payload)); err != nil {
		return fmt.Errorf("workflow: append event: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workflow_outbox (event_id,workflow_id,sequence,payload_json,status,created_at) VALUES ($1,$2,$3,$4::jsonb,'pending',$5)`, event.ID, workflowID, sequence, string(payload), event.OccurredAt); err != nil {
		return fmt.Errorf("workflow: append outbox record: %w", err)
	}
	return nil
}

// ReleaseOutbox makes a failed delivery claimable after a short delay.
// The durable event itself remains in workflow_events.
func (u *PostgresUnitOfWork) ReleaseOutbox(ctx context.Context, workerID, eventID string) error {
	return u.ReleaseOutboxAfter(ctx, workerID, eventID, time.Second)
}

// ReleaseOutboxAfter schedules a failed delivery for a later retry while
// preserving the event and incremented attempt count.
func (u *PostgresUnitOfWork) ReleaseOutboxAfter(ctx context.Context, workerID, eventID string, delay time.Duration) error {
	if delay < 0 {
		delay = 0
	}
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_outbox SET status='pending', available_at=clock_timestamp() + ($1::double precision * interval '1 millisecond'), lease_owner=NULL, lease_until=NULL WHERE event_id=$2 AND status='leased' AND lease_owner=$3 AND lease_until>clock_timestamp()`, delay.Milliseconds(), eventID, workerID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("workflow: outbox lease lost or event not found")
	}
	return nil
}

// EventsAfter reads the durable event stream after an exclusive sequence
// cursor. SSE handlers should use this instead of relying on in-memory channels.
func (u *PostgresUnitOfWork) EventsAfter(ctx context.Context, workflowID string, afterSequence int64, limit int) ([]WorkflowEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := u.db.QueryContext(ctx, `
		SELECT payload_json FROM workflow_events
		WHERE workflow_id = $1 AND sequence > $2
		ORDER BY sequence ASC LIMIT $3`, workflowID, afterSequence, limit)
	if err != nil {
		return nil, fmt.Errorf("workflow: query events: %w", err)
	}
	defer rows.Close()
	var events []WorkflowEvent
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var event WorkflowEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			return nil, fmt.Errorf("workflow: decode event: %w", err)
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// ClaimOutbox leases a batch using SKIP LOCKED, allowing multiple publisher
// processes to work concurrently without claiming the same pending row.
func (u *PostgresUnitOfWork) ClaimOutbox(ctx context.Context, workerID string, limit int, lease time.Duration) ([]WorkflowEvent, error) {
	if workerID == "" {
		return nil, errors.New("workflow: outbox worker id is required")
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, `
		SELECT event_id, payload_json FROM workflow_outbox
		WHERE (status = 'pending' AND available_at <= clock_timestamp()) OR (status = 'leased' AND lease_until < clock_timestamp())
		ORDER BY created_at ASC LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("workflow: claim outbox: %w", err)
	}
	type item struct {
		id      string
		payload []byte
	}
	var items []item
	for rows.Next() {
		var v item
		if err := rows.Scan(&v.id, &v.payload); err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, v)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	var events []WorkflowEvent
	for _, item := range items {
		if _, err := tx.ExecContext(ctx, `UPDATE workflow_outbox SET status='leased', lease_owner=$1, lease_until=clock_timestamp() + ($2::double precision * interval '1 millisecond'), attempts=attempts+1 WHERE event_id=$3`, workerID, lease.Milliseconds(), item.id); err != nil {
			return nil, err
		}
		var event WorkflowEvent
		if err := json.Unmarshal(item.payload, &event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return events, nil
}

func (u *PostgresUnitOfWork) MarkOutboxPublished(ctx context.Context, workerID, eventID string) error {
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_outbox SET status='published', published_at=now(), lease_owner=NULL, lease_until=NULL WHERE event_id=$1 AND status='leased' AND lease_owner=$2 AND lease_until>clock_timestamp()`, eventID, workerID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("workflow: outbox lease lost or event not found")
	}
	return nil
}

// CreateWorkflow atomically creates a Feature, its first Workflow, revision 1,
// pending Task records, and the initial business events. IDs must be generated
// by the application before entering this method so retries are idempotent at
// the command boundary.
