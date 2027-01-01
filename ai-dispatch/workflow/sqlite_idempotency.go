package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// BeginAction atomically reserves an idempotency key. execute=false means the
// action already completed and Response contains its prior result.
func (u *SQLiteUnitOfWork) BeginAction(ctx context.Context, scope, key, requestHash, workerID string, lease time.Duration) (ActionIdempotencyRecord, bool, error) {
	if scope == "" || key == "" || requestHash == "" || workerID == "" {
		return ActionIdempotencyRecord{}, false, errors.New("workflow: action idempotency scope, key, hash and worker id are required")
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := u.db.BeginTx(ctx, nil)
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now()
	leaseUntil := sqliteMillis(now.Add(lease))
	insertResult, err := tx.ExecContext(ctx, `INSERT INTO workflow_idempotency (scope,idempotency_key,request_hash,status,lease_owner,lease_until,attempts,created_at) VALUES ($1,$2,$3,'running',$4,$5,1,$6) ON CONFLICT(scope,idempotency_key) DO NOTHING`, scope, key, requestHash, workerID, leaseUntil, sqliteMillis(now))
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	inserted, err := insertResult.RowsAffected()
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	if inserted == 1 {
		record := ActionIdempotencyRecord{Scope: scope, Key: key, RequestHash: requestHash, Status: "running", Attempts: 1}
		if err := tx.Commit(); err != nil {
			return ActionIdempotencyRecord{}, false, fmt.Errorf("workflow: reserve action: %w", err)
		}
		return record, true, nil
	}
	var record ActionIdempotencyRecord
	var response []byte
	var leaseActive bool
	err = tx.QueryRowContext(ctx, `SELECT scope,idempotency_key,request_hash,status,response_json,attempts,COALESCE(lease_until > $1,0) FROM workflow_idempotency WHERE scope=$2 AND idempotency_key=$3`, sqliteMillis(now), scope, key).Scan(&record.Scope, &record.Key, &record.RequestHash, &record.Status, &response, &record.Attempts, &leaseActive)
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	if record.RequestHash != requestHash {
		return ActionIdempotencyRecord{}, false, ErrActionIdempotencyConflict
	}
	record.Response = response
	if record.Status == "completed" {
		if err := tx.Commit(); err != nil {
			return ActionIdempotencyRecord{}, false, err
		}
		return record, false, nil
	}
	if record.Status == "running" && leaseActive {
		return record, false, ErrActionInProgress
	}
	result, err := tx.ExecContext(ctx, `UPDATE workflow_idempotency SET status='running',lease_owner=$1,lease_until=$2,attempts=attempts+1 WHERE scope=$3 AND idempotency_key=$4 AND request_hash=$5`, workerID, leaseUntil, scope, key, requestHash)
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return ActionIdempotencyRecord{}, false, err
	}
	if count != 1 {
		return ActionIdempotencyRecord{}, false, ErrActionLeaseLost
	}
	record.Status = "running"
	record.Attempts++
	if err := tx.Commit(); err != nil {
		return ActionIdempotencyRecord{}, false, fmt.Errorf("workflow: reserve action: %w", err)
	}
	return record, true, nil
}

// RenewActionLease keeps a long-running action's idempotency reservation
// alive. The owner predicate fences a worker after another process reclaims
// an expired reservation.
func (u *SQLiteUnitOfWork) RenewActionLease(ctx context.Context, scope, key, workerID string, lease time.Duration) error {
	if lease <= 0 {
		lease = 30 * time.Second
	}
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_idempotency SET lease_until=$1 WHERE scope=$2 AND idempotency_key=$3 AND status='running' AND lease_owner=$4 AND lease_until>$5`, sqliteMillis(now.Add(lease)), scope, key, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrActionLeaseLost
	}
	return nil
}

func (u *SQLiteUnitOfWork) CompleteAction(ctx context.Context, scope, key, workerID string, response []byte) error {
	if len(response) == 0 {
		response = []byte("null")
	}
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_idempotency SET status='completed',response_json=$1,lease_owner=NULL,lease_until=NULL WHERE scope=$2 AND idempotency_key=$3 AND status='running' AND lease_owner=$4 AND lease_until>$5`, string(response), scope, key, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrActionLeaseLost
	}
	return nil
}

func (u *SQLiteUnitOfWork) ReleaseAction(ctx context.Context, scope, key, workerID string) error {
	now := time.Now()
	result, err := u.db.ExecContext(ctx, `UPDATE workflow_idempotency SET status='pending',lease_owner=NULL,lease_until=NULL WHERE scope=$1 AND idempotency_key=$2 AND status='running' AND lease_owner=$3 AND lease_until>$4`, scope, key, workerID, sqliteMillis(now))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrActionLeaseLost
	}
	return nil
}

var _ WorkflowActionIdempotencyRepository = (*SQLiteUnitOfWork)(nil)
