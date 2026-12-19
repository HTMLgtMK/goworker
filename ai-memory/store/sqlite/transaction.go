package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const writeTransactionTimeout = 5 * time.Second

func (s *Store) writeTx(ctx context.Context, apply func(*sql.Tx) error) error {
	writeCtx, cancel := context.WithTimeout(ctx, writeTransactionTimeout)
	defer cancel()

	tx, err := s.db.BeginTx(writeCtx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin write transaction: %w", err)
	}
	defer tx.Rollback()

	if err := apply(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit write transaction: %w", err)
	}
	return nil
}
