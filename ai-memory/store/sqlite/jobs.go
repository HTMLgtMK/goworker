package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
)

func (s *Store) ListJobs(ctx context.Context, query memory.JobQuery) ([]memory.Job, error) {
	statement := `SELECT job_id, kind, status, attempts, retry_at, usage_tokens, reason_code, created_at, updated_at
		FROM memory_jobs WHERE owner_id = ?`
	args := []any{string(s.ownerID)}
	if query.Kind != "" {
		statement += ` AND kind = ?`
		args = append(args, string(query.Kind))
	}
	if query.Status != "" {
		statement += ` AND status = ?`
		args = append(args, string(query.Status))
	}
	if query.AfterID != "" {
		statement += ` AND job_id > ?`
		args = append(args, query.AfterID)
	}
	statement += ` ORDER BY job_id LIMIT ?`
	args = append(args, query.Limit)
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list memory jobs: %w", err)
	}
	defer rows.Close()
	jobs := make([]memory.Job, 0)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: iterate memory jobs: %w", err)
	}
	return jobs, nil
}

func (s *Store) GetJob(ctx context.Context, id string) (memory.Job, error) {
	if id == "" {
		return memory.Job{}, fmt.Errorf("sqlite: job ID is required: %w", memory.ErrInvalid)
	}
	job, err := scanJob(s.db.QueryRowContext(ctx, `SELECT job_id, kind, status, attempts, retry_at, usage_tokens, reason_code, created_at, updated_at
		FROM memory_jobs WHERE owner_id = ? AND job_id = ?`, string(s.ownerID), id))
	if err == sql.ErrNoRows {
		return memory.Job{}, fmt.Errorf("sqlite: job %q: %w", id, memory.ErrNotFound)
	}
	return job, err
}

func (s *Store) RetryJob(ctx context.Context, id string) (memory.Job, error) {
	if id == "" {
		return memory.Job{}, fmt.Errorf("sqlite: job ID is required: %w", memory.ErrInvalid)
	}
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		var status string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM memory_jobs WHERE owner_id = ? AND job_id = ?`, string(s.ownerID), id).Scan(&status); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("sqlite: job %q: %w", id, memory.ErrNotFound)
			}
			return err
		}
		if status != string(memory.JobRetryWait) {
			return fmt.Errorf("sqlite: job is not retryable: %w", memory.ErrConflict)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE memory_jobs SET retry_at = 0, updated_at = ? WHERE owner_id = ? AND job_id = ? AND status = 'retry_wait'`, time.Now().UTC().Unix(), string(s.ownerID), id); err != nil {
			return fmt.Errorf("sqlite: expedite retryable job: %w", err)
		}
		return nil
	})
	if err != nil {
		return memory.Job{}, err
	}
	return s.GetJob(ctx, id)
}

func (s *Store) Stats(ctx context.Context) (memory.Stats, error) {
	stats := memory.Stats{CategoryCounts: make(map[memory.Category]int)}
	rows, err := s.db.QueryContext(ctx, `SELECT category, COUNT(*) FROM memory_items WHERE owner_id = ? AND status IN ('active', 'disputed') GROUP BY category`, string(s.ownerID))
	if err != nil {
		return memory.Stats{}, fmt.Errorf("sqlite: count memory items: %w", err)
	}
	for rows.Next() {
		var category string
		var count int
		if err := rows.Scan(&category, &count); err != nil {
			_ = rows.Close()
			return memory.Stats{}, err
		}
		stats.CategoryCounts[memory.Category(category)] = count
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return memory.Stats{}, err
	}
	if err := rows.Close(); err != nil {
		return memory.Stats{}, err
	}
	var oldest sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*), MIN(created_at) FROM memory_jobs WHERE owner_id = ? AND status IN ('queued', 'running', 'retry_wait')`, string(s.ownerID)).Scan(&stats.Backlog, &oldest); err != nil {
		return memory.Stats{}, fmt.Errorf("sqlite: count memory job backlog: %w", err)
	}
	if oldest.Valid {
		value := time.Unix(oldest.Int64, 0).UTC()
		stats.OldestBacklog = &value
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_conflicts WHERE owner_id = ? AND status = 'open'`, string(s.ownerID)).Scan(&stats.OpenConflicts); err != nil {
		return memory.Stats{}, fmt.Errorf("sqlite: count memory conflicts: %w", err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM memory_jobs WHERE owner_id = ? AND status = 'failed'`, string(s.ownerID)).Scan(&stats.FailedJobs); err != nil {
		return memory.Stats{}, fmt.Errorf("sqlite: count failed memory jobs: %w", err)
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(usage_tokens), 0) FROM memory_jobs WHERE owner_id = ?`, string(s.ownerID)).Scan(&stats.UsageTokens); err != nil {
		return memory.Stats{}, fmt.Errorf("sqlite: read memory usage: %w", err)
	}
	return stats, nil
}

func scanJob(scanner interface{ Scan(...any) error }) (memory.Job, error) {
	var job memory.Job
	var kind, status string
	var retryAt, createdAt, updatedAt int64
	if err := scanner.Scan(&job.ID, &kind, &status, &job.Attempts, &retryAt, &job.UsageTokens, &job.ReasonCode, &createdAt, &updatedAt); err != nil {
		return memory.Job{}, err
	}
	job.Kind = memory.JobKind(kind)
	job.Status = memory.JobStatus(status)
	if retryAt > 0 {
		job.RetryAt = time.Unix(retryAt, 0).UTC()
	}
	job.CreatedAt = time.Unix(createdAt, 0).UTC()
	job.UpdatedAt = time.Unix(updatedAt, 0).UTC()
	return job, nil
}

var _ memory.JobStore = (*Store)(nil)
