package workflow

import (
	"context"
	"errors"
	"time"
)

// WorkflowEventSink receives committed business events. Implementations must
// be idempotent by WorkflowEvent.ID because Outbox delivery is at-least-once.
type WorkflowEventSink interface {
	PublishWorkflowEvent(context.Context, WorkflowEvent) error
}

// OutboxPump is a multi-process-safe publisher loop. Each process uses a
// distinct WorkerID; PostgreSQL leases prevent concurrent claims of one row.
type OutboxPump struct {
	Store        WorkflowOutboxRepository
	Sink         WorkflowEventSink
	WorkerID     string
	BatchSize    int
	Lease        time.Duration
	PollInterval time.Duration
	RetryDelay   time.Duration
	OnError      func(error)
}

func (p *OutboxPump) Run(ctx context.Context) error {
	if p.Store == nil || p.Sink == nil || p.WorkerID == "" {
		return errors.New("workflow: outbox pump requires store, sink and worker id")
	}
	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 50
	}
	lease := p.Lease
	if lease <= 0 {
		lease = 30 * time.Second
	}
	poll := p.PollInterval
	if poll <= 0 {
		poll = time.Second
	}
	retryDelay := p.RetryDelay
	if retryDelay <= 0 {
		retryDelay = 2 * time.Second
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		events, err := p.Store.ClaimOutbox(ctx, p.WorkerID, batchSize, lease)
		if err != nil {
			p.report(err)
			if err := waitContext(ctx, poll); err != nil {
				return err
			}
			continue
		}
		if len(events) == 0 {
			if err := waitContext(ctx, poll); err != nil {
				return err
			}
			continue
		}
		for _, event := range events {
			if err := p.Sink.PublishWorkflowEvent(ctx, event); err != nil {
				p.report(err)
				if releaseErr := p.Store.ReleaseOutboxAfter(ctx, p.WorkerID, event.ID, retryDelay); releaseErr != nil {
					p.report(releaseErr)
				}
				continue
			}
			if err := p.Store.MarkOutboxPublished(ctx, p.WorkerID, event.ID); err != nil {
				p.report(err)
			}
		}
	}
}

func (p *OutboxPump) report(err error) {
	if err != nil && p.OnError != nil {
		p.OnError(err)
	}
}

func waitContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
