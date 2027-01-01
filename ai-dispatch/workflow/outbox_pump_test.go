package workflow

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeOutboxRepository struct {
	events   []WorkflowEvent
	claimed  bool
	marked   []string
	released []string
	cancel   context.CancelFunc
}

func (f *fakeOutboxRepository) ClaimOutbox(context.Context, string, int, time.Duration) ([]WorkflowEvent, error) {
	if f.claimed {
		return nil, nil
	}
	f.claimed = true
	return append([]WorkflowEvent(nil), f.events...), nil
}
func (f *fakeOutboxRepository) MarkOutboxPublished(_ context.Context, _, eventID string) error {
	f.marked = append(f.marked, eventID)
	if f.cancel != nil {
		f.cancel()
	}
	return nil
}
func (f *fakeOutboxRepository) ReleaseOutbox(context.Context, string, string) error { return nil }
func (f *fakeOutboxRepository) ReleaseOutboxAfter(_ context.Context, _, eventID string, _ time.Duration) error {
	f.released = append(f.released, eventID)
	if f.cancel != nil {
		f.cancel()
	}
	return nil
}

type fakeWorkflowEventSink struct {
	publishErr error
	published  []string
}

func (f *fakeWorkflowEventSink) PublishWorkflowEvent(_ context.Context, event WorkflowEvent) error {
	f.published = append(f.published, event.ID)
	return f.publishErr
}

func TestOutboxPumpMarksPublishedEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := &fakeOutboxRepository{events: []WorkflowEvent{{ID: "event-1", WorkflowID: "wf-1", Type: EventWorkflowCreated}}, cancel: cancel}
	sink := &fakeWorkflowEventSink{}
	pump := OutboxPump{Store: store, Sink: sink, WorkerID: "worker-1"}
	if err := pump.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if len(sink.published) != 1 || len(store.marked) != 1 || store.marked[0] != "event-1" {
		t.Fatalf("event was not published and acknowledged: sink=%v marked=%v", sink.published, store.marked)
	}
}

func TestOutboxPumpReleasesFailedDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := &fakeOutboxRepository{events: []WorkflowEvent{{ID: "event-2", WorkflowID: "wf-1", Type: EventWorkflowCreated}}, cancel: cancel}
	sink := &fakeWorkflowEventSink{publishErr: errors.New("temporary failure")}
	pump := OutboxPump{Store: store, Sink: sink, WorkerID: "worker-1", RetryDelay: time.Second}
	if err := pump.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
	if len(store.released) != 1 || store.released[0] != "event-2" {
		t.Fatalf("failed event was not released: %v", store.released)
	}
	if len(store.marked) != 0 {
		t.Fatalf("failed event was acknowledged: %v", store.marked)
	}
}
