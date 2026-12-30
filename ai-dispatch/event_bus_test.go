package dispatch

import (
	"testing"
	"time"
)

func TestEventBus_PublishAssignsIDsAndSupportsLastEventIdReplay(t *testing.T) {
	bus := NewEventBus(16)
	first := bus.Publish(DomainEvent{Type: "feature.created", FeatureID: "feat_1"})
	if first.ID == "" {
		t.Fatal("event id must be assigned")
	}
	if first.Timestamp.IsZero() {
		t.Fatal("event timestamp must be assigned")
	}
	second := bus.Publish(DomainEvent{Type: "task.started", TaskID: "task_1", ExecutionID: "exec_1"})
	third := bus.Publish(DomainEvent{Type: "execution.suspended", TaskID: "task_1", ExecutionID: "exec_1", Data: map[string]any{"reason": "review"}})
	if first.ID == second.ID || second.ID == third.ID {
		t.Fatalf("event ids not monotonic: %s %s %s", first.ID, second.ID, third.ID)
	}

	history, _, cancel := bus.Subscribe(first.ID)
	defer cancel()
	if len(history) != 2 || history[0].ID != second.ID || history[1].ID != third.ID {
		t.Fatalf("replay after Last-Event-ID = %+v", history)
	}
	if history[1].TaskID != "task_1" || history[1].ExecutionID != "exec_1" {
		t.Fatalf("event missing associations: %+v", history[1])
	}
	// mutation isolation: caller mutating replay data must not affect bus
	history[1].Data["reason"] = "mutated"
	again := bus.EventsAfter(first.ID)
	if again[1].Data["reason"] != "review" {
		t.Fatalf("bus replay leaked mutation: %+v", again[1])
	}

	// unknown Last-Event-ID → full buffer replay so clients can resync
	full := bus.EventsAfter("evt_unknown")
	if len(full) != 3 {
		t.Fatalf("unknown Last-Event-ID fell back to %d events, want 3", len(full))
	}
}

func TestEventBus_PrunesReplayWindowAndNeverBlocksPublish(t *testing.T) {
	bus := NewEventBus(3)
	// subscribe a slow consumer: signal channel fills after first event, publish must not block
	_, signal, cancel := bus.Subscribe("")
	defer cancel()
	start := time.Now()
	var last DomainEvent
	for i := 0; i < 100; i++ {
		last = bus.Publish(DomainEvent{Type: "task.updated", TaskID: "task_1"})
	}
	if time.Since(start) > time.Second {
		t.Fatal("Publish blocked on slow subscriber")
	}
	if len(signal) != 1 {
		t.Fatalf("signal channel len = %d, want coalesced 1", len(signal))
	}
	window := bus.EventsAfter("")
	if len(window) != 3 || window[2].ID != last.ID {
		t.Fatalf("window = %+v, want last 3 ending at %s", window, last.ID)
	}
}
