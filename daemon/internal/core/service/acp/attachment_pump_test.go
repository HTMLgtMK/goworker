package acp

import (
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
)

type failingEventSink struct{}

func (failingEventSink) Notify(string, any) error { return errors.New("connection closed") }

type trackedEventSubscription struct {
	events chan session.SessionEvent
	closed bool
}

func (s *trackedEventSubscription) Events() <-chan session.SessionEvent { return s.events }
func (s *trackedEventSubscription) Close() error                        { s.closed = true; return nil }

func TestEventPumpFailureReleasesSubscriptionAndReference(t *testing.T) {
	runs := newFakeRunControl()
	runs.RetainSessionAttachment("session", "connection", nil)
	source := &trackedEventSubscription{events: make(chan session.SessionEvent, 1)}
	source.events <- session.SessionEvent{Type: session.EventToolCall}
	sub := &xgwSubscription{sub: source, done: make(chan struct{})}
	h := &FrontendHandler{runs: runs, connectionID: "connection", subs: map[string]*xgwSubscription{"session": sub}}
	h.pumpSessionEvents("session", sub, source.Events(), failingEventSink{})
	if !source.closed {
		t.Fatal("failed event pump left source subscription open")
	}
	if runs.hasAttachment("session", "connection") {
		t.Fatal("failed event pump retained session reference")
	}
	if len(h.subs) != 0 {
		t.Fatal("failed event pump remained registered")
	}
}
