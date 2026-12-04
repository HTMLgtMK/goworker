package agentcontrol

import (
	"errors"
	"testing"
	"time"
)

func TestSessionGuardSerializesPerSession(t *testing.T) {
	var guards sessionGuards
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- guards.withSession("a", func() error { close(entered); <-release; return nil })
	}()
	<-entered
	otherSession := make(chan error, 1)
	go func() { otherSession <- guards.withSession("b", func() error { return nil }) }()
	select {
	case err := <-otherSession:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("different session blocked")
	}
	sentinel := errors.New("commit failed")
	sameSession := make(chan error, 1)
	go func() { sameSession <- guards.withSession("a", func() error { return sentinel }) }()
	select {
	case <-sameSession:
		t.Fatal("same-session commit interleaved")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-sameSession; !errors.Is(err, sentinel) {
		t.Fatalf("commit error: %v", err)
	}
	guards.mu.Lock()
	defer guards.mu.Unlock()
	if len(guards.guards) != 0 {
		t.Fatalf("unused guards retained: %d", len(guards.guards))
	}
}
