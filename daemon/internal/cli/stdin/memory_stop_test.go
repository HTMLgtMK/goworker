package stdin

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type cancellableExitSession struct {
	calls   []string
	started chan struct{}
}

func (s *cancellableExitSession) ConsolidateSession(ctx context.Context, id string) error {
	s.calls = append(s.calls, "consolidate:"+id)
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

func (s *cancellableExitSession) BindConnectionSessionReference(connectionID, sessionID string) {
	s.calls = append(s.calls, "release:"+connectionID+":"+sessionID)
}

func TestFinishSessionCancellationStillReleasesConnectionReference(t *testing.T) {
	stub := &cancellableExitSession{started: make(chan struct{})}
	e := engine.NewEngine(nil, nil, nil)
	if err := e.RegisterCapability(model.SessionSourceCapability, stub); err != nil {
		t.Fatal(err)
	}
	binding := &agentcontrol.SessionBinding{}
	binding.Set("s1")
	frontend := &StdinFrontend{engine: e, binding: binding, connectionID: "cli"}
	ctx, cancel := context.WithCancel(context.Background())
	finishDone := make(chan error, 1)
	go func() { finishDone <- frontend.finishSession(ctx) }()

	select {
	case <-stub.started:
	case <-time.After(time.Second):
		t.Fatal("stdin EOF did not request the legacy checkpoint")
	}
	cancel()
	select {
	case err := <-finishDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("finishSession error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("finishSession did not join the cancelled checkpoint")
	}
	if want := []string{"consolidate:s1", "release:cli:"}; !reflect.DeepEqual(stub.calls, want) {
		t.Fatalf("calls = %v, want %v", stub.calls, want)
	}
}
