package stdin

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type exitSessionStub struct {
	calls []string
	err   error
}

func (s *exitSessionStub) ConsolidateSession(_ context.Context, id string) error {
	s.calls = append(s.calls, "consolidate:"+id)
	return s.err
}
func (s *exitSessionStub) BindConnectionSessionReference(connectionID, sessionID string) {
	s.calls = append(s.calls, "release:"+connectionID+":"+sessionID)
}

type connectionExitStub struct{ exitSessionStub }

func (s *connectionExitStub) ReleaseConnection(connectionID string) {
	s.calls = append(s.calls, "disconnect:"+connectionID)
}

func TestFinishSessionReleasesConnectionLease(t *testing.T) {
	stub := &connectionExitStub{}
	e := engine.NewEngine(nil, nil, nil)
	if err := e.RegisterCapability(model.SessionSourceCapability, stub); err != nil {
		t.Fatal(err)
	}
	binding := &agentcontrol.SessionBinding{}
	binding.Set("s1")
	f := &StdinFrontend{engine: e, binding: binding, connectionID: "cli"}
	if err := f.finishSession(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := []string{"consolidate:s1", "disconnect:cli"}; !reflect.DeepEqual(stub.calls, want) {
		t.Fatalf("calls = %v, want %v", stub.calls, want)
	}
}

func TestFinishSessionConsolidatesBeforeRelease(t *testing.T) {
	for _, tc := range []struct {
		name, id string
		err      error
		want     []string
	}{
		{"session", "s1", nil, []string{"consolidate:s1", "release:cli:"}},
		{"failure", "s1", errors.New("checkpoint failed"), []string{"consolidate:s1", "release:cli:"}},
		{"draft", "", nil, []string{"release:cli:"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &exitSessionStub{err: tc.err}
			e := engine.NewEngine(nil, nil, nil)
			if err := e.RegisterCapability(model.SessionSourceCapability, stub); err != nil {
				t.Fatal(err)
			}
			binding := &agentcontrol.SessionBinding{}
			binding.Set(tc.id)
			f := &StdinFrontend{engine: e, binding: binding, connectionID: "cli"}
			err := f.finishSession(context.Background())
			if !errors.Is(err, tc.err) {
				t.Fatalf("error = %v, want %v", err, tc.err)
			}
			if !reflect.DeepEqual(stub.calls, tc.want) {
				t.Fatalf("calls = %v, want %v", stub.calls, tc.want)
			}
		})
	}
}
