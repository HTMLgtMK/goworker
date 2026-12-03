package acp

import (
	"context"
	"encoding/json"
	"net"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type recordingDraftSource struct {
	*lifecycleRaceSessionSource
	mode   string
	called bool
}

func (s *recordingDraftSource) CreateBoundSessionWithRollbackFromDraft(cwd, connectionID string, draft agentcontrol.SessionDraft) (string, func() error, error) {
	s.called = true
	s.mode = string(draft.ApprovalMode)
	return s.lifecycleRaceSessionSource.CreateBoundSessionWithRollbackFromDraft(cwd, connectionID, draft)
}

func TestDefaultCreationUsesDraftTransaction(t *testing.T) {
	source := &recordingDraftSource{lifecycleRaceSessionSource: &lifecycleRaceSessionSource{
		createStarted: make(chan struct{}), finishCreate: make(chan struct{}),
	}}
	h := &FrontendHandler{sessions: source, multi: source, binder: source, gate: NewSessionGate(), connectionID: "conn"}
	done := make(chan error, 1)
	go func() {
		_, err := h.CreateManagedSession(context.Background(), protocol.NewSessionRequest{}, &rollbackRegistrarReporter{})
		done <- err
	}()
	<-source.createStarted
	close(source.finishCreate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !source.called || source.mode != "" {
		t.Fatalf("default creation must pass an empty draft to the same creator: called=%v mode=%q", source.called, source.mode)
	}
}

func TestDraftCreationRegistersResponseAbort(t *testing.T) {
	source := &recordingDraftSource{lifecycleRaceSessionSource: &lifecycleRaceSessionSource{
		createStarted: make(chan struct{}), finishCreate: make(chan struct{}),
	}}
	reporter := &rollbackRegistrarReporter{}
	h := &FrontendHandler{sessions: source, multi: source, binder: source, gate: NewSessionGate(), connectionID: "conn"}
	done := make(chan error, 1)
	go func() {
		_, err := h.CreateManagedSession(context.Background(), protocol.NewSessionRequest{Meta: map[string]json.RawMessage{
			"x-goworker.session-create": json.RawMessage(`{"version":1,"approvalMode":"auto"}`),
		}}, reporter)
		done <- err
	}()
	<-source.createStarted
	close(source.finishCreate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if source.mode != "auto" || reporter.abort == nil {
		t.Fatal("draft mode or response rollback missing")
	}
	if err := reporter.abort(); err != nil {
		t.Fatal(err)
	}
	if route, _, _ := h.routeFor("runtime-session"); route != nil {
		t.Fatal("aborted session remains routable")
	}
}

type draftCapableSource struct{ *lifecycleRaceSessionSource }

func (*draftCapableSource) CreateBoundSessionWithRollbackFromDraft(string, string, agentcontrol.SessionDraft) (string, func() error, error) {
	panic("not called")
}

func TestSessionCreateCapabilityFollowsSelectedCreator(t *testing.T) {
	source := &draftCapableSource{&lifecycleRaceSessionSource{}}
	h := NewFrontendHandlerFactory(nil, nil, source, NewSessionGate())().(*FrontendHandler)
	serverEnd, clientEnd := net.Pipe()
	options := append(frontendSessionLifecycleOptions(h), aiacp.WithSessionCreator(nil))
	server, err := aiacp.NewServer(serverEnd, h, options...)
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	t.Cleanup(func() { h.Close(); _ = server.Close() })
	client, err := aiacp.NewClient("test", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	init, err := client.Initialize(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if init.AgentCapabilities.Has("x-goworker.session-create") {
		t.Fatal("disabled creator still advertised")
	}
}

type legacyTransactionalSource struct {
	model.SessionSource
	model.BoundSessionSource
	model.TransactionalBoundSessionCreator
}

func TestLegacyBackendUsesUnscopedTransactionWithoutDraft(t *testing.T) {
	backend := &lifecycleRaceSessionSource{
		createStarted: make(chan struct{}),
		finishCreate:  make(chan struct{}),
	}
	close(backend.finishCreate)
	source := &legacyTransactionalSource{backend, backend, backend}
	h := &FrontendHandler{sessions: source, multi: source, gate: NewSessionGate(), connectionID: "conn"}
	id, err := h.CreateManagedSession(context.Background(), protocol.NewSessionRequest{}, &rollbackRegistrarReporter{})
	if err != nil {
		t.Fatal(err)
	}
	if id != "runtime-session" {
		t.Fatalf("unexpected session ID %q", id)
	}
	select {
	case <-backend.createStarted:
	default:
		t.Fatal("legacy transaction was not called")
	}
}

func TestSessionCreateCapabilityAbsentForLegacyBackend(t *testing.T) {
	backend := &lifecycleRaceSessionSource{}
	source := &legacyTransactionalSource{backend, backend, backend}
	h := NewFrontendHandlerFactory(nil, nil, source, NewSessionGate())().(*FrontendHandler)
	serverEnd, clientEnd := net.Pipe()
	server, err := aiacp.NewServer(serverEnd, h, frontendSessionLifecycleOptions(h)...)
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	t.Cleanup(func() { h.Close(); _ = server.Close() })
	client, err := aiacp.NewClient("test", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	init, err := client.Initialize(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if init.AgentCapabilities.Has("x-goworker.session-create") {
		t.Fatal("legacy backend advertised draft creation")
	}
	_, err = client.NewSessionWithRequest(context.Background(), protocol.NewSessionRequest{Meta: map[string]json.RawMessage{
		"x-goworker.session-create": json.RawMessage(`{"version":1,"approvalMode":"auto"}`),
	}})
	if err == nil {
		t.Fatal("legacy backend silently accepted draft")
	}
}
