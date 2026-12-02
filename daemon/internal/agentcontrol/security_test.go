package agentcontrol

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestSecurityControlFencesReadsAndMutations(t *testing.T) {
	store := newControlSecurityStore()
	store.state.Rules = []session.ScopedRule{controlRule("rule-a")}
	service, runtime := newSecurityTestService(t, "session-a", store, nil)
	if service.AcquireControl(runtime.ID, "client-a") {
		t.Fatal("fresh acquire must not report takeover")
	}

	state, err := service.GetSecurityState(runtime.ID, "client-a")
	if err != nil {
		t.Fatalf("GetSecurityState: %v", err)
	}
	if state.ApprovalMode != session.ApprovalModeManual || len(state.Rules) != 1 || state.Rules[0].ID != "rule-a" {
		t.Fatalf("GetSecurityState = %+v", state)
	}
	listedRules, err := service.ListScopedRules(runtime.ID, "client-a")
	if err != nil || len(listedRules) != 1 || listedRules[0].ID != "rule-a" {
		t.Fatalf("ListScopedRules = %+v, err=%v", listedRules, err)
	}
	state.Rules[0].Scope[0] = 'x'
	state.Rules[0].Effects[0] = "tampered"
	stored, err := service.GetSecurityState(runtime.ID, "client-a")
	if err != nil {
		t.Fatalf("GetSecurityState after mutation: %v", err)
	}
	if string(stored.Rules[0].Scope) != `{"path":"workspace"}` || stored.Rules[0].Effects[0] != "write" {
		t.Fatalf("returned state aliased authority: %+v", stored)
	}

	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if err := service.RevokeScopedRule(runtime.ID, "client-a", "rule-a"); err != nil {
		t.Fatalf("RevokeScopedRule: %v", err)
	}
	stored, err = service.GetSecurityState(runtime.ID, "client-a")
	if err != nil || stored.ApprovalMode != session.ApprovalModeAuto || len(stored.Rules) != 0 {
		t.Fatalf("state after updates = %+v, err=%v", stored, err)
	}

	operations := map[string]func() error{
		"read":   func() error { _, err := service.GetSecurityState(runtime.ID, "client-old"); return err },
		"write":  func() error { return service.SetApprovalMode(runtime.ID, "client-old", session.ApprovalModeManual) },
		"revoke": func() error { return service.RevokeScopedRule(runtime.ID, "client-old", "rule-a") },
	}
	if !service.AcquireControl(runtime.ID, "client-new") {
		t.Fatal("expected control takeover")
	}
	for name, operation := range operations {
		t.Run(name+" after takeover", func(t *testing.T) {
			if err := operation(); !errors.Is(err, ErrControlLeaseLost) {
				t.Fatalf("operation error = %v, want ErrControlLeaseLost", err)
			}
		})
	}
	if got := store.SecurityState(); got.ApprovalMode != session.ApprovalModeAuto || len(got.Rules) != 0 {
		t.Fatalf("stale holder changed security state: %+v", got)
	}
}

func TestSecurityControlRejectsAcceptEditsWithoutWriting(t *testing.T) {
	store := newControlSecurityStore()
	service, runtime := newSecurityTestService(t, "session-a", store, nil)
	service.AcquireControl(runtime.ID, "client-a")

	_, err := service.SetApprovalModeAtRevision(runtime.ID, "client-a", 0, session.ApprovalModeAcceptEdits)
	if !errors.Is(err, ErrApprovalModeNotSupported) {
		t.Fatalf("SetApprovalModeAtRevision(accept_edits) = %v, want unsupported mode error", err)
	}
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAcceptEdits); !errors.Is(err, ErrApprovalModeNotSupported) {
		t.Fatalf("SetApprovalMode(accept_edits) = %v, want unsupported mode error", err)
	}
	if got := store.SecurityState(); got.ApprovalMode != session.ApprovalModeManual || got.Revision != 0 {
		t.Fatalf("unsupported mode changed security state: %+v", got)
	}
}

func TestSecurityControlFencesConcurrentTakeover(t *testing.T) {
	store := newControlSecurityStore()
	store.writeStarted = make(chan struct{})
	store.writeRelease = make(chan struct{})
	service, runtime := newSecurityTestService(t, "session-a", store, nil)
	service.AcquireControl(runtime.ID, "client-a")

	updateResult := make(chan error, 1)
	go func() {
		updateResult <- service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAuto)
	}()
	select {
	case <-store.writeStarted:
	case <-time.After(time.Second):
		t.Fatal("security write did not reach persistence")
	}

	takeoverResult := make(chan bool, 1)
	go func() { takeoverResult <- service.AcquireControl(runtime.ID, "client-b") }()
	select {
	case <-takeoverResult:
		t.Fatal("control takeover interleaved with fenced persistence commit")
	case <-time.After(20 * time.Millisecond):
	}
	close(store.writeRelease)
	if err := <-updateResult; err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	if !<-takeoverResult {
		t.Fatal("takeover did not acquire control after commit")
	}
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeManual); !errors.Is(err, ErrControlLeaseLost) {
		t.Fatalf("former holder SetApprovalMode = %v, want ErrControlLeaseLost", err)
	}
}

func TestSecurityControlIsSessionIsolated(t *testing.T) {
	storeA := newControlSecurityStore()
	storeB := newControlSecurityStore()
	service, runtimes := newMultiSecurityTestService(t, map[string]*controlSecurityStore{
		"session-a": storeA,
		"session-b": storeB,
	})
	service.AcquireControl("session-a", "client-a")
	service.AcquireControl("session-b", "client-b")

	if err := service.SetApprovalMode("session-a", "client-a", session.ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode(session-a): %v", err)
	}
	if err := service.RevokeScopedRule("session-a", "client-a", "rule-a"); !errors.Is(err, session.ErrScopedRuleMissing) {
		t.Fatalf("RevokeScopedRule missing rule = %v, want ErrScopedRuleMissing", err)
	}
	if state := runtimes["session-b"].Session().SecurityState(); state.ApprovalMode != session.ApprovalModeManual {
		t.Fatalf("session-b mode changed with session-a: %+v", state)
	}
}

func TestSecurityControlMemoryModeAndFailedPersistence(t *testing.T) {
	service, runtime := newSecurityTestService(t, "session-a", nil, nil)
	service.AcquireControl(runtime.ID, "client-a")
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode without store = %v", err)
	}
	state, err := service.GetSecurityState(runtime.ID, "client-a")
	if err != nil || state.ApprovalMode != session.ApprovalModeAuto || service.SecurityPersistenceAvailable(runtime.ID) {
		t.Fatalf("volatile state = %+v, err = %v", state, err)
	}
	if err := service.RevokeScopedRule(runtime.ID, "client-a", "rule"); !errors.Is(err, runtimeagent.ErrSecurityPersistenceUnavailable) {
		t.Fatalf("revoke without store = %v", err)
	}

	store := newControlSecurityStore()
	writeErr := errors.New("disk full")
	store.writeErr = writeErr
	service, runtime = newSecurityTestService(t, "session-b", store, nil)
	service.AcquireControl(runtime.ID, "client-b")
	if err := service.SetApprovalMode(runtime.ID, "client-b", session.ApprovalModeAuto); !errors.Is(err, writeErr) {
		t.Fatalf("SetApprovalMode persistence error = %v, want disk error", err)
	}
	if got := store.SecurityState(); got.ApprovalMode != session.ApprovalModeManual {
		t.Fatalf("failed persistence changed mode: %+v", got)
	}
}

func TestSecurityControlArchiveFencesAndRollsBackFailedArchive(t *testing.T) {
	store := newControlSecurityStore()
	service, runtime := newSecurityTestService(t, "session-a", store, nil)
	service.AcquireControl(runtime.ID, "client-a")
	archiveErr := errors.New("archive write failed")
	if err := runtime.Archive(func() error { return archiveErr }); !errors.Is(err, archiveErr) {
		t.Fatalf("Archive error = %v, want archive write error", err)
	}
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAuto); err != nil {
		t.Fatalf("control rejected after failed archive rollback: %v", err)
	}

	if err := runtime.Archive(func() error { store.archive(); return nil }); err != nil {
		t.Fatalf("Archive: %v", err)
	}
	if _, err := service.GetSecurityState(runtime.ID, "client-a"); !errors.Is(err, runtimeagent.ErrSessionArchived) {
		t.Fatalf("GetSecurityState after archive = %v, want ErrSessionArchived", err)
	}
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeManual); !errors.Is(err, runtimeagent.ErrSessionArchived) {
		t.Fatalf("SetApprovalMode after archive = %v, want ErrSessionArchived", err)
	}
	if err := service.RevokeScopedRule(runtime.ID, "client-a", "rule-a"); !errors.Is(err, runtimeagent.ErrSessionArchived) {
		t.Fatalf("RevokeScopedRule after archive = %v, want ErrSessionArchived", err)
	}
}

func TestSecurityModeChangeDoesNotAlterActiveRunSnapshot(t *testing.T) {
	entered := make(chan session.ApprovalMode, 2)
	release := make(chan struct{})
	provider := controlProvider{chat: func(ctx context.Context, _ *core.ChatRequest) (*core.ChatResponse, error) {
		state, ok := runtimeagent.SecurityStateSnapshotFromContext(ctx)
		if !ok {
			return nil, errors.New("run security snapshot missing")
		}
		entered <- state.ApprovalMode
		select {
		case <-release:
			return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "ok"}}}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	store := newControlSecurityStore()
	service, runtime := newSecurityTestService(t, "session-a", store, provider)
	service.AcquireControl(runtime.ID, "client-a")

	if _, _, err := service.StartRun(runtime.ID, "client-a", "req-1", runtimeagent.RunRequest{Input: "first"}, runtimeagent.RunCallbacks{}); err != nil {
		t.Fatalf("StartRun first: %v", err)
	}
	select {
	case mode := <-entered:
		if mode != session.ApprovalModeManual {
			t.Fatalf("first run mode = %q, want manual", mode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not reach provider")
	}
	if err := service.SetApprovalMode(runtime.ID, "client-a", session.ApprovalModeAuto); err != nil {
		t.Fatalf("SetApprovalMode while run active: %v", err)
	}
	close(release)
	waitForSecurityRun(t, service, runtime.ID, "req-1")

	if _, _, err := service.StartRun(runtime.ID, "client-a", "req-2", runtimeagent.RunRequest{Input: "second"}, runtimeagent.RunCallbacks{}); err != nil {
		t.Fatalf("StartRun second: %v", err)
	}
	select {
	case mode := <-entered:
		if mode != session.ApprovalModeAuto {
			t.Fatalf("second run mode = %q, want auto", mode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second run did not reach provider")
	}
	waitForSecurityRun(t, service, runtime.ID, "req-2")
}

func waitForSecurityRun(t *testing.T, service *Service, sessionID, requestID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		h, ok := service.TrackedRequest(sessionID, requestID)
		if ok && (h.State() == runtimeagent.RunCompleted || h.State() == runtimeagent.RunFailed || h.State() == runtimeagent.RunCancelled) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run for request %q did not finish", requestID)
		}
		time.Sleep(time.Millisecond)
	}
}

type controlProvider struct {
	chat func(context.Context, *core.ChatRequest) (*core.ChatResponse, error)
}

func (p controlProvider) Name() string  { return "control-test" }
func (p controlProvider) Model() string { return "control-test" }
func (p controlProvider) Chat(ctx context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	return p.chat(ctx, req)
}
func (p controlProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("stream unsupported")
}

type controlRouter map[string]*runtimeagent.SessionRuntime

func (r controlRouter) RouteSession(id string) *runtimeagent.SessionRuntime { return r[id] }

type controlSecurityStore struct {
	state        session.SecurityState
	writeErr     error
	archived     bool
	writeStarted chan struct{}
	writeRelease chan struct{}
}

func newControlSecurityStore() *controlSecurityStore {
	return &controlSecurityStore{state: session.SecurityState{ApprovalMode: session.ApprovalModeManual}}
}

func (s *controlSecurityStore) SecurityState() session.SecurityState {
	state := s.state
	state.Rules = append([]session.ScopedRule(nil), state.Rules...)
	for i := range state.Rules {
		state.Rules[i].Scope = append(json.RawMessage(nil), state.Rules[i].Scope...)
		state.Rules[i].Effects = append([]string(nil), state.Rules[i].Effects...)
	}
	return state
}

func (s *controlSecurityStore) SetApprovalMode(mode session.ApprovalMode) error {
	if s.archived {
		return session.ErrSessionArchived
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	if s.writeStarted != nil {
		close(s.writeStarted)
		<-s.writeRelease
	}
	s.state.ApprovalMode = mode
	s.state.Revision++
	return nil
}

func (s *controlSecurityStore) AddScopedRule(rule session.ScopedRule) error {
	if s.writeErr != nil {
		return s.writeErr
	}
	s.state.Rules = append(s.state.Rules, rule)
	return nil
}

func (s *controlSecurityStore) RevokeScopedRule(id string) error {
	if s.archived {
		return session.ErrSessionArchived
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	for i, rule := range s.state.Rules {
		if rule.ID == id {
			s.state.Rules = append(s.state.Rules[:i], s.state.Rules[i+1:]...)
			return nil
		}
	}
	return session.ErrScopedRuleMissing
}

func (s *controlSecurityStore) archive() { s.archived = true }

func controlRule(id string) session.ScopedRule {
	return session.ScopedRule{ID: id, ToolID: "file.write", Scope: json.RawMessage(`{"path":"workspace"}`), Risk: "low", Effects: []string{"write"}}
}

func newSecurityTestService(t *testing.T, id string, store runtimeagent.SecurityStateStore, provider core.Provider) (*Service, *runtimeagent.SessionRuntime) {
	t.Helper()
	config := runtimeconfig.Default()
	deps := runtimeagent.SessionDeps{
		Config:        config,
		SecurityStore: store,
		CollectTools:  func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider: func(*runtimeconfig.Config) (core.Provider, error) {
			if provider == nil {
				return nil, errors.New("provider unavailable")
			}
			return provider, nil
		},
	}
	sess := runtimeagent.NewSession(deps)
	runtime := runtimeagent.NewSessionRuntime(id, sess)
	manager := runtimeagent.NewSessionManager()
	if err := manager.Register(runtime); err != nil {
		t.Fatalf("Register: %v", err)
	}
	service := NewService(manager, controlRouter{id: runtime}, nil)
	return service, runtime
}

func newMultiSecurityTestService(t *testing.T, stores map[string]*controlSecurityStore) (*Service, map[string]*runtimeagent.SessionRuntime) {
	t.Helper()
	manager := runtimeagent.NewSessionManager()
	runtimes := make(map[string]*runtimeagent.SessionRuntime, len(stores))
	for id, store := range stores {
		sess := runtimeagent.NewSession(runtimeagent.SessionDeps{
			Config:        runtimeconfig.Default(),
			SecurityStore: store,
			CollectTools:  func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		})
		runtime := runtimeagent.NewSessionRuntime(id, sess)
		if err := manager.Register(runtime); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		runtimes[id] = runtime
	}
	return NewService(manager, controlRouter(runtimes), nil), runtimes
}
