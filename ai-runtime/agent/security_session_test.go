package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestSessionPolicyRulesRestoreExactCommandGrant(t *testing.T) {
	rules := sessionPolicyRules("session-1", []session.ScopedRule{{
		ID: "grant-1", ToolID: "bash", Scope: json.RawMessage(`{"kind":"command_tokens","tokens":["touch","notes.txt"]}`),
		Risk: "medium", Effects: []string{"file_write"},
	}})
	if len(rules) != 1 {
		t.Fatalf("converted rules = %d, want 1", len(rules))
	}
	snapshot, err := sandbox.NewPolicySnapshot("session-1", sandbox.ApprovalModeManual, nil, rules)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	for _, tc := range []struct {
		command string
		want    sandbox.EngineDecision
	}{
		{command: "touch notes.txt", want: sandbox.EngineAllow},
		{command: "touch notes.txt other.txt", want: sandbox.EngineAsk},
	} {
		outcome, err := sandbox.NewEngine().Decide(sandbox.Request{
			SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
			ToolName: "bash", Command: tc.command,
		}, snapshot)
		if err != nil {
			t.Fatalf("Decide(%q): %v", tc.command, err)
		}
		if outcome.Decision != tc.want {
			t.Errorf("Decide(%q) = %s, want %s", tc.command, outcome.Decision, tc.want)
		}
	}
}

func TestSessionPolicyRulesIgnoreUnboundedOrUnscopedGrants(t *testing.T) {
	rules := sessionPolicyRules("session-1", []session.ScopedRule{
		{ID: "legacy", ToolID: "bash", Scope: json.RawMessage(`{"tokens":["touch","notes.txt"]}`), Risk: "medium", Effects: []string{"file_write"}},
		{ID: "empty-effects", ToolID: "bash", Scope: json.RawMessage(`{"kind":"command_tokens","tokens":["touch","notes.txt"]}`), Risk: "medium"},
		{ID: "unknown-effect", ToolID: "bash", Scope: json.RawMessage(`{"kind":"command_tokens","tokens":["touch","notes.txt"]}`), Risk: "medium", Effects: []string{"unknown"}},
	})
	if len(rules) != 0 {
		t.Fatalf("converted rules = %+v, want no grants", rules)
	}
}

func TestSessionSecurityStateRestoresAndIsolates(t *testing.T) {
	storeA := newMemorySecurityStore()
	storeB := newMemorySecurityStore()
	a := NewSession(SessionDeps{SecurityStore: storeA})
	b := NewSession(SessionDeps{SecurityStore: storeB})

	if got := a.SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("initial A mode = %q, want manual", got)
	}
	if err := a.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatalf("set A mode: %v", err)
	}
	if got := b.SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("B mode = %q, want manual after changing A", got)
	}

	restored := NewSession(SessionDeps{SecurityStore: storeA})
	if got := restored.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("restored A mode = %q, want auto", got)
	}
	if got := b.SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("B mode changed after restoring A: %q", got)
	}
}

func TestSessionSecurityModeAndRuleRequirePersistence(t *testing.T) {
	s := NewSession(SessionDeps{})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); !errors.Is(err, ErrSecurityPersistenceUnavailable) {
		t.Fatalf("SetApprovalMode error = %v, want ErrSecurityPersistenceUnavailable", err)
	}
	if err := s.AddScopedRule(securityTestScopedRule()); !errors.Is(err, ErrSecurityPersistenceUnavailable) {
		t.Fatalf("AddScopedRule error = %v, want ErrSecurityPersistenceUnavailable", err)
	}
	if got := s.SecurityState(); got.ApprovalMode != session.ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("memory-only state changed: %+v", got)
	}
}

func TestSessionSecurityConcurrentRuleGrantIsDeduplicated(t *testing.T) {
	store := newMemorySecurityStore()
	s := NewSession(SessionDeps{SecurityStore: store})
	const callers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- s.AddScopedRule(securityTestScopedRule())
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("AddScopedRule: %v", err)
		}
	}
	state := s.SecurityState()
	if len(state.Rules) != 1 || state.Revision != 1 {
		t.Fatalf("state after concurrent grant = %+v, want one persisted rule", state)
	}
}

func TestManagedRunCapturesSecurityStateAtAcceptance(t *testing.T) {
	store := newMemorySecurityStore()
	captured := make(chan session.SecurityState, 1)
	sess := NewSession(SessionDeps{
		Config:        config.Default(),
		SecurityStore: store,
		CollectTools:  func(*sandbox.Config, ToolCollectionOptions) []core.Tool { return nil },
		NewProvider: func(*config.Config) (core.Provider, error) {
			return nil, errors.New("stop after security snapshot capture")
		},
	})
	rt := NewSessionRuntime("security-run", sess)
	releaseGate, err := rt.AcquireRun(context.Background())
	if err != nil {
		t.Fatalf("hold runtime gate: %v", err)
	}
	manager := NewSessionManager(WithRunLimits(1, 1))
	defer manager.Close()
	if err := manager.Register(rt); err != nil {
		releaseGate()
		t.Fatalf("Register: %v", err)
	}

	handle, err := manager.StartRun("security-run", RunRequest{
		Input: "run",
		ToolSource: func(ctx context.Context) []core.Tool {
			state, ok := SecurityStateSnapshotFromContext(ctx)
			if !ok {
				captured <- session.SecurityState{ApprovalMode: "missing"}
				return nil
			}
			captured <- state
			return nil
		},
	}, RunCallbacks{})
	if err != nil {
		releaseGate()
		t.Fatalf("StartRun: %v", err)
	}
	if err := sess.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		releaseGate()
		t.Fatalf("change mode after StartRun: %v", err)
	}
	releaseGate()

	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := handle.Wait(waitCtx)
	if err != nil || result.State != RunFailed {
		t.Fatalf("Run result = %+v, %v; want provider setup failure", result, err)
	}
	select {
	case state := <-captured:
		if state.ApprovalMode != session.ApprovalModeManual {
			t.Fatalf("managed run snapshot mode = %q, want accepted manual mode", state.ApprovalMode)
		}
	case <-waitCtx.Done():
		t.Fatal("timed out waiting for run security snapshot")
	}
}

func TestSessionSecuritySameRuleIDWithDifferentContentConflicts(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*session.ScopedRule)
	}{
		{
			name: "scope",
			mutate: func(rule *session.ScopedRule) {
				rule.Scope = json.RawMessage(`{"path":"outside"}`)
			},
		},
		{
			name: "risk",
			mutate: func(rule *session.ScopedRule) {
				rule.Risk = "high"
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newMemorySecurityStore()
			s := NewSession(SessionDeps{SecurityStore: store})
			first := securityTestScopedRule()
			if err := s.AddScopedRule(first); err != nil {
				t.Fatalf("AddScopedRule first: %v", err)
			}
			conflicting := first
			test.mutate(&conflicting)
			if err := s.AddScopedRule(conflicting); !errors.Is(err, ErrScopedRuleConflict) {
				t.Fatalf("AddScopedRule conflicting rule error = %v, want ErrScopedRuleConflict", err)
			}
			if got := s.SecurityState().Rules[0]; !sameScopedRule(got, first) {
				t.Fatalf("stored rule changed after conflict: %+v", got)
			}
		})
	}
}

func TestSessionSecurityRegrantsAfterExternalRevoke(t *testing.T) {
	store := newMemorySecurityStore()
	granting := NewSession(SessionDeps{SecurityStore: store})
	rule := securityTestScopedRule()
	if err := granting.AddScopedRule(rule); err != nil {
		t.Fatalf("initial AddScopedRule: %v", err)
	}
	stale := NewSession(SessionDeps{SecurityStore: store})
	if err := store.RevokeScopedRule(rule.ID); err != nil {
		t.Fatalf("external revoke: %v", err)
	}
	if err := stale.AddScopedRule(rule); err != nil {
		t.Fatalf("regrant after external revoke: %v", err)
	}
	state := store.SecurityState()
	if len(state.Rules) != 1 || state.Revision != 3 {
		t.Fatalf("state after external revoke and regrant = %+v, want one rule at revision 3", state)
	}
}

func TestSessionSecurityConcurrentConflictingRuleGrants(t *testing.T) {
	store := newMemorySecurityStore()
	sessions := []*Session{
		NewSession(SessionDeps{SecurityStore: store}),
		NewSession(SessionDeps{SecurityStore: store}),
	}
	first := securityTestScopedRule()
	second := first
	second.Risk = "high"
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, rule := range []session.ScopedRule{first, second} {
		rule, currentSession := rule, sessions[i]
		go func() {
			<-start
			results <- currentSession.AddScopedRule(rule)
		}()
	}
	close(start)
	firstErr, secondErr := <-results, <-results
	if (firstErr == nil) == (secondErr == nil) {
		t.Fatalf("concurrent conflicting grants errors = (%v, %v), want one success and one conflict", firstErr, secondErr)
	}
	conflict := firstErr
	if conflict == nil {
		conflict = secondErr
	}
	if !errors.Is(conflict, ErrScopedRuleConflict) {
		t.Fatalf("conflicting grant error = %v, want ErrScopedRuleConflict", conflict)
	}
	if state := store.SecurityState(); len(state.Rules) != 1 || state.Revision != 1 {
		t.Fatalf("state after concurrent conflicting grants = %+v, want one grant", state)
	}
}

func TestSessionSecurityDuplicateGrantOnNonWritableStoreFails(t *testing.T) {
	for _, test := range []struct {
		name    string
		block   func(*memorySecurityStore)
		wantErr error
	}{
		{
			name: "archived",
			block: func(store *memorySecurityStore) {
				store.archived = true
			},
			wantErr: session.ErrSessionArchived,
		},
		{
			name: "closed",
			block: func(store *memorySecurityStore) {
				store.writeErr = session.ErrStoreClosed
			},
			wantErr: session.ErrStoreClosed,
		},
		{
			name: "poisoned",
			block: func(store *memorySecurityStore) {
				store.writeErr = session.ErrStorePoisoned
			},
			wantErr: session.ErrStorePoisoned,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newMemorySecurityStore()
			s := NewSession(SessionDeps{SecurityStore: store})
			rule := securityTestScopedRule()
			if err := s.AddScopedRule(rule); err != nil {
				t.Fatalf("initial AddScopedRule: %v", err)
			}
			store.mu.Lock()
			test.block(store)
			store.mu.Unlock()
			if err := s.AddScopedRule(rule); !errors.Is(err, test.wantErr) {
				t.Fatalf("duplicate AddScopedRule error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestSessionSecuritySameModeOnArchivedSessionFails(t *testing.T) {
	store := newMemorySecurityStore()
	store.state.ApprovalMode = session.ApprovalModeAuto
	store.archived = true
	s := NewSession(SessionDeps{SecurityStore: store})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); !errors.Is(err, session.ErrSessionArchived) {
		t.Fatalf("SetApprovalMode on archived session = %v, want ErrSessionArchived", err)
	}
}

func TestSessionSecurityPersistenceFailureDoesNotApply(t *testing.T) {
	store := newMemorySecurityStore()
	s := NewSession(SessionDeps{SecurityStore: store})
	store.writeErr = errors.New("injected persistence failure")
	if err := s.SetApprovalMode(session.ApprovalModeAuto); err == nil {
		t.Fatal("SetApprovalMode succeeded after persistence failure")
	}
	if err := s.AddScopedRule(securityTestScopedRule()); err == nil {
		t.Fatal("AddScopedRule succeeded after persistence failure")
	}
	if got := s.SecurityState(); got.ApprovalMode != session.ApprovalModeManual || len(got.Rules) != 0 {
		t.Fatalf("failed writes changed state: %+v", got)
	}
}

func TestSessionSecuritySnapshotIsRunScoped(t *testing.T) {
	store := newMemorySecurityStore()
	var captured session.SecurityState
	var capturedOK bool
	s := NewSession(SessionDeps{
		Config:        config.Default(),
		SecurityStore: store,
		CollectTools:  func(*sandbox.Config, ToolCollectionOptions) []core.Tool { return nil },
		NewProvider: func(*config.Config) (core.Provider, error) {
			return nil, errors.New("stop after snapshot capture")
		},
	})
	result, err := s.Run(t.Context(), RunRequest{
		Input: "run",
		ToolSource: func(ctx context.Context) []core.Tool {
			if err := s.SetApprovalMode(session.ApprovalModeAuto); err != nil {
				t.Errorf("SetApprovalMode during run: %v", err)
			}
			captured, capturedOK = SecurityStateSnapshotFromContext(ctx)
			return nil
		},
	}, RunCallbacks{})
	if err != nil || result.State != RunFailed {
		t.Fatalf("Run = %+v, %v; want provider setup failure", result, err)
	}
	if !capturedOK || captured.ApprovalMode != session.ApprovalModeManual {
		t.Fatalf("run snapshot = %+v, ok=%v; want captured manual mode", captured, capturedOK)
	}
	if got := s.SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("current mode = %q, want auto for next run", got)
	}
}

func TestLegacySessionCommandRuleIsIgnoredAfterStoreReopen(t *testing.T) {
	dir := t.TempDir()
	store, err := session.Open(dir)
	if err != nil {
		t.Fatalf("open session store: %v", err)
	}
	defer store.Close()
	s := NewSession(SessionDeps{SecurityStore: store})
	stored := session.ScopedRule{
		ID:      "bash-rule-1",
		ToolID:  "bash",
		Scope:   json.RawMessage(`{"kind":"exact_command","command":"git push origin main"}`),
		Risk:    "high",
		Effects: []string{"process_spawn"},
	}
	if err := s.AddScopedRule(stored); err != nil {
		t.Fatalf("persist session command rule: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close session store: %v", err)
	}

	reopened, err := session.Open(dir)
	if err != nil {
		t.Fatalf("reopen session store: %v", err)
	}
	defer reopened.Close()
	restored := NewSession(SessionDeps{SecurityStore: reopened})
	ctx := withRunIdentity(context.Background(), reopened.SessionID(), "run-after-restart")
	policy, _, _ := restored.autoApprovalDependencies(ctx, restored.SecurityState(), sandbox.NewFromConfig(&sandbox.SandboxConfig{Mode: "normal"}), config.Default())
	if got := policy.SessionRules(); len(got) != 0 {
		t.Fatalf("restored unbound command rules = %+v; want no active grants", got)
	}
}

func TestSessionPolicyDependenciesEnableAcceptEditsWithoutReviewer(t *testing.T) {
	calls := 0
	s := NewSession(SessionDeps{
		NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) {
			calls++
			return &runtimeReviewerStub{verdict: reviewer.VerdictAllow}, nil
		},
	})
	cfg := config.Default()
	ctx := withRunIdentity(context.Background(), "session-accept-edits", "run-1")

	policy, review, enabled := s.autoApprovalDependencies(
		ctx,
		session.SecurityState{ApprovalMode: session.ApprovalModeAcceptEdits},
		sandbox.NewFromConfig(&cfg.Sandbox),
		cfg,
	)

	if !enabled || policy.ApprovalMode() != sandbox.ApprovalModeAcceptEdits {
		t.Fatalf("Accept edits policy: enabled=%t mode=%q", enabled, policy.ApprovalMode())
	}
	if review != nil || calls != 0 {
		t.Fatalf("Accept edits constructed reviewer %T %d times; want none", review, calls)
	}
}

func TestAutoApprovalDependenciesUseRunScopedSecurityAndIndependentReviewer(t *testing.T) {
	fake := &runtimeReviewerStub{verdict: reviewer.VerdictAllow}
	calls := 0
	s := NewSession(SessionDeps{
		NewReviewer: func(cfg *config.Config) (middlewares.AutoReviewer, error) {
			calls++
			if cfg.Reviewer.Model != "security-model" {
				t.Fatalf("reviewer config model = %q", cfg.Reviewer.Model)
			}
			return fake, nil
		},
	})
	cfg := config.Default()
	cfg.Reviewer.Model = "security-model"
	sandboxCfg := sandbox.NewFromConfig(&cfg.Sandbox)
	ctx := withRunIdentity(context.Background(), "session-42", "run-7")

	policy, review, enabled := s.autoApprovalDependencies(ctx, session.SecurityState{ApprovalMode: session.ApprovalModeAuto}, sandboxCfg, cfg)
	if !enabled {
		t.Fatal("Auto approval was not enabled for the captured session mode")
	}
	if policy.SessionID() != "session-42" || policy.ApprovalMode() != sandbox.ApprovalModeAuto {
		t.Fatalf("policy snapshot = session %q, mode %q", policy.SessionID(), policy.ApprovalMode())
	}
	if review != fake || calls != 1 {
		t.Fatalf("reviewer = %T, factory calls = %d; want independent configured reviewer", review, calls)
	}

	policy, review, enabled = s.autoApprovalDependencies(ctx, session.SecurityState{ApprovalMode: session.ApprovalModeAuto}, sandboxCfg, config.Default())
	if !enabled || review != nil || calls != 1 {
		t.Fatalf("unconfigured reviewer: enabled=%t reviewer=%T calls=%d; want enabled, nil reviewer, no fallback", enabled, review, calls)
	}
	if policy.SessionID() != "session-42" {
		t.Fatalf("unconfigured reviewer changed policy session ID to %q", policy.SessionID())
	}
}

type runtimeReviewerStub struct {
	verdict reviewer.Verdict
}

func (r *runtimeReviewerStub) Review(context.Context, string) (reviewer.Verdict, error) {
	return r.verdict, nil
}

func TestUnmanagedManualSessionRunExecutesTrustedLowRiskBash(t *testing.T) {
	cfg := config.Default()
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	provider := &scriptedChatProvider{msgs: []core.Message{
		{
			Role: "assistant",
			ToolCalls: []core.ToolCall{{
				ID:   "unmanaged-manual-call",
				Type: "function",
				Function: core.ToolCallFunction{
					Name:      "bash",
					Arguments: `{"command":"printf unmanaged-manual-ok"}`,
				},
			}},
		},
		{Role: "assistant", Content: "done"},
	}}
	s := NewSession(SessionDeps{
		Config:        cfg,
		SecurityStore: newMemorySecurityStore(),
		CollectTools: func(sandboxCfg *sandbox.Config, options ToolCollectionOptions) []core.Tool {
			return DefaultTools(sandboxCfg, options.HostToolRegistry)
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
	})

	var output strings.Builder
	result, err := s.Run(context.Background(), RunRequest{Input: "run the safe command"}, RunCallbacks{
		WriteToken: func(_ RenderKind, content string, _ bool) { output.WriteString(content) },
	})
	if err != nil || result.State != RunCompleted {
		t.Fatalf("Session.Run = %+v, %v; want completed", result, err)
	}
	if !strings.Contains(output.String(), "unmanaged-manual-ok") {
		t.Fatalf("unmanaged Manual run output = %q, want bash result", output.String())
	}
}

func TestSessionSecuritySnapshotsAreDefensiveCopies(t *testing.T) {
	store := newMemorySecurityStore()
	s := NewSession(SessionDeps{SecurityStore: store})
	if err := s.AddScopedRule(securityTestScopedRule()); err != nil {
		t.Fatalf("AddScopedRule: %v", err)
	}
	state := s.SecurityState()
	state.Rules[0].Scope[0] = '['
	state.Rules[0].Effects[0] = "mutated"
	got := s.SecurityState()
	if string(got.Rules[0].Scope) != `{"path":"workspace"}` || got.Rules[0].Effects[0] != "write" {
		t.Fatalf("mutating returned state changed session: %+v", got.Rules[0])
	}
}

func securityTestScopedRule() session.ScopedRule {
	return session.ScopedRule{
		ID:      "rule-1",
		ToolID:  "file.write",
		Scope:   json.RawMessage(`{"path":"workspace"}`),
		Risk:    "low",
		Effects: []string{"write"},
	}
}

type memorySecurityStore struct {
	mu       sync.Mutex
	state    session.SecurityState
	writeErr error
	archived bool
}

func newMemorySecurityStore() *memorySecurityStore {
	return &memorySecurityStore{state: session.SecurityState{ApprovalMode: session.ApprovalModeManual}}
}

func (s *memorySecurityStore) SecurityState() session.SecurityState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneTestSecurityState(s.state)
}

func (s *memorySecurityStore) Archived() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.archived
}

func (s *memorySecurityStore) SetApprovalMode(mode session.ApprovalMode) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.archived {
		return session.ErrSessionArchived
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	s.state.ApprovalMode = mode
	s.state.Revision++
	return nil
}

func (s *memorySecurityStore) AddScopedRule(rule session.ScopedRule) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.archived {
		return session.ErrSessionArchived
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	for _, existing := range s.state.Rules {
		if existing.ID == rule.ID {
			return session.ErrScopedRuleExists
		}
	}
	s.state.Rules = append(s.state.Rules, rule)
	s.state.Revision++
	return nil
}

func (s *memorySecurityStore) RevokeScopedRule(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, rule := range s.state.Rules {
		if rule.ID == id {
			s.state.Rules = append(s.state.Rules[:i], s.state.Rules[i+1:]...)
			s.state.Revision++
			return nil
		}
	}
	return session.ErrScopedRuleMissing
}

func cloneTestSecurityState(state session.SecurityState) session.SecurityState {
	state.Rules = append([]session.ScopedRule(nil), state.Rules...)
	for i := range state.Rules {
		state.Rules[i].Scope = append(json.RawMessage(nil), state.Rules[i].Scope...)
		state.Rules[i].Effects = append([]string(nil), state.Rules[i].Effects...)
	}
	return state
}
