package service

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	aisession "github.com/tinguo/goworker/ai-session"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	acpservice "github.com/tinguo/goworker/daemon/internal/core/service/acp"
)

func TestSessionCleanupInterval(t *testing.T) {
	if got, want := sessionCleanupInterval(), 10*time.Minute; got != want {
		t.Fatalf("sessionCleanupInterval() = %s, want %s", got, want)
	}
}

func TestCleanupEmptySessionsPreservesReferencedAndHistoricalSessions(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	// 惰性默认会话（ensure 创建的那条）被豁免永不清理：“空会话”受害者另建一条
	// 显式会话充当（它会被后续 newPersistedSession 挤出 current，成为可清理态）。
	emptyID := newPersistedSession(t, p, fixedProvider{content: "unused"})

	historyID := newPersistedSession(t, p, fixedProvider{content: "unused"})
	historyStore, ok := p.repo.Peek(historyID)
	if !ok {
		t.Fatal("history store is not cached")
	}
	if _, err := historyStore.Commit([]core.Message{{Role: "user", Content: "keep this conversation", MsgID: session.NewMsgID()}}); err != nil {
		t.Fatalf("Commit history: %v", err)
	}

	boundID := newPersistedSession(t, p, fixedProvider{content: "unused"})
	p.BindConnectionSessionReference("cleanup-test-connection", boundID)
	currentID := newPersistedSession(t, p, fixedProvider{content: "unused"})

	p.cleanupEmptySessions(context.Background())

	assertSessionDirectory(t, p, emptyID, false)
	assertSessionDirectory(t, p, historyID, true)
	assertSessionDirectory(t, p, boundID, true)
	assertSessionDirectory(t, p, currentID, true)
	if p.manager.Get(historyID) != nil {
		t.Fatal("historical session runtime was not retired before cleanup")
	}
	if p.manager.Get(boundID) == nil {
		t.Fatal("bound session runtime was retired")
	}
}

func TestCleanupRevokesAISessionManagerSnapshots(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	if err := p.ensureAISessionManager(); err != nil {
		t.Fatalf("ensureAISessionManager: %v", err)
	}
	created, err := p.aiSessions.Create(context.Background(), aisession.CreateOptions{})
	if err != nil {
		t.Fatalf("Create managed session: %v", err)
	}
	id := created.ID()
	if p.manager.Get(id.String()) == nil {
		t.Fatalf("initializer did not register runtime for %q", id)
	}

	p.cleanupEmptySession(context.Background(), id.String())

	if _, err := p.aiSessions.Get(context.Background(), id); !errors.Is(err, aisession.ErrNotFound) {
		t.Fatalf("ai-session Get() after cleanup = %v, want ErrNotFound", err)
	}
	listed, err := p.aiSessions.List(context.Background())
	if err != nil {
		t.Fatalf("ai-session List() after cleanup: %v", err)
	}
	for _, item := range listed {
		if item.ID() == id {
			t.Fatalf("ai-session List() still contains deleted session %q", id)
		}
	}
	if p.manager.Get(id.String()) != nil {
		t.Fatalf("runtime registry still contains deleted session %q", id)
	}
	assertSessionDirectory(t, p, id.String(), false)
}

func TestCleanupPreservesNewCommandSessionBeforeSwap(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	id, rollback, err := p.createPendingBoundSession("", p.currentResources())
	if err != nil {
		t.Fatalf("createPendingBoundSession: %v", err)
	}
	defer p.releasePendingSession(id)
	rt := p.manager.Get(id)
	p.cleanupEmptySession(context.Background(), id)
	if p.manager.Get(id) != rt || rt == nil {
		t.Fatal("cleanup retired /new session before current swap")
	}
	assertSessionDirectory(t, p, id, true)
	if err := p.swapCurrentRuntime(rt); err != nil {
		_ = rollback()
		t.Fatalf("swapCurrentRuntime: %v", err)
	}
}

func TestCleanupPreservesProvisionalBoundarySessionUntilSwap(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	st := p.createBoundaryStore()
	if st == nil {
		t.Fatal("createBoundaryStore returned nil")
	}
	id := st.SessionID()
	if err := p.repo.CloseSession(id); err != nil {
		t.Fatalf("CloseSession staged store: %v", err)
	}

	cleanupEntered := make(chan struct{})
	cleanupDone := make(chan struct{})
	go func() {
		close(cleanupEntered)
		p.cleanupEmptySession(context.Background(), id)
		close(cleanupDone)
	}()
	<-cleanupEntered
	<-cleanupDone
	assertSessionDirectory(t, p, id, true)

	if _, pending := p.pendingSessions[id]; !pending {
		t.Fatalf("session %q lost its provisional lifecycle reference before swap", id)
	}
	rt := runtimeagent.NewSessionRuntime(id, runtimeagent.NewSession(runtimeagent.SessionDeps{Store: st}))
	if err := p.swapCurrentRuntime(rt); err != nil {
		t.Fatalf("swapCurrentRuntime: %v", err)
	}
	if _, pending := p.pendingSessions[id]; pending {
		t.Fatalf("session %q kept its provisional reference after swap", id)
	}
	p.cleanupEmptySession(context.Background(), id)
	assertSessionDirectory(t, p, id, true)
}

func TestCleanupPreservesUnboundActiveRun(t *testing.T) {
	p, id := newBoundSession(t, "cleanup-active")
	newPersistedSession(t, p, fixedProvider{content: "unused"})
	rt := p.manager.Get(id)
	gate, err := rt.AcquireRun(context.Background())
	if err != nil {
		t.Fatalf("AcquireRun: %v", err)
	}
	block, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		rt.RecordRun(func(*runtimeagent.Session) (runtimeagent.RunResult, error) {
			<-block
			return runtimeagent.RunResult{State: runtimeagent.RunCompleted}, nil
		})
	}()
	defer func() { close(block); <-done; gate() }()
	waitActive(t, rt)
	p.ReleaseConnection("cleanup-active")
	p.cleanupEmptySessions(context.Background())
	assertSessionDirectory(t, p, id, true)
	if p.manager.Get(id) != rt {
		t.Fatal("cleanup retired an active runtime")
	}
}

func TestSessionCleanupLifecycle(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	if err := p.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := p.Start(); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := p.Start(); err == nil {
		t.Fatal("Start after Stop succeeded, want lifecycle error")
	}
}

func TestACPSessionNewWithWorkspaceIsCleanedAfterDisconnect(t *testing.T) {
	p := newPersistedPlugin(t, fixedProvider{content: "unused"})
	workspace := t.TempDir()
	serverConn, clientConn := net.Pipe()
	listener, err := acpservice.NewConnectionListener(serverConn)
	if err != nil {
		t.Fatalf("NewConnectionListener: %v", err)
	}
	acp := acpservice.NewService(
		func() aiacp.SessionHandler {
			return acpservice.NewFrontendHandlerFactory(
				func(*model.Context, string) error { return nil }, nil, p, acpservice.NewSessionGate(),
			)()
		},
		func() (acpservice.Listener, error) { return listener, nil },
	)
	if err := acp.Start(); err != nil {
		t.Fatalf("ACP Start: %v", err)
	}
	client, err := aiacp.NewClient("session-cleanup-test", clientConn, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := client.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sessionID, err := client.NewSession(context.Background(), workspace)
	if err != nil {
		t.Fatalf("session/new: %v", err)
	}
	if sessionID == p.CurrentSessionID() {
		t.Fatalf("new session %q unexpectedly became current", sessionID)
	}
	if bindings := p.control.SessionBindings(sessionID); len(bindings) != 1 {
		t.Fatalf("session/new bindings = %v, want one connection binding", bindings)
	}

	dataPath := filepath.Join(p.cfg.Session.Dir, sessionID, sessionID+".jsonl")
	data, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("read persisted session: %v", err)
	}
	if !strings.Contains(string(data), `"kind":"workspace"`) || !strings.Contains(string(data), workspace) {
		t.Fatalf("session/new did not persist workspace %q: %s", workspace, data)
	}
	entries, err := os.ReadDir(filepath.Dir(dataPath))
	if err != nil {
		t.Fatalf("ReadDir session: %v", err)
	}
	entryNames := make(map[string]bool, len(entries))
	for _, entry := range entries {
		entryNames[entry.Name()] = true
	}
	if !entryNames[filepath.Base(dataPath)] || !entryNames["lock"] {
		t.Fatalf("persisted session entries = %v, want data file and lock", entryNames)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("disconnect client: %v", err)
	}
	if err := acp.Stop(); err != nil {
		t.Fatalf("stop ACP service: %v", err)
	}
	if bindings := p.control.SessionBindings(sessionID); len(bindings) != 0 {
		t.Fatalf("disconnect left session bindings = %v", bindings)
	}

	p.cleanupEmptySessions(context.Background())
	assertSessionDirectory(t, p, sessionID, false)
}

func assertSessionDirectory(t *testing.T, p *AgentPlugin, id string, wantExists bool) {
	t.Helper()
	_, err := os.Stat(filepath.Join(p.cfg.Session.Dir, id))
	exists := err == nil
	if wantExists && !exists {
		t.Fatalf("session %q was removed: %v", id, err)
	}
	if !wantExists && !os.IsNotExist(err) {
		t.Fatalf("empty session %q still exists (err = %v)", id, err)
	}
}
