package dispatcher

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

func TestIngress_ObservationDirectivesReturnRPCErrors(t *testing.T) {
	p, _ := newTestPlugin(t)
	fc, sessionID := newIngressSession(t, p, t.TempDir())

	for _, prompt := range []string{
		"--review task_missing",
		"--events task_missing 0",
		"--events task_missing not-a-cursor",
		"--attach",
		"--attach task_missing",
		"--attach task_missing extra",
	} {
		var response protocol.PromptResponse
		err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
			SessionID: sessionID,
			Prompt:    []protocol.ContentBlock{protocol.TextBlock(prompt)},
		}, &response)
		if err == nil || !strings.Contains(err.Error(), "rpc -32000") {
			t.Errorf("prompt %q error = %v, want RPC error", prompt, err)
		}
	}
}

func TestIngress_ConsoleCatalogReturnsFeatureTasksOnly(t *testing.T) {
	p, _ := newTestPlugin(t)
	created := time.Date(2026, time.September, 14, 12, 0, 0, 0, time.UTC)
	code := &task.Task{
		ID: "task_console_code", Source: "feature", FeatureID: "feat_console_catalog", Key: "T001",
		Kind: task.KindCode, Prompt: "add observer", Repo: "/repo", Worker: "claude",
		Status: task.StatusQueued, BaseCommit: "base", Worktree: "/worktree", Branch: "dispatch/task_console_code",
		WorkerSession: "worker_session", Commits: []string{"abc implement observer"}, CreatedAt: created, UpdatedAt: created,
	}
	feature := task.Feature{
		ID: code.FeatureID, Title: "Console catalog", ImportState: "complete",
		Keys: []string{code.Key}, Tasks: map[string]string{code.Key: code.ID},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	general := &task.Task{
		ID: "task_console_general", Source: "repl", Kind: task.KindGeneral, Prompt: "summarize trace", Worker: "codex",
		Status: task.StatusQueued, Error: "worker failed", CreatedAt: created.Add(100 * time.Millisecond), UpdatedAt: created.Add(100 * time.Millisecond),
	}
	for _, tk := range []*task.Task{code, general} {
		if err := p.store.Add(tk); err != nil {
			t.Fatalf("store.Add: %v", err)
		}
	}

	fc, sessionID := newIngressSession(t, p, t.TempDir())
	clearIngressUpdates()
	var promptResp protocol.PromptResponse
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: sessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("--console/orchestration/tasks")},
	}, &promptResp); err != nil {
		t.Fatalf("list catalog: %v", err)
	}
	if promptResp.StopReason != protocol.StopEndTurn {
		t.Fatalf("list stop reason = %q", promptResp.StopReason)
	}
	list := waitIngressCustomUpdate(t, sessionID, "goworker_orchestration_task_list")
	if list.Version != 1 || len(list.Tasks) != 1 {
		t.Fatalf("list update = %+v", list)
	}
	if item := list.Tasks[0]; item.ID != code.ID || item.FeatureID != feature.ID || item.FeatureTaskKey != code.Key || item.Repo != "" || item.Worktree != "" {
		t.Fatalf("feature task summary = %+v", item)
	}

	clearIngressUpdates()
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: sessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("--console/task " + code.ID)},
	}, &promptResp); err != nil {
		t.Fatalf("detail catalog: %v", err)
	}
	detail := waitIngressCustomUpdate(t, sessionID, "goworker_task_detail")
	if detail.Version != 1 || detail.Task == nil || detail.Task.ID != code.ID || detail.Task.Repo != code.Repo || detail.Task.BaseCommit != code.BaseCommit || detail.Task.Worktree != code.Worktree || detail.Task.Branch != code.Branch || detail.Task.WorkerSession != code.WorkerSession {
		t.Fatalf("detail update = %+v", detail)
	}
	if got := detail.Task.Commits; len(got) != 1 || got[0] != code.Commits[0] {
		t.Fatalf("detail commits = %v", got)
	}
}

func TestIngress_ConsoleCatalogReturnsEmptyList(t *testing.T) {
	p, _ := newTestPlugin(t)
	fc, sessionID := newIngressSession(t, p, t.TempDir())
	clearIngressUpdates()

	var response protocol.PromptResponse
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: sessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("--console/orchestration/tasks")},
	}, &response); err != nil {
		t.Fatalf("list empty catalog: %v", err)
	}
	list := waitIngressCustomUpdate(t, sessionID, "goworker_orchestration_task_list")
	if list.Version != 1 || list.Tasks == nil || len(list.Tasks) != 0 {
		t.Fatalf("empty list update = %+v", list)
	}
}

func TestIngress_ConsoleCatalogRejectsInvalidArguments(t *testing.T) {
	p, _ := newTestPlugin(t)
	fc, sessionID := newIngressSession(t, p, t.TempDir())

	for _, test := range []struct {
		prompt string
		want   string
	}{
		{prompt: "--console/orchestration/tasks extra", want: "usage: --console/orchestration/tasks"},
		{prompt: "--console/task", want: "usage: --console/task <task_id>"},
		{prompt: "--console/task task_missing", want: "feature task \"task_missing\" not found"},
		{prompt: "--console/task task_missing extra", want: "usage: --console/task <task_id>"},
	} {
		clearIngressUpdates()
		var response protocol.PromptResponse
		err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
			SessionID: sessionID,
			Prompt:    []protocol.ContentBlock{protocol.TextBlock(test.prompt)},
		}, &response)
		if err == nil || !strings.Contains(err.Error(), "rpc -32000") || !strings.Contains(err.Error(), test.want) {
			t.Errorf("prompt %q error = %v, want RPC error containing %q", test.prompt, err, test.want)
		}
		if updates := ingressUpdatesSnapshot(); len(updates) != 0 {
			t.Errorf("prompt %q produced updates = %+v", test.prompt, updates)
		}
	}
}

func TestIngress_AttachReplaysNativeUpdatesAndCompletes(t *testing.T) {
	p, _ := newTestPlugin(t)
	now := time.Now()
	tk := &task.Task{
		ID: "task_ingress_attach", Source: "acp", Kind: task.KindGeneral, Prompt: "observe", Worker: "fake",
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	seedFeatureOwnedTask(t, p, tk)
	setTaskStatus(t, p, tk, task.StatusDispatching)
	setTaskStatus(t, p, tk, task.StatusWorking)
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"inspect state"}}`)
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"tool_call","toolCallId":"tool_1","title":"git status","status":"in_progress"}`)
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"tool_call_update","toolCallId":"tool_1","status":"completed","rawOutput":"clean"}`)
	setTaskStatus(t, p, tk, task.StatusAwaitingReview)

	fc, sessionID := newIngressSession(t, p, t.TempDir())
	clearIngressUpdates()
	var promptResp protocol.PromptResponse
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: sessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("--attach " + tk.ID)},
	}, &promptResp); err != nil {
		t.Fatalf("attach prompt: %v", err)
	}
	if promptResp.StopReason != protocol.StopEndTurn {
		t.Fatalf("stopReason = %q, want %q", promptResp.StopReason, protocol.StopEndTurn)
	}

	updates := waitIngressSessionUpdates(t, sessionID, 3)
	var thought, toolCall, toolUpdate *protocol.SessionUpdate
	for index := range updates {
		update := &updates[index]
		switch update.Update.SessionUpdate {
		case protocol.UpdateAgentThoughtChunk:
			thought = update
		case protocol.UpdateToolCall:
			toolCall = update
		case protocol.UpdateToolCallUpdate:
			toolUpdate = update
		}
	}
	if thought == nil || thought.Update.Content == nil || thought.Update.Content.Text != "inspect state" {
		t.Errorf("thought update = %+v", thought)
	}
	if toolCall == nil || toolCall.Update.ToolCallID != "tool_1" {
		t.Errorf("tool call update = %+v", toolCall)
	}
	if toolUpdate == nil || !strings.Contains(string(toolUpdate.Update.Raw), `"rawOutput":"clean"`) {
		t.Errorf("tool update = %+v", toolUpdate)
	}
}

func TestIngress_AttachStreamsLiveUpdatesAndCompletes(t *testing.T) {
	p, _ := newTestPlugin(t)
	now := time.Now()
	tk := &task.Task{
		ID: "task_ingress_attach_live", Source: "acp", Kind: task.KindGeneral, Prompt: "observe", Worker: "fake",
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	seedFeatureOwnedTask(t, p, tk)
	setTaskStatus(t, p, tk, task.StatusDispatching)
	setTaskStatus(t, p, tk, task.StatusWorking)
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"history"}}`)
	p.mu.Lock()
	p.running[tk.ID] = func() {}
	p.mu.Unlock()

	fc, sessionID := newIngressSession(t, p, t.TempDir())
	clearIngressUpdates()
	result := make(chan protocol.PromptResponse, 1)
	errs := make(chan error, 1)
	go func() {
		var promptResp protocol.PromptResponse
		errs <- fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
			SessionID: sessionID,
			Prompt:    []protocol.ContentBlock{protocol.TextBlock("--attach " + tk.ID)},
		}, &promptResp)
		result <- promptResp
	}()

	history := waitIngressSessionUpdates(t, sessionID, 1)
	if got := history[0].Update.Content.Text; got != "history" {
		t.Fatalf("history = %q", got)
	}
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"live"}}`)
	setTaskStatus(t, p, tk, task.StatusAwaitingReview)
	p.mu.Lock()
	delete(p.running, tk.ID)
	p.mu.Unlock()

	updates := waitIngressSessionUpdates(t, sessionID, 2)
	if got := updates[1].Update.Content.Text; got != "live" {
		t.Errorf("live = %q", got)
	}
	select {
	case err := <-errs:
		if err != nil {
			t.Fatalf("attach prompt: %v", err)
		}
		if response := <-result; response.StopReason != protocol.StopEndTurn {
			t.Errorf("stopReason = %q", response.StopReason)
		}
	case <-time.After(time.Second):
		t.Fatal("attach prompt did not complete")
	}
}

func TestIngress_AttachSkipsMalformedStoredUpdate(t *testing.T) {
	p, _ := newTestPlugin(t)
	now := time.Now()
	tk := &task.Task{
		ID: "task_ingress_attach_malformed", Source: "acp", Kind: task.KindGeneral, Prompt: "observe", Worker: "fake",
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	seedFeatureOwnedTask(t, p, tk)
	setTaskStatus(t, p, tk, task.StatusDispatching)
	setTaskStatus(t, p, tk, task.StatusWorking)
	appendTaskEvent(t, p, tk.ID, `{}`)
	appendTaskEvent(t, p, tk.ID, `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"still here"}}`)
	setTaskStatus(t, p, tk, task.StatusAwaitingReview)

	fc, sessionID := newIngressSession(t, p, t.TempDir())
	clearIngressUpdates()
	var promptResp protocol.PromptResponse
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionPrompt, protocol.PromptRequest{
		SessionID: sessionID,
		Prompt:    []protocol.ContentBlock{protocol.TextBlock("--attach " + tk.ID)},
	}, &promptResp); err != nil {
		t.Fatalf("attach prompt: %v", err)
	}
	updates := waitIngressSessionUpdates(t, sessionID, 1)
	if got := updates[0].Update.Content.Text; got != "still here" {
		t.Errorf("replayed update = %q", got)
	}
	if promptResp.StopReason != protocol.StopEndTurn {
		t.Errorf("stopReason = %q", promptResp.StopReason)
	}
}

type observedConsoleTask struct {
	ID             string   `json:"id"`
	Source         string   `json:"source"`
	Status         string   `json:"status"`
	Kind           string   `json:"kind"`
	Prompt         string   `json:"prompt"`
	FeatureID      string   `json:"feature_id"`
	FeatureTaskKey string   `json:"feature_task_key"`
	CreatedAt      string   `json:"created_at"`
	UpdatedAt      string   `json:"updated_at"`
	ExpiresAt      string   `json:"expires_at"`
	Repo           string   `json:"repo"`
	BaseCommit     string   `json:"base_commit"`
	Worktree       string   `json:"worktree"`
	Branch         string   `json:"branch"`
	WorkerSession  string   `json:"worker_session"`
	Commits        []string `json:"commits"`
	Error          string   `json:"error"`
}

type observedConsoleUpdate struct {
	SessionUpdate string                `json:"sessionUpdate"`
	Version       int                   `json:"version"`
	Tasks         []observedConsoleTask `json:"tasks"`
	Task          *observedConsoleTask  `json:"task"`
}

func seedFeatureOwnedTask(t *testing.T, p *DispatcherPlugin, child *task.Task) {
	t.Helper()
	child.FeatureID = "feat_" + child.ID
	child.Key = "T001"
	child.Source = "feature"
	feature := task.Feature{
		ID: child.FeatureID, Title: child.Prompt, ImportState: "complete",
		Keys: []string{child.Key}, Tasks: map[string]string{child.Key: child.ID},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatalf("featureStore.Add: %v", err)
	}
	if err := p.store.Add(child); err != nil {
		t.Fatalf("store.Add: %v", err)
	}
}

func newIngressSession(t *testing.T, p *DispatcherPlugin, cwd string) (*fakeACPTaskClient, string) {
	t.Helper()
	short, err := os.MkdirTemp("", "gwd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(short) })
	p.paths.DispatchDir = short
	if err := p.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })

	conn, err := net.Dial("unix", filepath.Join(short, "acp.sock"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	fc := newFakeACPTaskClient(conn)
	t.Cleanup(func() { _ = fc.conn.Close() })

	var newResp protocol.NewSessionResponse
	if err := fc.conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: cwd}, &newResp); err != nil {
		t.Fatalf("session/new: %v", err)
	}
	return fc, newResp.SessionID
}

func waitIngressCustomUpdate(t *testing.T, sessionID, kind string) observedConsoleUpdate {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		for _, update := range ingressUpdatesSnapshot() {
			if update.SessionID != sessionID || update.Update.SessionUpdate != kind {
				continue
			}
			var result observedConsoleUpdate
			if err := json.Unmarshal(update.Update.Raw, &result); err == nil {
				return result
			}
		}
		select {
		case <-deadline:
			t.Fatalf("did not receive custom update %q for session %q", kind, sessionID)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func waitIngressSessionUpdates(t *testing.T, sessionID string, count int) []protocol.SessionUpdate {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		var matching []protocol.SessionUpdate
		for _, update := range ingressUpdatesSnapshot() {
			if update.SessionID == sessionID {
				matching = append(matching, update)
			}
		}
		if len(matching) >= count {
			return matching
		}
		select {
		case <-deadline:
			t.Fatalf("session %q updates = %d, want at least %d", sessionID, len(matching), count)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func ingressUpdatesSnapshot() []protocol.SessionUpdate {
	mu.Lock()
	defer mu.Unlock()
	return append([]protocol.SessionUpdate(nil), ingressUpdates...)
}

func clearIngressUpdates() {
	mu.Lock()
	defer mu.Unlock()
	ingressUpdates = nil
}

type fakeACPTaskClient struct {
	conn *protocol.Conn
}

var (
	ingressUpdates []protocol.SessionUpdate
	mu             sync.Mutex
)

func newFakeACPTaskClient(conn net.Conn) *fakeACPTaskClient {
	fc := &fakeACPTaskClient{conn: protocol.NewConn(conn)}
	fc.conn.HandleNotification(protocol.MethodSessionUpdate, func(params json.RawMessage) {
		var u protocol.SessionUpdate
		if err := json.Unmarshal(params, &u); err == nil {
			mu.Lock()
			ingressUpdates = append(ingressUpdates, u)
			mu.Unlock()
		}
	})
	go func() { _ = fc.conn.Serve() }()
	return fc
}
