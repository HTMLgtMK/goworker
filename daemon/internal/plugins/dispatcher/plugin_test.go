package dispatcher

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// recordingHub 用真实 model.Hub 结构（函数字段）记录注册的命令与事件。
type recordingHub struct {
	mu       sync.Mutex
	commands map[string]model.Command
	tools    map[string]model.Tool
	events   []model.Event
}

func newRecordingHub() (*model.Hub, *recordingHub) {
	rh := &recordingHub{commands: map[string]model.Command{}, tools: map[string]model.Tool{}}
	return &model.Hub{
		RegisterCommand: func(cmd model.Command) error {
			rh.commands[cmd.Name] = cmd
			return nil
		},
		RegisterTool: func(tool model.Tool) error {
			rh.tools[tool.Name] = tool
			return nil
		},
		Notify: func(event model.Event) {
			rh.mu.Lock()
			defer rh.mu.Unlock()
			rh.events = append(rh.events, event)
		},
	}, rh
}

// eventsOfType 返回指定类型的事件载荷。
func (h *recordingHub) eventsOfType(t string) []any {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []any
	for _, e := range h.events {
		if string(e.Type) == t {
			out = append(out, e.Payload)
		}
	}
	return out
}

// commitWorker 模拟干活的 ACP worker：在 cwd 是 git 仓库时产生一个空 commit。
type commitWorker struct {
	conn *protocol.Conn

	mu      sync.Mutex
	workdir string
}

func newCommitWorker(rwc io.ReadWriteCloser) *commitWorker {
	w := &commitWorker{conn: protocol.NewConn(rwc)}
	w.conn.Handle(protocol.MethodInitialize, func(context.Context, json.RawMessage) (any, error) {
		return protocol.InitializeResponse{ProtocolVersion: protocol.Version}, nil
	})
	w.conn.Handle(protocol.MethodSessionNew, func(_ context.Context, params json.RawMessage) (any, error) {
		var req protocol.NewSessionRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, err
		}
		w.mu.Lock()
		w.workdir = req.Cwd
		w.mu.Unlock()
		return protocol.NewSessionResponse{SessionID: "sess_fake"}, nil
	})
	w.conn.Handle(protocol.MethodSessionPrompt, func(_ context.Context, params json.RawMessage) (any, error) {
		var req protocol.PromptRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, err
		}
		_ = w.conn.Notify(protocol.MethodSessionUpdate, protocol.SessionUpdate{
			SessionID: req.SessionID,
			Update: protocol.SessionUpdateBody{
				SessionUpdate: protocol.UpdateAgentMessageChunk,
				Content:       &protocol.ContentBlock{Type: "text", Text: "committing"},
			},
		})
		w.mu.Lock()
		dir := w.workdir
		w.mu.Unlock()
		if dispatch.DetectGit(context.Background(), dir) {
			cmd := exec.Command("git", "-C", dir, "commit", "--allow-empty", "-m", "worker commit")
			if err := cmd.Run(); err != nil {
				return nil, err
			}
		}
		return protocol.PromptResponse{StopReason: protocol.StopEndTurn}, nil
	})
	go func() { _ = w.conn.Serve() }()
	return w
}

// ---- fixtures ----

func newTestPlugin(t *testing.T) (*DispatcherPlugin, *recordingHub) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	dir := t.TempDir()
	cfg := runtimeconfig.DefaultLLM()
	_ = cfg
	runtimeCfg := &runtimeconfig.Config{
		Orchestration: runtimeconfig.OrchestrationConfig{
			DefaultWorker: "fake",
			Workers: []runtimeconfig.WorkerConfig{
				{Name: "fake", Command: "fake"},
				{Name: "claude", Command: "fake"},
				{Name: "codex", Command: "fake"},
			},
		},
	}
	paths := runtimeconfig.Paths{
		AuditDir:    filepath.Join(dir, "audit"),
		DispatchDir: filepath.Join(dir, "dispatch"),
	}
	p := NewPlugin(runtimeCfg, paths)
	hub, rh := newRecordingHub()
	if err := p.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	p.SetOpener(func(context.Context, dispatch.WorkerSpec) (io.ReadWriteCloser, io.Closer, error) {
		clientEnd, agentEnd := net.Pipe()
		w := newCommitWorker(agentEnd)
		t.Cleanup(func() { _ = w.conn.Close() })
		return clientEnd, clientEnd, nil
	})
	t.Cleanup(func() { _ = p.Stop() })
	return p, rh
}

func TestOrchestrationAlwaysRegistersAndIgnoresStandaloneTasks(t *testing.T) {
	dispatchDir, err := os.MkdirTemp("", "gwo")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dispatchDir) })
	legacyTaskPath := filepath.Join(dispatchDir, "tasks.jsonl")
	legacyTaskSnapshot := "{\"id\":\"task_legacy\",\"status\":\"queued\"}\n"
	if err := os.WriteFile(legacyTaskPath, []byte(legacyTaskSnapshot), 0o600); err != nil {
		t.Fatal(err)
	}
	runtimeCfg := &runtimeconfig.Config{Orchestration: runtimeconfig.OrchestrationConfig{
		DefaultWorker: "fake",
		Workers:       []runtimeconfig.WorkerConfig{{Name: "fake", Command: "fake"}},
	}}
	plugin := NewPlugin(runtimeCfg, runtimeconfig.Paths{DispatchDir: dispatchDir})
	hub, recording := newRecordingHub()
	if err := plugin.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() { _ = plugin.Stop() })
	if plugin.featureStore == nil {
		t.Fatal("feature store must always be opened")
	}
	if _, registered := recording.commands["/orchestration"]; !registered {
		t.Fatal("/orchestration must be registered")
	}
	if _, registered := recording.commands["/dispatch"]; registered {
		t.Fatal("legacy /dispatch must not be registered")
	}
	if err := plugin.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	plugin.runFeatureTick()
	plugin.mu.Lock()
	running := len(plugin.running)
	plugin.mu.Unlock()
	if running != 0 {
		t.Fatalf("standalone task was recovered: %d running tasks", running)
	}
	got, err := os.ReadFile(legacyTaskPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != legacyTaskSnapshot {
		t.Fatalf("standalone task file changed: got %q", got)
	}
}

func TestFeatureRecordsSurviveOrchestrationRestart(t *testing.T) {
	dispatchDir := filepath.Join(t.TempDir(), "dispatch")
	cfg := &runtimeconfig.Config{Orchestration: runtimeconfig.OrchestrationConfig{
		DefaultWorker: "fake",
		Workers:       []runtimeconfig.WorkerConfig{{Name: "fake", Command: "fake"}},
	}}
	newPlugin := func() (*DispatcherPlugin, *recordingHub) {
		plugin := NewPlugin(cfg, runtimeconfig.Paths{DispatchDir: dispatchDir})
		hub, recording := newRecordingHub()
		if err := plugin.Init(hub); err != nil {
			t.Fatalf("Init: %v", err)
		}
		t.Cleanup(func() { _ = plugin.Stop() })
		return plugin, recording
	}

	plugin, hub := newPlugin()
	feature := task.Feature{
		ID: "feat_restart", Title: "Restart recovery", Fingerprint: "fingerprint", ImportState: "complete",
		Keys: []string{"T001", "T002"}, Tasks: map[string]string{"T001": "task_restart_done", "T002": "task_restart_rejected"},
	}
	if err := plugin.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	for _, item := range []task.Task{
		{ID: "task_restart_done", FeatureID: feature.ID, Key: "T001", Kind: task.KindGeneral, Status: task.StatusQueued},
		{ID: "task_restart_rejected", FeatureID: feature.ID, Key: "T002", DependsOn: []string{"T001"}, Kind: task.KindGeneral, Status: task.StatusQueued},
	} {
		child := item
		if err := plugin.store.Add(&child); err != nil {
			t.Fatal(err)
		}
		if child.Key == "T001" {
			child.Status = task.StatusCompleted
		} else {
			child.Status = task.StatusFailed
			child.ErrorCode = task.ErrorCodeReviewRejected
		}
		if err := plugin.store.Update(&child); err != nil {
			t.Fatal(err)
		}
	}
	finalizeOutput := runCmd(t, plugin, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(finalizeOutput, "closed_partial") {
		t.Fatalf("finalize output = %q", finalizeOutput)
	}
	if err := plugin.Stop(); err != nil {
		t.Fatal(err)
	}

	reopened, _ := newPlugin()
	storedFeature, ok := reopened.featureStore.Get(feature.ID)
	if !ok || storedFeature.Finalize == nil || storedFeature.Finalize.Status != "closed_partial" || !storedFeature.Finalize.Cleaned {
		t.Fatalf("reopened feature = %+v, found=%t", storedFeature, ok)
	}
	storedChild, ok := reopened.store.Get(feature.Tasks["T002"])
	if !ok || storedChild.FeatureID != feature.ID || storedChild.Key != "T002" || len(storedChild.DependsOn) != 1 || storedChild.DependsOn[0] != "T001" {
		t.Fatalf("reopened feature child = %+v, found=%t", storedChild, ok)
	}
}

func TestDispatcherStoreKeepsStandaloneAndFeatureTasksTogether(t *testing.T) {
	p, _ := newTestPlugin(t)
	now := time.Now()
	standalone := &task.Task{ID: "task_standalone", Kind: task.KindGeneral, Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now}
	featureChild := &task.Task{ID: "task_feature_child", FeatureID: "feat_mixed", Key: "T001", Kind: task.KindGeneral, Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now}
	for _, item := range []*task.Task{standalone, featureChild} {
		if err := p.store.Add(item); err != nil {
			t.Fatalf("store.Add(%s): %v", item.ID, err)
		}
	}

	stored := p.store.List()
	if len(stored) != 2 || stored[0].ID != standalone.ID || stored[0].FeatureID != "" || stored[1].ID != featureChild.ID || stored[1].FeatureID != "feat_mixed" {
		t.Fatalf("task store = %+v, want standalone and feature child together", stored)
	}
}

func runCmd(t *testing.T, p *DispatcherPlugin, hub *recordingHub, name string, args ...string) string {
	t.Helper()
	var out strings.Builder
	cmd, ok := hub.commands[name]
	if !ok {
		t.Fatalf("command %s not registered", name)
	}
	ctx := model.NewContext(context.Background(), func(s string) { out.WriteString(s) }, nil, args)
	if err := cmd.Handler(ctx); err != nil {
		t.Fatalf("%s %v: %v", name, args, err)
	}
	return out.String()
}

func waitForStatus(t *testing.T, p *DispatcherPlugin, id string, want task.Status) task.Task {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		tk, ok := p.store.Get(id)
		if ok && tk.Status == want {
			return tk
		}
		select {
		case <-deadline:
			tk, _ := p.store.Get(id)
			t.Fatalf("task %s status = %+v, want %s", id, tk, want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// ---- tests ----

func setTaskStatus(t *testing.T, p *DispatcherPlugin, tk *task.Task, status task.Status) {
	t.Helper()
	if err := tk.Transition(status); err != nil {
		t.Fatalf("transition %s: %v", status, err)
	}
	if err := p.updateTask(tk); err != nil {
		t.Fatalf("update task %s: %v", tk.ID, err)
	}
}

func appendTaskEvent(t *testing.T, p *DispatcherPlugin, taskID, update string) {
	t.Helper()
	if err := p.eventLog.Append(task.TaskEvent{TaskID: taskID, Type: task.EventUpdate, Update: []byte(update)}); err != nil {
		t.Fatalf("append review event: %v", err)
	}
}

func TestPlugin_LiveRoutesKeepOtherSessionsWhenRemovingOne(t *testing.T) {
	p, _ := newTestPlugin(t)
	first := acpRoute{server: &dispatch.Server{}, sessionID: "first"}
	second := acpRoute{server: &dispatch.Server{}, sessionID: "second"}

	p.addLiveRoute("task_routes", first)
	p.addLiveRoute("task_routes", second)
	p.removeLiveRoute("task_routes", first)

	routes := p.snapshotLiveRoutes("task_routes")
	if len(routes) != 1 || routes[0] != second {
		t.Fatalf("routes after removal = %+v, want only second", routes)
	}
	p.removeLiveRoute("task_routes", second)
	if routes := p.snapshotLiveRoutes("task_routes"); len(routes) != 0 {
		t.Fatalf("routes after final removal = %+v, want none", routes)
	}
}

func TestPlugin_WorkersListing(t *testing.T) {
	p, hub := newTestPlugin(t)
	out := runCmd(t, p, hub, "/orchestration", "workers")
	if !strings.Contains(out, "fake") || !strings.Contains(out, "→") {
		t.Errorf("workers output = %q", out)
	}
}

// ---- git fixtures ----

func initGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	git := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q")
	git("config", "user.email", "dispatch@test")
	git("config", "user.name", "dispatch")
	git("commit", "--allow-empty", "-q", "-m", "init")
	return dir
}

// waitForReview 等待任务进入待 review（RUNNING + PENDING REVIEW 交互）。
func waitForReview(t *testing.T, p *DispatcherPlugin, id string) task.Interaction {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if item, ok := p.pendingReview(id); ok {
			return item
		}
		if tk, ok := p.store.Get(id); ok && tk.Status.Terminal() {
			t.Fatalf("task %s ended terminal %s before review", id, tk.Status)
		}
		select {
		case <-deadline:
			tk, _ := p.store.Get(id)
			t.Fatalf("task %s did not enter review: %+v", id, tk)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// seedPendingReview 把任务置为 RUNNING + SUSPENDED 执行 + PENDING REVIEW 交互。
func seedPendingReview(t *testing.T, p *DispatcherPlugin, taskID string) task.Interaction {
	t.Helper()
	tk, ok := p.store.Get(taskID)
	if !ok {
		t.Fatalf("task %s not found", taskID)
	}
	if tk.Status != task.StatusRunning {
		tk.Status = task.StatusRunning
		if err := p.store.Update(&tk); err != nil {
			t.Fatal(err)
		}
	}
	if tk.CurrentExecutionID == "" {
		exec, err := p.orch.Executions().BeginNew(taskID, "acp")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.orch.Executions().Start(exec.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := p.orch.Executions().Suspend(exec.ID); err != nil {
			t.Fatal(err)
		}
		tk, _ = p.store.Get(taskID)
		tk.Status = task.StatusRunning
		tk.CurrentExecutionID = exec.ID
		if err := p.store.Update(&tk); err != nil {
			t.Fatal(err)
		}
	}
	item := task.NewInteraction(taskID, tk.CurrentExecutionID, task.InteractionReview)
	item.RequestedBy = "test"
	created, err := p.interactionsM.Request(&item)
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func TestPlugin_RestartExpiresRuntimeInteractionsAndKeepsReview(t *testing.T) {
	dispatchDir := filepath.Join(t.TempDir(), "dispatch")
	cfg := &runtimeconfig.Config{Orchestration: runtimeconfig.OrchestrationConfig{
		DefaultWorker: "fake",
		Workers:       []runtimeconfig.WorkerConfig{{Name: "fake", Command: "fake"}},
	}}
	paths := runtimeconfig.Paths{DispatchDir: dispatchDir}
	plugin, _ := func() (*DispatcherPlugin, *recordingHub) {
		p := NewPlugin(cfg, paths)
		hub, rh := newRecordingHub()
		if err := p.Init(hub); err != nil {
			t.Fatalf("Init: %v", err)
		}
		return p, rh
	}()

	now := time.Now()
	feature := task.Feature{
		ID: "feat_restart_review", Title: "restart", ImportState: "complete",
		Keys: []string{"T001", "T002"}, Tasks: map[string]string{"T001": "task_review_restart", "T002": "task_approval_restart"},
	}
	if err := plugin.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	for _, tk := range []*task.Task{
		{ID: "task_review_restart", Source: "feature", FeatureID: feature.ID, Key: "T001", Kind: task.KindGeneral, Repo: t.TempDir(), Worker: "fake", Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now},
		{ID: "task_approval_restart", Source: "feature", FeatureID: feature.ID, Key: "T002", Kind: task.KindGeneral, Repo: t.TempDir(), Worker: "fake", Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now},
	} {
		if err := plugin.store.Add(tk); err != nil {
			t.Fatal(err)
		}
	}
	review := seedPendingReview(t, plugin, "task_review_restart")
	seedPendingReview(t, plugin, "task_approval_restart")
	// 把 T002 的 review 交互替换成 APPROVAL（模拟 Worker 回调等待审批时崩溃）
	for _, item := range plugin.interactionsM.PendingByTask("task_approval_restart") {
		if _, _, err := plugin.interactionsM.Settle(item.ID, task.InteractionCancelled, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	approval := task.NewInteraction("task_approval_restart", "exec_approval_restart", task.InteractionApproval)
	approval.RequestedBy = "fake"
	if _, err := plugin.interactionsM.Request(&approval); err != nil {
		t.Fatal(err)
	}
	if err := plugin.Stop(); err != nil {
		t.Fatal(err)
	}

	reopened := NewPlugin(cfg, paths)
	hub, _ := newRecordingHub()
	if err := reopened.Init(hub); err != nil {
		t.Fatalf("reopen Init: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Stop() })

	storedApproval, ok := reopened.interactionsM.Get(approval.ID)
	if !ok || storedApproval.Status != task.InteractionCancelled {
		t.Fatalf("approval interaction after restart = %+v ok=%v, want cancelled", storedApproval, ok)
	}
	storedReview, ok := reopened.interactionsM.Get(review.ID)
	if !ok || storedReview.Status != task.InteractionPending {
		t.Fatalf("review interaction after restart = %+v ok=%v, want pending", storedReview, ok)
	}
	exec, ok := reopened.orch.Executions().Get(review.ExecutionID)
	if !ok || exec.Status != task.ExecutionSuspended {
		t.Fatalf("review execution after restart = %+v ok=%v, want suspended", exec, ok)
	}

	// 重启后 Pending REVIEW 仍可处理：resolve → 交付完成
	reopened.doResolve(context.Background(), "task_review_restart", "req-restart", func(string) {})
	done, _ := reopened.store.Get("task_review_restart")
	if done.Status != task.StatusCompleted {
		t.Fatalf("task after postponed review resolve = %+v", done)
	}
}
