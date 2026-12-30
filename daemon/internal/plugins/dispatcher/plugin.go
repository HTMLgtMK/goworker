// Package dispatcher adapts Feature orchestration to daemon plugins.
package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// DispatcherPlugin owns Feature task storage, scheduling, and worker lifecycles.
type DispatcherPlugin struct {
	cfg   *runtimeconfig.Config
	paths runtimeconfig.Paths
	hub   *model.Hub

	store         *task.Store
	featureStore  *task.FeatureStore
	executions    *task.ExecutionStore
	interactions  *task.InteractionStore
	interactionsM *dispatch.InteractionManager
	bus           *dispatch.EventBus
	eventLog      *task.EventLog
	orch          *dispatch.Orchestrator

	// running 追踪在跑的任务：taskID → cancel。Stop 时统一取消并等待退出。
	// Feature 子任务必须登记在 running，避免 cancel 清理 worker 正在使用的 worktree。
	mu            sync.Mutex
	running       map[string]context.CancelFunc
	wg            sync.WaitGroup
	featureTicks  chan struct{}
	featureTickMu sync.Mutex
	// transitionMu 串行化任务终态迁移与交付节点（resolve/reject/cancel/deliver）：
	// 这些操作都是 Get→检查→Transition→Update，无 CAS 时并发 resolve+reject
	// 会以最后写入者获胜；人工交付与自动交付也必须串行执行 ff 合并。
	transitionMu sync.Mutex

	// ACP 入口：socket listener、活跃连接与任务→连接的进度路由
	listener    net.Listener
	apiListener net.Listener
	apiServer   *http.Server
	acpServers  map[*dispatch.Server]struct{}
	// stopped 在 Stop 时关闭：acceptLoop 与 Stop 的登记竞态窗口内，
	// 晚到的连接直接关掉，不会登记进 Stop 快照之外的死角（评审 M5）。
	stopped    chan struct{}
	liveRoutes map[string][]acpRoute
}

type acpRoute struct {
	server    *dispatch.Server
	sessionID string
}

// addLiveRoute 登记观察者路由（--attach 期间）。同一 route 重复登记会被忽略：
// 一个连接可能反复 attach 同一任务，路由表不该跟着膨胀。
func (p *DispatcherPlugin) addLiveRoute(taskID string, route acpRoute) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, existing := range p.liveRoutes[taskID] {
		if existing == route {
			return
		}
	}
	p.liveRoutes[taskID] = append(p.liveRoutes[taskID], route)
}

func (p *DispatcherPlugin) removeLiveRoute(taskID string, route acpRoute) {
	p.mu.Lock()
	defer p.mu.Unlock()

	routes := p.liveRoutes[taskID]
	for index, current := range routes {
		if current == route {
			routes = append(routes[:index:index], routes[index+1:]...)
			break
		}
	}
	if len(routes) == 0 {
		delete(p.liveRoutes, taskID)
		return
	}
	p.liveRoutes[taskID] = routes
}

// snapshotLiveRoutes 返回观察者路由的副本。
func (p *DispatcherPlugin) snapshotLiveRoutes(taskID string) []acpRoute {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]acpRoute(nil), p.liveRoutes[taskID]...)
}

// NewPlugin constructs the orchestration plugin.
func NewPlugin(cfg *runtimeconfig.Config, paths runtimeconfig.Paths) *DispatcherPlugin {
	return &DispatcherPlugin{
		cfg:          cfg,
		paths:        paths,
		running:      make(map[string]context.CancelFunc),
		acpServers:   make(map[*dispatch.Server]struct{}),
		stopped:      make(chan struct{}),
		featureTicks: make(chan struct{}, 1),
		liveRoutes:   make(map[string][]acpRoute),
	}
}

func (p *DispatcherPlugin) Name() string { return "orchestration" }

func (p *DispatcherPlugin) Init(h *model.Hub) error {
	p.hub = h

	store, err := task.Open(filepath.Join(p.paths.DispatchDir, "tasks.jsonl"))
	if err != nil {
		return fmt.Errorf("orchestration: open task store: %w", err)
	}
	p.store = store
	featureStore, err := task.OpenFeatures(filepath.Join(p.paths.DispatchDir, "features.jsonl"))
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("orchestration: open feature store: %w", err)
	}
	p.featureStore = featureStore
	executions, err := task.OpenExecutions(filepath.Join(p.paths.DispatchDir, "executions.jsonl"))
	if err != nil {
		_ = featureStore.Close()
		_ = store.Close()
		return fmt.Errorf("orchestration: open execution store: %w", err)
	}
	p.executions = executions
	interactions, err := task.OpenInteractions(filepath.Join(p.paths.DispatchDir, "interactions.jsonl"))
	if err != nil {
		_ = executions.Close()
		_ = featureStore.Close()
		_ = store.Close()
		return fmt.Errorf("orchestration: open interaction store: %w", err)
	}
	p.interactions = interactions
	p.interactionsM = dispatch.NewInteractionManager(interactions)
	p.interactionsM.SetOnSettled(func(item task.Interaction, settled bool) {
		if !settled {
			return
		}
		// 非 REVIEW 交互（工具审批/补充输入/选择）完成后恢复挂起的 Execution（沿用原 ID）。
		if item.Type != task.InteractionReview && item.ExecutionID != "" && p.orch != nil {
			if exec, ok := p.orch.Executions().Get(item.ExecutionID); ok &&
				exec.Status == task.ExecutionSuspended &&
				len(p.interactionsM.PendingByExecution(item.ExecutionID)) == 0 {
				if _, err := p.orch.Executions().Resume(item.ExecutionID); err != nil {
					slog.Warn("orchestration: resume execution after interaction", "execution", item.ExecutionID, "error", err)
				}
			}
		}
		p.publishInteractionEvent(item)
		p.requestFeatureTick()
	})
	eventLog, err := task.OpenEventLog(filepath.Join(p.paths.DispatchDir, "task-events.jsonl"))
	if err != nil {
		_ = interactions.Close()
		_ = executions.Close()
		_ = featureStore.Close()
		_ = store.Close()
		return fmt.Errorf("orchestration: open task event log: %w", err)
	}
	p.eventLog = eventLog
	p.orch = dispatch.NewOrchestrator(store)
	p.orch.SetExecutionStore(executions)
	p.orch.SetInteractionStore(interactions)
	p.bus = dispatch.NewEventBus(1024)
	p.orch.SetStatusListener(func(t *task.Task, from, to task.Status) {
		p.notifyStatus(t, from, to)
		p.requestFeatureTick()
	})
	p.orch.SetEventListener(func(evt dispatch.DomainEvent) { p.bus.Publish(evt) })
	p.orch.SetProgress(func(taskID string, u protocol.SessionUpdateBody) {
		if err := p.eventLog.Append(task.TaskEvent{
			TaskID: taskID,
			Type:   task.EventUpdate,
			Update: updatePayload(u),
		}); err != nil {
			slog.Error("orchestration: append task update", "task", taskID, "error", err)
		}
		slog.Debug("orchestration progress", "task", taskID, "kind", u.SessionUpdate)
		if u.Content != nil {
			p.hub.Notify(model.Event{
				Type: model.EventType(task.EventTaskProgress),
				Payload: task.ProgressEvent{
					TaskID:  taskID,
					Kind:    u.SessionUpdate,
					Summary: task.Summarize(u.SessionUpdate, u.Content.Text, 48),
				},
			})
		}
	})
	p.expireStaleRuntimeInteractions()
	p.resumeFeatureImports()

	if err := p.registerFeatureAgentTools(h); err != nil {
		return err
	}
	return h.RegisterCommand(model.Command{
		Name:        "/orchestration",
		Description: "导入、查看和管理 feature 编排",
		Handler:     p.handleFeature,
	})
}

// SetOpener 注入 worker 连接方式（测试用）。
func (p *DispatcherPlugin) SetOpener(op dispatch.Opener) { p.orch.SetOpener(op) }

// Start opens the internal ACP console used for Feature snapshots, actions, and child-task trace.
// The socket path remains <DispatchDir>/acp.sock.
func (p *DispatcherPlugin) Start() error {
	sockPath := filepath.Join(p.paths.DispatchDir, "acp.sock")
	_ = os.Remove(sockPath) // 残留 socket 会 bind 失败
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("orchestration: listen %s: %w", sockPath, err)
	}
	p.listener = ln

	apiSock := filepath.Join(p.paths.DispatchDir, "api.sock")
	_ = os.Remove(apiSock)
	apiListener, err := net.Listen("unix", apiSock)
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("orchestration: listen %s: %w", apiSock, err)
	}
	_ = os.Chmod(apiSock, 0o600)
	p.apiListener = apiListener
	p.apiServer = &http.Server{
		Handler:           p.apiHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		if err := p.apiServer.Serve(apiListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Warn("orchestration: REST/SSE server stopped", "err", err)
		}
	}()

	p.wg.Add(1)
	go p.acceptLoop()
	p.wg.Add(1)
	go p.featureSchedulerLoop()
	p.requestFeatureTick()
	slog.Info("orchestration: ACP console listening", "socket", sockPath)
	return nil
}

func (p *DispatcherPlugin) acceptLoop() {
	defer p.wg.Done()
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return // listener 已关闭
		}
		server := dispatch.ServeConn(conn, &acpIngress{plugin: p})
		p.mu.Lock()
		select {
		case <-p.stopped:
			// Stop 快照之后才登记上来的连接：立即关闭，避免泄漏
			p.mu.Unlock()
			_ = server.Close()
			continue
		default:
		}
		p.acpServers[server] = struct{}{}
		p.mu.Unlock()
		// 连接结束即从表里摘除：长期运行的 daemon 不为每次重连积一个 Server
		go func() {
			<-server.Done()
			p.mu.Lock()
			delete(p.acpServers, server)
			p.mu.Unlock()
		}()
	}
}

func (p *DispatcherPlugin) Stop() error {
	p.mu.Lock()
	select {
	case <-p.stopped:
		// 幂等：测试显式 Stop + cleanup Stop 会走到这里
		p.mu.Unlock()
		return nil
	default:
	}
	close(p.stopped)
	if p.listener != nil {
		_ = p.listener.Close()
	}
	if p.apiServer != nil {
		_ = p.apiServer.Close()
	}
	for server := range p.acpServers {
		_ = server.Close()
	}
	for _, cancel := range p.running {
		cancel()
	}
	p.mu.Unlock()
	p.wg.Wait()
	// 等待运行中的 Feature 子任务结束后再关闭 store/eventLog，避免最终快照丢失。
	deadline := time.Now().Add(10 * time.Second)
	for {
		p.mu.Lock()
		n := len(p.running)
		p.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			slog.Warn("orchestration stop: tasks still running after grace", "count", n)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = os.Remove(filepath.Join(p.paths.DispatchDir, "acp.sock"))
	_ = os.Remove(filepath.Join(p.paths.DispatchDir, "api.sock"))
	if p.eventLog != nil {
		if err := p.eventLog.Close(); err != nil {
			return err
		}
	}
	if p.featureStore != nil {
		if err := p.featureStore.Close(); err != nil {
			return err
		}
	}
	if p.interactions != nil {
		if err := p.interactions.Close(); err != nil {
			return err
		}
	}
	if p.executions != nil {
		if err := p.executions.Close(); err != nil {
			return err
		}
	}
	if p.store != nil {
		return p.store.Close()
	}
	return nil
}

// acpIngress handles Feature console queries, Feature-scoped actions, and child-task observation.
type acpIngress struct {
	plugin *DispatcherPlugin

	mu       sync.Mutex
	sessions map[string]string // ACP sessionID → 提交方声明的工作目录
	roles    map[string]string
}

func (h *acpIngress) SetSession(sessionID, cwd string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.sessions == nil {
		h.sessions = make(map[string]string)
	}
	h.sessions[sessionID] = cwd
}

func (h *acpIngress) SetSessionMetadata(sessionID string, metadata map[string]json.RawMessage) {
	role := "viewer"
	var goworkerMeta struct {
		Role string `json:"role"`
	}
	if raw, ok := metadata["goworker"]; ok && json.Unmarshal(raw, &goworkerMeta) == nil && goworkerMeta.Role == "operator" {
		role = "operator"
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.roles == nil {
		h.roles = make(map[string]string)
	}
	h.roles[sessionID] = role
}

func (h *acpIngress) role(sessionID string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.roles[sessionID] == "operator" {
		return "operator"
	}
	return "viewer"
}

func (h *acpIngress) cwd(sessionID string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sessions[sessionID]
}

// Run accepts Feature console queries and feature-owned task observation.
func (h *acpIngress) Run(ctx context.Context, sessionID, prompt string, rep dispatch.Reporter) (string, error) {
	if h.cwd(sessionID) == "" {
		return "", statusError("missing session cwd")
	}
	trim := strings.TrimSpace

	switch {
	case trim(prompt) == "" || strings.HasPrefix(trim(prompt), "#"):
		return "", statusError("empty prompt")
	case prompt == "--console/orchestration/tasks" || strings.HasPrefix(prompt, "--console/orchestration/tasks "):
		return h.consoleOrchestrationTasks(sessionID, trim(strings.TrimPrefix(prompt, "--console/orchestration/tasks")), rep)
	case prompt == "--console/task" || strings.HasPrefix(prompt, "--console/task "):
		return h.consoleTask(sessionID, trim(strings.TrimPrefix(prompt, "--console/task")), rep)
	case prompt == "--console/features" || strings.HasPrefix(prompt, "--console/features "):
		return h.consoleFeatures(sessionID, trim(strings.TrimPrefix(prompt, "--console/features")), rep)
	case prompt == "--console/feature-diff" || strings.HasPrefix(prompt, "--console/feature-diff "):
		return h.consoleFeatureDiff(sessionID, trim(strings.TrimPrefix(prompt, "--console/feature-diff")), rep)
	case prompt == "--console/feature" || strings.HasPrefix(prompt, "--console/feature "):
		return h.consoleFeature(sessionID, trim(strings.TrimPrefix(prompt, "--console/feature")), rep)
	case prompt == "--orchestration/action" || strings.HasPrefix(prompt, "--orchestration/action "):
		return h.orchestrationAction(ctx, sessionID, trim(strings.TrimPrefix(prompt, "--orchestration/action")), rep)
	case prompt == "--attach" || strings.HasPrefix(prompt, "--attach "):
		return h.attach(ctx, sessionID, trim(strings.TrimPrefix(prompt, "--attach")), rep)
	case strings.HasPrefix(trim(prompt), "--"):
		return "", statusError(fmt.Sprintf("unknown directive %q", trim(prompt)))
	default:
		return "", statusError("ordinary free-text task submission is not supported; import a Feature manifest")
	}
}

type consolePendingInteractionDTO struct {
	ID     string                 `json:"id"`
	Type   task.InteractionType   `json:"type"`
	Status task.InteractionStatus `json:"status"`
}

type consoleTaskSummaryDTO struct {
	ID                  string                         `json:"id"`
	Source              string                         `json:"source"`
	Kind                string                         `json:"kind"`
	Status              string                         `json:"status"`
	DisplayStatus       string                         `json:"display_status,omitempty"`
	Worker              string                         `json:"worker"`
	Prompt              string                         `json:"prompt"`
	FeatureID           string                         `json:"feature_id,omitempty"`
	FeatureTaskKey      string                         `json:"feature_task_key,omitempty"`
	CurrentExecutionID  string                         `json:"current_execution_id,omitempty"`
	ErrorCode           string                         `json:"error_code,omitempty"`
	PendingInteractions []consolePendingInteractionDTO `json:"pending_interactions,omitempty"`
	CreatedAt           string                         `json:"created_at"`
	UpdatedAt           string                         `json:"updated_at"`
	ExpiresAt           string                         `json:"expires_at,omitempty"`
}

type consoleTaskDetailDTO struct {
	consoleTaskSummaryDTO
	Repo          string           `json:"repo,omitempty"`
	BaseCommit    string           `json:"base_commit,omitempty"`
	Worktree      string           `json:"worktree,omitempty"`
	Branch        string           `json:"branch,omitempty"`
	WorkerSession string           `json:"worker_session,omitempty"`
	Commits       []string         `json:"commits,omitempty"`
	Error         string           `json:"error,omitempty"`
	Executions    []task.Execution `json:"executions,omitempty"`
}

type consoleCatalogUpdate struct {
	SessionUpdate string                  `json:"sessionUpdate"`
	Version       int                     `json:"version"`
	Tasks         []consoleTaskSummaryDTO `json:"tasks"`
	Task          *consoleTaskDetailDTO   `json:"task,omitempty"`
}

func (h *acpIngress) consoleOrchestrationTasks(sessionID, args string, rep dispatch.Reporter) (string, error) {
	if args != "" {
		return "", statusError("usage: --console/orchestration/tasks")
	}
	features := h.plugin.featureStore.List()
	children := make([]task.Task, 0)
	for _, feature := range features {
		for _, child := range h.plugin.tasksForFeature(feature) {
			if child.FeatureID != feature.ID || feature.Tasks[child.Key] != child.ID || child.Key == "" {
				continue
			}
			children = append(children, child)
		}
	}
	sort.SliceStable(children, func(i, j int) bool {
		return children[i].UpdatedAt.After(children[j].UpdatedAt)
	})
	summaries := make([]consoleTaskSummaryDTO, 0, len(children))
	for _, child := range children {
		summaries = append(summaries, h.plugin.consoleTaskSummary(child))
	}
	return h.writeConsoleUpdate(sessionID, rep, consoleCatalogUpdate{
		SessionUpdate: "goworker_orchestration_task_list", Version: 1, Tasks: summaries,
	})
}

func (h *acpIngress) featureOwnedTask(id string) (task.Task, bool) {
	item, ok := h.plugin.store.Get(id)
	if !ok || item.FeatureID == "" || item.Key == "" {
		return task.Task{}, false
	}
	feature, ok := h.plugin.featureStore.Get(item.FeatureID)
	if !ok || feature.Tasks[item.Key] != item.ID {
		return task.Task{}, false
	}
	return item, true
}

func (h *acpIngress) consoleTask(sessionID, args string, rep dispatch.Reporter) (string, error) {
	id, err := parseConsoleTaskArgs(args)
	if err != nil {
		return "", statusError(err.Error())
	}
	item, ok := h.featureOwnedTask(id)
	if !ok {
		return "", statusError(fmt.Sprintf("feature task %q not found", id))
	}
	detail := h.plugin.consoleTaskDetail(item)
	return h.writeConsoleUpdate(sessionID, rep, consoleCatalogUpdate{
		SessionUpdate: "goworker_task_detail", Version: 1, Task: &detail,
	})
}

func parseConsoleTaskArgs(args string) (string, error) {
	parts := strings.Fields(args)
	if len(parts) != 1 {
		return "", fmt.Errorf("usage: --console/task <task_id>")
	}
	return parts[0], nil
}

func (h *acpIngress) writeConsoleUpdate(sessionID string, rep dispatch.Reporter, update consoleCatalogUpdate) (string, error) {
	data, err := json.Marshal(update)
	if err != nil {
		return "", statusError(fmt.Sprintf("encode console catalog: %v", err))
	}
	rep.Update(sessionID, protocol.SessionUpdateBody{Raw: data})
	return protocol.StopEndTurn, nil
}

func (p *DispatcherPlugin) consoleTaskSummary(item task.Task) consoleTaskSummaryDTO {
	pending := p.interactionsM.PendingByTask(item.ID)
	refs := make([]consolePendingInteractionDTO, 0, len(pending))
	for _, entry := range pending {
		refs = append(refs, consolePendingInteractionDTO{ID: entry.ID, Type: entry.Type, Status: entry.Status})
	}
	var execPtr *task.Execution
	if item.CurrentExecutionID != "" {
		if exec, ok := p.orch.Executions().Get(item.CurrentExecutionID); ok {
			execPtr = &exec
		}
	}
	return consoleTaskSummaryDTO{
		ID: item.ID, Source: item.Source, Kind: string(item.Kind), Status: string(item.Status),
		DisplayStatus: task.DisplayStatus(item, execPtr, pending),
		Worker:        item.Worker,
		Prompt:        item.Prompt, FeatureID: item.FeatureID, FeatureTaskKey: item.Key,
		CurrentExecutionID: item.CurrentExecutionID, ErrorCode: item.ErrorCode,
		PendingInteractions: refs,
		CreatedAt:           formatConsoleTime(item.CreatedAt), UpdatedAt: formatConsoleTime(item.UpdatedAt),
		ExpiresAt: formatConsoleTime(item.ExpiresAt),
	}
}

func (p *DispatcherPlugin) consoleTaskDetail(item task.Task) consoleTaskDetailDTO {
	commits := append([]string(nil), item.Commits...)
	return consoleTaskDetailDTO{
		consoleTaskSummaryDTO: p.consoleTaskSummary(item), Repo: item.Repo, BaseCommit: item.BaseCommit,
		Worktree: item.Worktree, Branch: item.Branch, WorkerSession: item.WorkerSession, Commits: commits, Error: item.Error,
		Executions: p.orch.Executions().ListByTask(item.ID),
	}
}

func formatConsoleTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func (h *acpIngress) attach(ctx context.Context, sessionID, args string, rep dispatch.Reporter) (string, error) {
	id, err := parseAttachArgs(args)
	if err != nil {
		return "", statusError(err.Error())
	}
	if _, ok := h.featureOwnedTask(id); !ok {
		return "", statusError(fmt.Sprintf("feature task %q not found", id))
	}

	// 观察者路由：attach 是唯一能在任务运行中看到它的入口，因此也是异步任务
	// （detach / 重启恢复）唯一的权限裁决通道。登记后该连接的 permission 请求
	// 才会被 askPermissionPolicy 扇出到这里。
	if server, ok := rep.(*dispatch.Server); ok {
		route := acpRoute{server: server, sessionID: sessionID}
		h.plugin.addLiveRoute(id, route)
		defer h.plugin.removeLiveRoute(id, route)
	}

	history, cursor, live, unsubscribe := h.plugin.eventLog.Subscribe(id)
	defer unsubscribe()
	h.writeAttachedUpdates(id, 0, rep, sessionID, history, false)
	if _, ok := h.plugin.store.Get(id); !ok {
		return "", statusError(fmt.Sprintf("task %q not found", id))
	}
	if h.plugin.attachComplete(id) {
		return protocol.StopEndTurn, nil
	}

	for {
		select {
		case <-ctx.Done():
			return protocol.StopEndTurn, nil
		case <-live:
			events, next := h.plugin.eventLog.EventsAfter(id, cursor)
			complete := h.writeAttachedUpdates(id, cursor, rep, sessionID, events, true)
			cursor = next
			if !complete {
				complete = h.plugin.attachComplete(id)
			}
			if complete {
				return protocol.StopEndTurn, nil
			}
		}
	}
}

func parseAttachArgs(args string) (string, error) {
	parts := strings.Fields(args)
	if len(parts) != 1 {
		return "", fmt.Errorf("usage: --attach <task_id>")
	}
	return parts[0], nil
}

func (h *acpIngress) writeAttachedUpdates(taskID string, cursor int, rep dispatch.Reporter, sessionID string, events []task.TaskEvent, completeOnStatus bool) bool {
	complete := false
	for index, event := range events {
		if event.Type == task.EventStatus {
			complete = complete || completeOnStatus && tailComplete(event.To)
			continue
		}
		if event.Type != task.EventUpdate {
			continue
		}

		var update protocol.SessionUpdateBody
		if err := json.Unmarshal(event.Update, &update); err != nil || update.SessionUpdate == "" {
			if err == nil {
				err = fmt.Errorf("missing sessionUpdate")
			}
			slog.Warn("orchestration: skip malformed task update", "task", taskID, "cursor", cursor+index, "error", err)
			continue
		}
		rep.Update(sessionID, update)
	}
	return complete
}

func (p *DispatcherPlugin) maxParallel() int {
	if p.cfg.Orchestration.MaxParallel <= 0 {
		return 1
	}
	return p.cfg.Orchestration.MaxParallel
}

// resolveWorker 派发 worker：显式指定 > 关键词路由 > default_worker。
func (p *DispatcherPlugin) resolveWorker(explicit, prompt string, write func(string)) (string, bool) {
	if explicit != "" {
		if _, ok := p.cfg.Orchestration.Worker(explicit); !ok {
			write(fmt.Sprintf("✘ worker %q 未配置（/orchestration workers 查看）\n", explicit))
			return "", false
		}
		return explicit, true
	}
	if name, ok := p.cfg.Orchestration.MatchWorker(prompt); ok {
		return name, true
	}
	name, err := p.cfg.Orchestration.ResolveDefaultWorker()
	if err != nil {
		write("✘ " + err.Error() + "\n")
		return "", false
	}
	return name, true
}

// notifyStatus 广播状态迁移事件（save diff 与插件侧流转共用）。
func (p *DispatcherPlugin) notifyStatus(t *task.Task, from, to task.Status) {
	if from == to {
		return
	}
	if err := p.eventLog.Append(task.TaskEvent{
		TaskID: t.ID,
		Type:   task.EventStatus,
		From:   from,
		To:     to,
	}); err != nil {
		slog.Error("orchestration: append task status", "task", t.ID, "error", err)
	}
	p.hub.Notify(model.Event{
		Type: model.EventType(task.EventTaskStatus),
		Payload: task.StatusEvent{
			TaskID: t.ID, From: from, To: to, Kind: t.Kind, Worker: t.Worker,
		},
	})
	if p.bus != nil {
		evtType := "task.updated"
		switch {
		case from == "":
			evtType = "task.created"
		case to == task.StatusQueued && from == task.StatusCreated:
			evtType = "task.queued"
		case to == task.StatusRunning && from == task.StatusQueued:
			evtType = "task.started"
		case to == task.StatusCompleted:
			evtType = "task.completed"
		case to == task.StatusFailed:
			evtType = "task.failed"
		case to == task.StatusCancelled:
			evtType = "task.cancelled"
		}
		p.bus.Publish(dispatch.DomainEvent{
			Type: evtType, TaskID: t.ID, ExecutionID: t.CurrentExecutionID, FeatureID: t.FeatureID,
			Data: map[string]any{"from": string(from), "to": string(to)},
		})
		if from == "" && to == task.StatusQueued {
			p.bus.Publish(dispatch.DomainEvent{
				Type: "task.queued", TaskID: t.ID, FeatureID: t.FeatureID,
				Data: map[string]any{"status": string(to)},
			})
		}
	}
}

func (p *DispatcherPlugin) publishFeatureEvent(evtType, featureID string) {
	if p.bus == nil {
		return
	}
	p.bus.Publish(dispatch.DomainEvent{Type: evtType, FeatureID: featureID})
}

// updateTask 插件侧流转的落盘 + 事件广播（统一经 TaskService 写路径）。
func (p *DispatcherPlugin) updateTask(t *task.Task) error {
	return p.orch.Tasks().Save(t)
}

// runOptions 按 worker 配置生成派发选项：无人值守权限应答策略。
// taskID 为空时 "ask" 退化为拒绝（ask 需要任务身份才能定位订阅者）。
// runCtx 用于把任务取消传导进挂起的权限 fan-out：jsonrpc 的请求 ctx 不随
// 任务取消（见 protocol.Conn.dispatch），不并上去的话 cancel 期间挂在
// ACP 观察者上的提问会一直等用户答复（评审 I2）。
func (p *DispatcherPlugin) runOptions(worker, taskID string, runCtx context.Context) []dispatch.RunOption {
	w, ok := p.cfg.Orchestration.Worker(worker)
	if !ok {
		return nil // 未知 worker：默认拒绝
	}
	switch w.OnPermission {
	case "allow":
		return []dispatch.RunOption{dispatch.WithPermissionPolicy(
			func(_ context.Context, req protocol.PermissionRequest) (string, error) {
				// 精确匹配 ACP 的 PermissionOptionKind 枚举，不用子串：Contains 会把
				// 未来的 "disallow_*" 之类也判成 allow，静默放行。
				for _, opt := range req.Options {
					if opt.Kind == "allow_once" || opt.Kind == "allow_always" {
						return opt.OptionID, nil
					}
				}
				if len(req.Options) > 0 {
					return req.Options[0].OptionID, nil
				}
				return "", fmt.Errorf("worker requested permission with no options")
			},
		)}
	case "ask":
		if taskID == "" {
			return nil // 无任务身份 = 问不到人，保守拒绝
		}
		return []dispatch.RunOption{dispatch.WithPermissionPolicy(p.askPermissionApproval(worker, taskID, runCtx))}
	default:
		return nil // "" / "deny"：默认拒绝
	}
}

// askPermissionApproval 把 ACP 工具权限审批收敛为 APPROVAL Interaction：
// 请求进来先持久化 PENDING 交互并挂起 Execution，回答到达后幂等结算并恢复执行。
// 过渡期内回调路由（看板/观察者）仍作为 ACP Runtime Adapter 的内部实现保留，
// 领域层只认 Interaction 一种审批状态。
func (p *DispatcherPlugin) askPermissionApproval(worker, taskID string, runCtx context.Context) func(context.Context, protocol.PermissionRequest) (string, error) {
	return func(pctx context.Context, req protocol.PermissionRequest) (string, error) {
		ctx, cancel := context.WithCancel(pctx)
		defer cancel()
		go func() {
			select {
			case <-runCtx.Done():
				cancel()
			case <-ctx.Done():
			}
		}()

		interactionID := ""
		if tk, ok := p.store.Get(taskID); ok && tk.CurrentExecutionID != "" && p.interactionsM != nil {
			payload, _ := json.Marshal(map[string]any{
				"tool_call": req.ToolCall,
				"options":   req.Options,
			})
			item := task.NewInteraction(taskID, tk.CurrentExecutionID, task.InteractionApproval)
			item.RequestedBy = worker
			item.Assignee = "acp-observers"
			item.Payload = payload
			created, err := p.interactionsM.Request(&item)
			if err == nil {
				interactionID = created.ID
				p.publishInteractionEvent(created)
				if _, serr := p.orch.Executions().Suspend(tk.CurrentExecutionID); serr != nil {
					slog.Debug("orchestration: suspend execution for approval", "task", taskID, "error", serr)
				}
			} else {
				slog.Warn("orchestration: create approval interaction", "task", taskID, "error", err)
			}
		}

		optionID, err := p.askPermissionPolicy(taskID)(ctx, req)
		if interactionID != "" {
			if err != nil {
				target := task.InteractionRejected
				if runCtx.Err() != nil || ctx.Err() != nil {
					target = task.InteractionCancelled
				}
				response, _ := json.Marshal(map[string]any{"error": err.Error()})
				_, _, _ = p.interactionsM.Settle(interactionID, target, response, interactionID)
			} else {
				response, _ := json.Marshal(map[string]any{"option_id": optionID})
				if _, _, serr := p.interactionsM.Resolve(interactionID, response, interactionID); serr != nil {
					slog.Warn("orchestration: settle approval interaction", "task", taskID, "error", serr)
				}
			}
		}
		return optionID, err
	}
}

// expireStaleRuntimeInteractions 重启恢复：APPROVAL/USER_INPUT/SELECTION 依赖存活
// Worker 的回调栈，无法跨进程恢复，统一取消；REVIEW 交互保持 PENDING，由持久化的
// Feature 编排状态继续承载，操作者可继续处理。
func (p *DispatcherPlugin) expireStaleRuntimeInteractions() {
	if p.interactionsM == nil {
		return
	}
	for _, item := range p.interactionsM.Store().List() {
		if item.Status != task.InteractionPending || item.Type == task.InteractionReview {
			continue
		}
		if _, _, err := p.interactionsM.Settle(item.ID, task.InteractionCancelled, nil, ""); err != nil {
			slog.Warn("orchestration: expire stale interaction", "interaction", item.ID, "error", err)
		}
	}
}

// askPermissionPolicy 把 worker 的权限请求扇出给订阅了该任务的 ACP client，
// 由用户裁决。
//
// 扇出而非定向：一个 Feature 子任务可能同时被多个 client 观察（task detail 页 + Feature console），
// 谁先答谁算数，不做去重与仲裁——重复弹框是可接受的，卡住任务不可接受。
//
// 「对端不会答」与「用户拒绝」必须区分：前者（-32601，客户端没实现这个能力）
// 只说明该订阅者帮不上忙，要继续问下一个；把两者混为一谈会让一个不支持权限的
// 观察者抢先"拒绝"掉整个请求。全都不会答时才算失败。
//
// 保守默认贯穿全路径：无订阅者、全都不支持、应答为空、对端报错，一律拒绝。
// 任何一条路径都不允许"问不到人就放行"。
func (p *DispatcherPlugin) askPermissionPolicy(taskID string) func(context.Context, protocol.PermissionRequest) (string, error) {
	return func(ctx context.Context, req protocol.PermissionRequest) (string, error) {
		// 只询问当前连接中 attach 了此 Feature 子任务的观察者。
		routes := p.snapshotLiveRoutes(taskID)
		if len(routes) == 0 {
			return "", fmt.Errorf("%s; denying %q", p.noObserverReason(taskID), req.ToolCall.Title)
		}

		type answer struct {
			route    acpRoute
			optionID string
			err      error
		}
		answers := make(chan answer, len(routes))
		askCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		for _, route := range routes {
			go func(route acpRoute) {
				optionID, err := route.server.RequestPermission(askCtx, route.sessionID, req)
				answers <- answer{route: route, optionID: optionID, err: err}
			}(route)
		}

		// 收到 len(routes) 个应答才收工：中间任何"对端不会答"都要让位给下一个。
		// 第一个有效应答立刻采纳并取消其余（先到先得）。
		var unsupported int
		for range routes {
			got := <-answers
			if errors.Is(got.err, dispatch.ErrPermissionUnsupported) {
				unsupported++
				continue
			}
			if got.err != nil {
				return "", fmt.Errorf("task %s permission request failed: %w", taskID, got.err)
			}
			if got.optionID == "" {
				return "", fmt.Errorf("task %s permission request answered with empty option", taskID)
			}
			return got.optionID, nil
		}
		// 所有订阅者都不支持这个能力 —— 客户端实现缺口，不是用户拒绝。
		return "", fmt.Errorf(
			"task %s: %d observing ACP client(s) do not implement session/request_permission, so %q could not be approved",
			taskID, unsupported, req.ToolCall.Title)
	}
}

// noObserverReason 给出"没人能批准"的具体原因，用于日志与错误信息。
// 唯一调用点在路由表为空时（review M9：原实现的分支与调用条件矛盾，
// hasAnyObserver 查的就是同一批表，第一分支是死代码）—— 到这里必然是
// 压根没人订阅，措辞直接引导用户去详情页 attach。
func (p *DispatcherPlugin) noObserverReason(taskID string) string {
	return fmt.Sprintf("no ACP client is observing task %s (attach to it from the task detail view to approve)", taskID)
}

// launch 后台执行任务。orchestrator 负责状态机流转与 worktree 清理。
// 权限策略随 runCtx 一起装配，以便取消时中断 worker 权限请求。
func (p *DispatcherPlugin) launch(t *task.Task) {
	runCtx, cancel := context.WithCancel(context.Background())
	p.mu.Lock()
	select {
	case <-p.stopped:
		p.mu.Unlock()
		cancel()
		return
	default:
	}
	if _, exists := p.running[t.ID]; exists {
		p.mu.Unlock()
		cancel()
		return
	}
	if len(p.running) >= p.maxParallel() {
		p.mu.Unlock()
		cancel()
		return
	}
	p.running[t.ID] = cancel
	p.wg.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.wg.Done()
		defer func() {
			p.mu.Lock()
			delete(p.running, t.ID)
			p.mu.Unlock()
			p.requestFeatureTick()
		}()

		// M1：排队窗口期任务可能已被取消（store 已落 cancelled，手里的 t 还是
		// 旧快照）—— 以 store 为准，别把已取消的任务再派出去。
		if fresh, ok := p.store.Get(t.ID); ok && fresh.Status != t.Status {
			slog.Info("orchestration launch skipped: task changed before start", "task", t.ID, "status", fresh.Status)
			return
		}

		spec := p.workerSpec(t.Worker)
		outcome, err := p.orch.Run(runCtx, t, spec, p.runOptions(t.Worker, t.ID, runCtx)...)
		if err != nil {
			slog.Warn("orchestration task ended", "task", t.ID, "err", err)
			return
		}
		reviewNode := p.taskReviewNode(t)
		p.transitionMu.Lock()
		if runCtx.Err() != nil {
			// worker 返回后、后处理开始前被 doCancel 发了 cancel：补落 cancelled。
			p.cancelPostRunTaskLocked(t.ID)
			p.clearRunning(t.ID)
			p.transitionMu.Unlock()
			return
		}
		fresh, ok := p.store.Get(t.ID)
		if !ok || fresh.Status != task.StatusRunning {
			p.clearRunning(t.ID)
			p.transitionMu.Unlock()
			return
		}
		if reviewNode {
			// 流程含 review 节点：挂起 Execution 并创建 REVIEW Interaction，等人工裁决。
			p.suspendExecutionForReview(&fresh, map[string]any{
				"reason":      "review_required",
				"commits":     fresh.Commits,
				"diff_stat":   fresh.DiffStat,
				"stop_reason": outcome.StopReason,
			})
		} else {
			p.finishAutoDeliveryLocked(runCtx, &fresh)
		}
		// 在持锁期间摘掉 running 标记：之后的 doCancel 会走完整取消路径而不是只看
		// running 表发 cancel（消除 post-run 取消竞态）。
		p.clearRunning(t.ID)
		p.transitionMu.Unlock()
		if reviewNode {
			slog.Info("orchestration task awaiting review", "task", t.ID, "stop", outcome.StopReason,
				"commits", len(outcome.Task.Commits))
		} else {
			slog.Info("orchestration task delivered", "task", t.ID, "stop", outcome.StopReason,
				"commits", len(outcome.Task.Commits))
		}
	}()
}

func (p *DispatcherPlugin) clearRunning(taskID string) {
	p.mu.Lock()
	delete(p.running, taskID)
	p.mu.Unlock()
}

// cancelPostRunTaskLocked 处理 worker 已返回、后处理尚未开始的取消窗口。
// 调用方必须持有 transitionMu。
func (p *DispatcherPlugin) cancelPostRunTaskLocked(taskID string) {
	if current, ok := p.store.Get(taskID); ok && current.Status.Terminal() {
		return
	}
	if _, err := p.orch.Executions().CancelForTask(taskID); err != nil {
		slog.Warn("orchestration: cancel execution after run", "task", taskID, "error", err)
	}
	if _, err := p.orch.Tasks().Cancel(taskID); err != nil {
		slog.Warn("orchestration: cancel task after run", "task", taskID, "error", err)
		return
	}
	if fresh, ok := p.store.Get(taskID); ok && fresh.Kind == task.KindCode && fresh.Worktree != "" {
		_ = dispatch.RemoveWorktree(context.Background(), fresh.Repo, fresh.Worktree, fresh.Branch, true)
	}
	p.audit("cancel", taskID, "post-run")
}

func (p *DispatcherPlugin) workerSpec(name string) dispatch.WorkerSpec {
	if w, ok := p.cfg.Orchestration.Worker(name); ok {
		return dispatch.WorkerSpec{Name: w.Name, Command: w.Command, Args: w.Args}
	}
	return dispatch.WorkerSpec{Name: name}
}

func updatePayload(update protocol.SessionUpdateBody) json.RawMessage {
	if len(update.Raw) > 0 {
		return append(json.RawMessage(nil), update.Raw...)
	}
	data, err := json.Marshal(update)
	if err != nil {
		slog.Error("orchestration: encode task update", "kind", update.SessionUpdate, "error", err)
		return nil
	}
	return data
}

func tailComplete(status task.Status) bool {
	return status.Terminal()
}

// attachComplete 报告 --attach 观察流是否可以收尾：任务终态，或任务挂起等待交互
// （worker 阶段结束、等人工 review/approval）。
func (p *DispatcherPlugin) attachComplete(taskID string) bool {
	t, ok := p.store.Get(taskID)
	if !ok {
		return true
	}
	if tailComplete(t.Status) {
		return true
	}
	if p.awaitingInteraction(taskID) {
		return true
	}
	if active, ok := p.orch.Executions().ActiveForTask(taskID); ok && active.Status == task.ExecutionSuspended {
		return true
	}
	return false
}

// ---- review / delivery / cancel ----

func (p *DispatcherPlugin) pendingReview(taskID string) (task.Interaction, bool) {
	for _, item := range p.interactionsM.PendingByTask(taskID) {
		if item.Type == task.InteractionReview {
			return item, true
		}
	}
	return task.Interaction{}, false
}

// taskReviewNode 读取 feature manifest 声明的 review 节点；老 feature 快照
// 没有定义时默认 true，保持存量行为。
func (p *DispatcherPlugin) taskReviewNode(t *task.Task) bool {
	if t.FeatureID == "" || t.Key == "" {
		return false
	}
	feature, ok := p.featureStore.Get(t.FeatureID)
	if !ok {
		return true
	}
	for _, definition := range feature.Manifest {
		if definition.Key == t.Key {
			return definition.ReviewEnabled()
		}
	}
	return true
}

func (p *DispatcherPlugin) openReviewInteraction(t *task.Task, payload map[string]any) {
	data, err := json.Marshal(payload)
	if err != nil {
		slog.Error("orchestration: encode review payload", "task", t.ID, "error", err)
		data = nil
	}
	item := task.NewInteraction(t.ID, t.CurrentExecutionID, task.InteractionReview)
	item.RequestedBy = "orchestrator"
	item.Payload = data
	if _, err := p.interactionsM.Request(&item); err != nil {
		slog.Error("orchestration: create review interaction", "task", t.ID, "error", err)
	}
	p.publishInteractionEvent(item)
}

func (p *DispatcherPlugin) publishInteractionEvent(item task.Interaction) {
	if p.bus != nil {
		evtType := "interaction.updated"
		switch item.Status {
		case task.InteractionPending:
			evtType = "interaction.created"
		case task.InteractionResolved:
			evtType = "interaction.resolved"
		case task.InteractionRejected:
			evtType = "interaction.rejected"
		case task.InteractionExpired:
			evtType = "interaction.expired"
		case task.InteractionCancelled:
			evtType = "interaction.cancelled"
		}
		featureID := ""
		if p.store != nil {
			if tk, ok := p.store.Get(item.TaskID); ok {
				featureID = tk.FeatureID
			}
		}
		p.bus.Publish(dispatch.DomainEvent{
			Type: evtType, TaskID: item.TaskID, ExecutionID: item.ExecutionID, FeatureID: featureID,
			Data: map[string]any{"interactionId": item.ID, "interactionType": string(item.Type)},
		})
	}
	if p.hub != nil {
		p.hub.Notify(model.Event{
			Type: model.EventType(task.EventTaskInteraction),
			Payload: task.InteractionEvent{
				InteractionID: item.ID, TaskID: item.TaskID, ExecutionID: item.ExecutionID,
				Type: item.Type, Status: item.Status,
			},
		})
	}
	if p.eventLog != nil {
		p.eventLog.Signal(item.TaskID)
	}
}

func (p *DispatcherPlugin) suspendExecutionForReview(t *task.Task, payload map[string]any) {
	if t.CurrentExecutionID != "" {
		if _, err := p.orch.Executions().Suspend(t.CurrentExecutionID); err != nil {
			slog.Warn("orchestration: suspend execution for review", "task", t.ID, "error", err)
		}
	}
	p.openReviewInteraction(t, payload)
}

// finishAutoDelivery 处理流程不含 review 节点的自动交付；交付失败转为创建 REVIEW
// Interaction 交人工，下游保持阻塞。
func (p *DispatcherPlugin) finishAutoDelivery(ctx context.Context, t *task.Task) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()
	if ctx.Err() != nil {
		p.cancelPostRunTaskLocked(t.ID)
		p.clearRunning(t.ID)
		return
	}
	fresh, ok := p.store.Get(t.ID)
	if !ok || fresh.Status != task.StatusRunning {
		p.clearRunning(t.ID)
		return
	}
	p.finishAutoDeliveryLocked(ctx, &fresh)
	p.clearRunning(t.ID)
}

// finishAutoDeliveryLocked 执行无 review 节点的自动交付；调用方必须持有 transitionMu。
func (p *DispatcherPlugin) finishAutoDeliveryLocked(ctx context.Context, fresh *task.Task) {
	if _, pending := p.pendingReview(fresh.ID); pending {
		return
	}
	if err := p.deliverTaskLocked(ctx, fresh, "auto"); err != nil {
		slog.Warn("orchestration: auto delivery failed; handing to review", "task", fresh.ID, "error", err)
		p.suspendExecutionForReview(fresh, map[string]any{
			"reason":    "auto_delivery_failed",
			"error":     err.Error(),
			"commits":   fresh.Commits,
			"diff_stat": fresh.DiffStat,
		})
	}
}

// deliverTask 是唯一交付路径：人工 Resolve 与无 review 节点自动交付共用同一实现。
func (p *DispatcherPlugin) deliverTask(ctx context.Context, taskID, via string) error {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()
	t, ok := p.store.Get(taskID)
	if !ok {
		return fmt.Errorf("task %s not found", taskID)
	}
	return p.deliverTaskLocked(ctx, &t, via)
}

// deliverTaskLocked 交付节点：code 任务 ff merge → 清理 worktree/分支 → Execution
// COMPLETED → Task COMPLETED。调用方必须持有 transitionMu（人工 Resolve 与自动交付
// 共享同一把状态迁移锁，并行 code 任务合并串行）。
func (p *DispatcherPlugin) deliverTaskLocked(ctx context.Context, t *task.Task, via string) error {
	if t.Status != task.StatusRunning {
		return fmt.Errorf("task %s is %s; only running tasks can be delivered", t.ID, t.Status)
	}
	if t.Kind == task.KindCode {
		if t.Branch != "" && t.Repo != "" {
			if out, err := gitMergeFF(t.Repo, t.Branch); err != nil {
				return fmt.Errorf("ff merge failed: %s", strings.TrimSpace(out))
			}
		}
		if t.Worktree != "" || t.Branch != "" {
			_ = dispatch.RemoveWorktree(ctx, t.Repo, t.Worktree, t.Branch, true)
		}
	}
	if t.CurrentExecutionID != "" {
		if _, err := p.orch.Executions().Complete(t.CurrentExecutionID); err != nil {
			return fmt.Errorf("complete execution: %w", err)
		}
	}
	if err := t.Complete(); err != nil {
		return err
	}
	if err := p.updateTask(t); err != nil {
		return err
	}
	p.audit("deliver", t.ID, via)
	return nil
}

func (p *DispatcherPlugin) doResolve(execCtx context.Context, id, requestID string, write func(string)) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	t, ok := p.store.Get(id)
	if !ok {
		write(fmt.Sprintf("✘ 任务 %s 不存在\n", id))
		return
	}
	if t.Status != task.StatusRunning {
		write(fmt.Sprintf("✘ 任务 %s 状态为 %s，没有可处理的 review\n", id, t.Status))
		return
	}
	item, pending := p.pendingReview(id)
	if !pending {
		write(fmt.Sprintf("✘ 任务 %s 没有待处理的 review 交互\n", id))
		return
	}
	response, _ := json.Marshal(map[string]any{"decision": "resolved"})
	if _, _, err := p.interactionsM.Resolve(item.ID, response, requestID); err != nil {
		write(fmt.Sprintf("✘ %v\n", err))
		return
	}
	p.audit("review_resolve", t.ID, requestID)
	if err := p.deliverTaskLocked(execCtx, &t, "manual"); err != nil {
		// 交付失败不丢产物：重新创建 REVIEW Interaction 交人工处理
		p.suspendExecutionForReview(&t, map[string]any{
			"reason":    "delivery_failed",
			"error":     err.Error(),
			"commits":   t.Commits,
			"diff_stat": t.DiffStat,
		})
		write(fmt.Sprintf("✘ 交付失败，已重新创建 review 交互：%v\n", err))
		return
	}
	write(fmt.Sprintf("✔ 任务 %s 已交付并完成\n", id))
}

func (p *DispatcherPlugin) doReject(execCtx context.Context, id, requestID string, write func(string)) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	t, ok := p.store.Get(id)
	if !ok {
		write(fmt.Sprintf("✘ 任务 %s 不存在\n", id))
		return
	}
	if t.Status != task.StatusRunning {
		write(fmt.Sprintf("✘ 任务 %s 状态为 %s，没有可拒绝的 review\n", id, t.Status))
		return
	}
	item, pending := p.pendingReview(id)
	if !pending {
		write(fmt.Sprintf("✘ 任务 %s 没有待处理的 review 交互\n", id))
		return
	}
	response, _ := json.Marshal(map[string]any{"decision": "rejected"})
	if _, _, err := p.interactionsM.Reject(item.ID, response, requestID); err != nil {
		write(fmt.Sprintf("✘ %v\n", err))
		return
	}
	if t.CurrentExecutionID != "" {
		if _, err := p.orch.Executions().Complete(t.CurrentExecutionID); err != nil {
			slog.Warn("orchestration: complete execution after reject", "task", id, "error", err)
		}
	}
	if err := t.FailWithCode(task.ErrorCodeReviewRejected, "review rejected"); err != nil {
		write(fmt.Sprintf("✘ %v\n", err))
		return
	}
	if err := p.updateTask(&t); err != nil {
		write(fmt.Sprintf("✘ %v\n", err))
		return
	}
	if t.Kind == task.KindCode && t.Worktree != "" {
		_ = dispatch.RemoveWorktree(execCtx, t.Repo, t.Worktree, t.Branch, true)
	}
	p.audit("reject", t.ID, requestID)
	write(fmt.Sprintf("✘ 任务 %s 已拒绝，任务 FAILED（REVIEW_REJECTED），产物已清理\n", id))
}

func (p *DispatcherPlugin) doCancel(execCtx context.Context, id string, write func(string)) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	t, ok := p.store.Get(id)
	if !ok {
		write(fmt.Sprintf("✘ 任务 %s 不存在\n", id))
		return
	}
	if t.Status.Terminal() {
		write(fmt.Sprintf("✘ 任务 %s 已是终态 %s\n", id, t.Status))
		return
	}

	p.mu.Lock()
	cancel, running := p.running[id]
	p.mu.Unlock()
	if running {
		p.audit("cancel", t.ID, "running")
		cancel()
		// 竞态自查（评审 M2）：cancel 与 orch.Run 落状态之间存在窗口 —— 重读 store。
		if fresh, ok := p.store.Get(id); ok && fresh.Status != t.Status {
			write(fmt.Sprintf("ℹ 任务 %s 已进入 %s，无需取消\n", id, fresh.Status))
			return
		}
		write(fmt.Sprintf("⏳ 任务 %s 取消中（worker 中断后落 cancelled）\n", id))
		return
	}
	// 取消传播：终止当前 Execution 并取消其 Pending Interaction。
	if _, err := p.orch.Executions().CancelForTask(id); err != nil {
		write(fmt.Sprintf("✘ 终止执行失败：%v\n", err))
		return
	}
	if _, err := p.orch.Tasks().Cancel(id); err != nil {
		write(fmt.Sprintf("✘ 任务 %s 无法取消: %v\n", id, err))
		return
	}
	if t.Kind == task.KindCode && t.Worktree != "" {
		_ = dispatch.RemoveWorktree(execCtx, t.Repo, t.Worktree, t.Branch, true)
	}
	p.audit("cancel", t.ID, "queued")
	write(fmt.Sprintf("✘ 任务 %s 已取消\n", id))
}

// ---- orchestration workers ----

func (p *DispatcherPlugin) handleWorkers(ctx *model.Context) error {
	cfg := p.cfg.Orchestration
	ctx.Writer(fmt.Sprintf("orchestration: max_parallel=%d\n", orOne(cfg.MaxParallel)))
	defaultWorker, _ := cfg.ResolveDefaultWorker()
	for _, w := range cfg.Workers {
		marker := "  "
		if w.Name == defaultWorker {
			marker = "→ "
		}
		ctx.Writer(fmt.Sprintf("%s%-12s %s %s\n", marker, w.Name, w.Command, strings.Join(w.Args, " ")))
	}
	return nil
}

// ---- 审计 ----

// audit 追加一条 orchestration 决策记录到 audit/dispatch.jsonl。
// 审计失败不阻塞任务路径，但必须留日志 —— 静默丢审计等于决策无迹可循。
func (p *DispatcherPlugin) audit(action, taskID, detail string) {
	if p.paths.AuditDir == "" {
		return
	}
	if err := os.MkdirAll(p.paths.AuditDir, 0o755); err != nil {
		slog.Warn("orchestration: audit mkdir", "err", err)
		return
	}
	f, err := os.OpenFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		slog.Warn("orchestration: audit open", "err", err)
		return
	}
	defer f.Close()
	record, _ := json.Marshal(map[string]string{
		"ts": time.Now().UTC().Format(time.RFC3339), "action": action, "task": taskID, "detail": detail,
	})
	_, _ = f.Write(append(record, '\n'))
}

// ---- helpers ----

// gitMergeFF 在 repo 中 fast-forward 合并分支。
func gitMergeFF(repo, branch string) (string, error) {
	cmd := exec.Command("git", "-C", repo, "merge", "--ff-only", branch)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func orOne(n int) int {
	if n <= 0 {
		return 1
	}
	return n
}

// statusError 生成 -32000 RPC 错误（ai-dispatch 的 protocol.Conn 会识别）。
func statusError(message string) error {
	return &protocol.RPCError{Code: -32000, Message: message}
}
