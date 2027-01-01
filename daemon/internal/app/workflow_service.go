package app

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-dispatch/workflow"
	workflowhttp "github.com/tinguo/goworker/ai-dispatch/workflow/httpapi"
	coreservice "github.com/tinguo/goworker/daemon/internal/core/service"
)

// WorkflowServiceOptions are supplied by the daemon host/composition root.
// The workflow store opens its own SQLite database from DatabasePath, so the
// daemon only passes configuration — no database handle crosses this boundary.
// The HTTP API listens on HTTPListener when injected, or on SocketPath (a Unix
// socket created inside Start) when the service is enabled by configuration.
type WorkflowServiceOptions struct {
	DatabasePath     string
	SocketPath       string
	WorkerID         string
	Runtimes         *workflow.RuntimeRegistry
	Agents           workflow.AgentCatalog
	DecisionEngine   workflow.DecisionEngine
	ActionHandler    workflow.WorkflowActionHandler
	ArtifactDelivery workflow.ArtifactDelivery
	NewID            workflow.WorkflowIDGenerator
	HTTPListener     net.Listener
	Authenticator    workflowhttp.Authenticator
	Authorizer       workflowhttp.Authorizer
	RecoveryInterval time.Duration
	OnError          func(error)
	OnRecovery       func([]workflow.RecoveryCandidate)
}

// WithWorkflowService injects the durable Workflow runtime into the daemon.
// If omitted, the legacy daemon startup remains unchanged.
func WithWorkflowService(options WorkflowServiceOptions) Option {
	return func(app *applicationOptions) { copy := options; app.workflow = &copy }
}

type daemonWorkflowService struct {
	options       WorkflowServiceOptions
	db            *sql.DB
	store         *workflow.SQLiteUnitOfWork
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	mu            sync.Mutex
	started       bool
	httpServer    *http.Server
	httpListener  net.Listener
	runtimeEvents workflow.RuntimeEventProcessor
}

func newDaemonWorkflowService(options WorkflowServiceOptions) (*daemonWorkflowService, error) {
	if options.DatabasePath == "" {
		return nil, errors.New("workflow service: database path is required")
	}
	if options.NewID == nil {
		options.NewID = workflowID
	}
	if options.WorkerID == "" {
		id, err := options.NewID()
		if err != nil {
			return nil, err
		}
		host, _ := os.Hostname()
		options.WorkerID = fmt.Sprintf("%s-%d-%s", host, os.Getpid(), id)
	}
	if options.Runtimes == nil {
		options.Runtimes = workflow.NewRuntimeRegistry()
	}
	if options.OnError == nil {
		options.OnError = func(err error) { log.Printf("[workflow] %v", err) }
	}
	if options.OnRecovery == nil {
		options.OnRecovery = func(candidates []workflow.RecoveryCandidate) {
			for _, candidate := range candidates {
				if candidate.Recommendation != "reattach_and_wait" && candidate.Recommendation != "wait_for_runtime" {
					log.Printf("[workflow] recovery candidate workflow=%s task=%s execution=%s recommendation=%s", candidate.Execution.WorkflowID, candidate.Execution.TaskID, candidate.Execution.ID, candidate.Recommendation)
				}
			}
		}
	}
	if options.RecoveryInterval <= 0 {
		options.RecoveryInterval = 30 * time.Second
	}
	return &daemonWorkflowService{options: options, runtimeEvents: workflow.RuntimeEventProcessor{}}, nil
}
func (s *daemonWorkflowService) Name() string { return "workflow" }
func (s *daemonWorkflowService) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	db, err := workflow.OpenSQLite(s.options.DatabasePath)
	if err != nil {
		cancel()
		return err
	}
	s.db = db
	// Start has several error exits after the pool is open. If startup did not
	// complete, the service never reaches the registry and Stop will never run,
	// so close the pool here instead of leaking WAL file handles per attempt.
	defer func() {
		if !s.started && s.db != nil {
			_ = s.db.Close()
			s.db = nil
		}
		if !s.started && s.httpListener != nil {
			_ = s.httpListener.Close()
			s.httpListener = nil
			if s.options.SocketPath != "" {
				_ = os.Remove(s.options.SocketPath)
			}
		}
	}()
	store, err := workflow.NewSQLiteUnitOfWork(db)
	if err != nil {
		cancel()
		return err
	}
	pingCtx, pingCancel := context.WithTimeout(ctx, 10*time.Second)
	defer pingCancel()
	if err := db.PingContext(pingCtx); err != nil {
		cancel()
		return fmt.Errorf("workflow service: ping sqlite: %w", err)
	}
	if err := store.Migrate(ctx); err != nil {
		cancel()
		return fmt.Errorf("workflow service: migrate: %w", err)
	}
	plans, err := workflow.NewPlanService(store)
	if err != nil {
		cancel()
		return err
	}
	executions := &workflow.ExecutionCoordinator{Commands: store, StartStore: store, Outcomes: store, Runtimes: s.options.Runtimes, Agents: s.options.Agents, NewID: s.options.NewID}
	if s.options.Runtimes.Count() == 0 {
		// 读取类能力（Feature Console 清单、Workflow 查询）不依赖 Runtime；
		// dispatch Action 会在领取后因无 Adapter 失败并按重试/死信策略处理，
		// 这比直接拒绝启动更能让 Console 先跑起来。
		log.Printf("[workflow] no runtime adapters registered; dispatch actions will fail until adapters register")
	}
	actionHandler := s.options.ActionHandler
	if actionHandler == nil {
		actionHandler = &workflow.DefaultWorkflowActionHandler{Store: store, Plans: plans, Executions: executions, Delivery: s.options.ArtifactDelivery, NewID: s.options.NewID}
	}
	decisionEngine := s.options.DecisionEngine
	if decisionEngine == nil {
		decisionEngine = workflow.BasicRuleDecisionEngine{}
	}
	actionExecutor := &workflow.WorkflowActionExecutor{Idempotency: store, Handler: actionHandler, WorkerID: s.options.WorkerID, Lease: 45 * time.Second}
	worker := &workflow.OrchestrationWorker{Repository: store, Turns: store, ActionQueue: store, Engine: decisionEngine, Actions: actionExecutor, WorkerID: s.options.WorkerID, Lease: 45 * time.Second, OnError: s.options.OnError}
	router := &workflow.OrchestrationEventRouter{Repository: store, Turns: store, NewID: s.options.NewID}
	pump := &workflow.OutboxPump{Store: store, Sink: router, WorkerID: s.options.WorkerID, Lease: 30 * time.Second, OnError: s.options.OnError}
	if s.options.HTTPListener != nil || s.options.SocketPath != "" {
		if s.options.Authenticator == nil || s.options.Authorizer == nil {
			cancel()
			return errors.New("workflow service: HTTP listener requires authenticator and authorizer")
		}
		handler, err := workflowhttp.New(store, plans, s.options.Authenticator, s.options.Authorizer, workflowhttp.IDGenerator(s.options.NewID))
		if err != nil {
			cancel()
			return err
		}
		if s.options.HTTPListener != nil {
			s.httpListener = s.options.HTTPListener
		} else {
			listener, err := listenWorkflowSocket(s.options.SocketPath)
			if err != nil {
				cancel()
				return err
			}
			s.httpListener = listener
		}
		s.httpServer = &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	}
	s.store = store
	s.cancel = cancel
	s.runtimeEvents.Repository = store
	s.options.Runtimes.SetRuntimeEventHandler(func(_ context.Context, event workflow.RuntimeEvent) {
		s.deliverRuntimeEvent(ctx, event)
	})
	s.started = true
	s.reconcileRecoveries(ctx, executions)
	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		if err := pump.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			s.report(err)
		}
	}()
	go func() {
		defer s.wg.Done()
		if err := worker.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			s.report(err)
		}
	}()
	if s.httpServer != nil {
		listener := s.httpListener
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				s.report(err)
			}
		}()
	}
	if s.options.RecoveryInterval > 0 {
		s.wg.Add(1)
		go s.recoveryLoop(ctx, executions)
	}
	return nil
}

// deliverRuntimeEvent retries transient persistence failures with the same
// Runtime event ID. The repository receipt makes a successful redelivery
// idempotent; dropping a terminal callback on one database hiccup would leave
// the Execution stuck in Running and force ambiguous manual recovery.
func (s *daemonWorkflowService) deliverRuntimeEvent(ctx context.Context, event workflow.RuntimeEvent) {
	delay := 100 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		if _, err := s.runtimeEvents.HandleEvent(ctx, event); err == nil {
			return
		} else {
			s.report(err)
			if errors.Is(err, workflow.ErrWorkflowNotFound) || errors.Is(err, workflow.ErrTaskNotFound) || errors.Is(err, workflow.ErrExecutionNotFound) || errors.Is(err, workflow.ErrInvalidStateTransition) || errors.Is(err, workflow.ErrExecutionVersionConflict) {
				return
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-timer.C:
		}
		if delay < 5*time.Second {
			delay *= 2
		}
	}
}

func (s *daemonWorkflowService) recoveryLoop(ctx context.Context, coordinator *workflow.ExecutionCoordinator) {
	defer s.wg.Done()
	ticker := time.NewTicker(s.options.RecoveryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileRecoveries(ctx, coordinator)
		}
	}
}
func (s *daemonWorkflowService) reconcileRecoveries(ctx context.Context, coordinator *workflow.ExecutionCoordinator) {
	// PostgresUnitOfWork implements the lease contract directly. Keep the
	// concrete assignment here so startup cannot silently skip recovery.
	var recoveryStore workflow.WorkflowRecoveryRepository = s.store
	const recoveryLease = 5 * time.Minute
	executions, err := recoveryStore.ClaimRecoverableExecutions(ctx, s.options.WorkerID, 20, recoveryLease)
	if err != nil {
		s.report(err)
		return
	}
	if len(executions) == 0 {
		return
	}
	defer func() {
		for _, execution := range executions {
			if err := recoveryStore.ReleaseRecoveryClaim(context.WithoutCancel(ctx), s.options.WorkerID, execution.ID); err != nil {
				s.report(err)
			}
		}
	}()

	// Inspections can involve process startup and ACP session loading. Renew
	// every claim while the batch is active so another daemon cannot steal it.
	renewCtx, stopRenewal := context.WithCancel(ctx)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				for _, execution := range executions {
					if err := recoveryStore.RenewRecoveryClaim(renewCtx, s.options.WorkerID, execution.ID, recoveryLease); err != nil {
						s.report(fmt.Errorf("workflow: renew recovery lease for %s: %w", execution.ID, err))
					}
				}
			}
		}
	}()
	defer func() {
		stopRenewal()
		<-renewDone
	}()

	candidates, err := coordinator.InspectExecutions(ctx, executions)
	if err != nil {
		s.report(err)
		return
	}
	for _, candidate := range candidates {
		switch candidate.Recommendation {
		case "persist_runtime_result", "apply_failure_policy":
			if _, err := coordinator.ApplyInspectedOutcome(ctx, candidate); err != nil {
				s.report(fmt.Errorf("workflow: persist inspected outcome for execution %s: %w", candidate.Execution.ID, err))
			}
		case "resume_if_supported", "acknowledge_start":
			if _, err := coordinator.ResumeInspected(ctx, candidate.Execution.WorkflowID, candidate.Execution, candidate.Runtime); err != nil {
				s.report(fmt.Errorf("workflow: resume execution %s: %w", candidate.Execution.ID, err))
			}
		case "manual_review_outcome_unknown", "manual_review_runtime_missing":
			if err := s.createRecoveryReview(ctx, candidate); err != nil {
				s.report(fmt.Errorf("workflow: create recovery review for execution %s: %w", candidate.Execution.ID, err))
			}
		case "reattach_and_wait", "wait_for_runtime", "do_not_duplicate_unknown_start", "retry_inspection":
			// These recommendations intentionally do not invoke Runtime.Start.
		default:
			s.report(fmt.Errorf("workflow: unsupported recovery recommendation %q for execution %s", candidate.Recommendation, candidate.Execution.ID))
		}
	}
	if len(candidates) > 0 && s.options.OnRecovery != nil {
		s.options.OnRecovery(candidates)
	}
}

func (s *daemonWorkflowService) createRecoveryReview(ctx context.Context, candidate workflow.RecoveryCandidate) error {
	interactionStore, ok := any(s.store).(workflow.InteractionCommandRepository)
	if !ok {
		return errors.New("workflow: store does not support recovery HITL interactions")
	}
	execution := candidate.Execution
	interactionID := "recovery-review-" + execution.ID
	reason := "Runtime inspection cannot determine whether the prompt was submitted or completed; verify the external session before deciding."
	question := "The Runtime cannot safely determine whether this prompt is still running, completed, or was never submitted. Verify the external session before choosing an action. Leaving this interaction unresolved keeps this Task blocked; unrelated Tasks may continue."
	if candidate.Recommendation == "manual_review_runtime_missing" {
		reason = "The Runtime adapter referenced by this Execution is not registered in the current daemon. Restore the adapter or verify the external session before deciding."
		question = "The Runtime adapter is missing, so Goworker cannot inspect or resume this Execution. Restore the adapter and verify the external session before choosing an action. Leaving this interaction unresolved keeps this Task blocked; unrelated Tasks may continue."
	}
	request := map[string]any{
		"kind":                "execution_recovery",
		"title":               "Runtime execution outcome is unknown",
		"reason":              reason,
		"execution_id":        execution.ID,
		"runtime_id":          execution.RuntimeID,
		"external_session_id": execution.RuntimeHandle.ExternalSessionID,
		"question":            question,
		"choices": []map[string]string{
			{"id": "confirm_completed", "label": "Confirm completed (only after external verification)"},
			{"id": "authorize_retry", "label": "Authorize retry (only after verifying the previous prompt did not execute)"},
		},
	}
	_, err := interactionStore.CreateInteraction(ctx, workflow.Interaction{
		ID: interactionID, WorkflowID: execution.WorkflowID, TaskID: execution.TaskID,
		ExecutionID: execution.ID, Type: workflow.InteractionApproval,
		Status: workflow.InteractionPending, IdempotencyKey: "recovery-review:" + execution.ID,
		Request: request,
	}, "recovery-review-required:"+execution.ID, execution.ID)
	return err
}

func (s *daemonWorkflowService) Stop() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	cancel := s.cancel
	server := s.httpServer
	s.started = false
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	var shutdownErr error
	if server != nil {
		ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
		shutdownErr = server.Shutdown(ctx)
		done()
	}
	s.wg.Wait()
	if s.httpListener != nil && s.options.HTTPListener == nil {
		// SocketPath 形态下 listener 由 Start 创建，随服务关闭并清理 socket 文件。
		if err := s.httpListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			shutdownErr = errors.Join(shutdownErr, err)
		}
		s.httpListener = nil
		if err := os.Remove(s.options.SocketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			shutdownErr = errors.Join(shutdownErr, err)
		}
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
		}
	}
	if err := s.options.Runtimes.Close(); err != nil {
		shutdownErr = errors.Join(shutdownErr, err)
	}
	return shutdownErr
}
func (s *daemonWorkflowService) RuntimeEventProcessor() workflow.RuntimeEventProcessor {
	return s.runtimeEvents
}
func (s *daemonWorkflowService) report(err error) {
	if err != nil && s.options.OnError != nil {
		s.options.OnError(err)
	}
}
func workflowID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	bytes[6] = (bytes[6] & 0x0f) | 0x40
	bytes[8] = (bytes[8] & 0x3f) | 0x80
	raw := hex.EncodeToString(bytes[:])
	return raw[:8] + "-" + raw[8:12] + "-" + raw[12:16] + "-" + raw[16:20] + "-" + raw[20:], nil
}

var _ coreservice.Service = (*daemonWorkflowService)(nil)

// listenWorkflowSocket 创建 Unix socket HTTP listener，安全模式与 memory-http
// service 一致：清理失活 socket、0700 父目录、0600 socket。
func listenWorkflowSocket(path string) (net.Listener, error) {
	if path == "" {
		return nil, errors.New("workflow service: socket path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("workflow service: create socket directory: %w", err)
	}
	if err := os.Chmod(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("workflow service: secure socket directory: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("workflow service: socket path %s is not a socket", path)
		}
		conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, errors.New("workflow service: socket is already active")
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("workflow service: remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("workflow service: inspect socket path: %w", err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("workflow service: listen on Unix socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("workflow service: secure Unix socket: %w", err)
	}
	return listener, nil
}

// localWorkflowAuthenticator 配合 0600 Unix socket 使用：socket 权限已经把
// 对端限定为同一 OS 用户（与 frontend/acp.sock 的 providerWriteAuthorizer
// 放行逻辑同一信任模型），不需要额外的传输层凭证。
type localWorkflowAuthenticator struct{}

func (localWorkflowAuthenticator) Authenticate(*http.Request) (workflowhttp.Principal, error) {
	return workflowhttp.Principal{ID: "local", Type: "user"}, nil
}

type localWorkflowAuthorizer struct{}

func (localWorkflowAuthorizer) Authorize(context.Context, workflowhttp.Principal, string, string) error {
	return nil
}

// workflowOptionsFromConfig 把 `workflow:` 配置段翻译成服务选项。
// 只在 CLI 壳进程（mode != ""）调用；socket 缺省落在 dispatch/api.sock，
// 与 web gateway 的解析顺序（GOWORKER_DISPATCH_API_SOCKET > 派生路径）对齐。
func workflowOptionsFromConfig(application *Application) (*WorkflowServiceOptions, error) {
	socketPath := application.Config.Workflow.Socket
	if socketPath == "" {
		socketPath = WorkflowSocketPath()
	}
	databasePath := application.Config.Workflow.Database
	if databasePath == "" {
		databasePath = WorkflowDatabasePath()
	}
	return &WorkflowServiceOptions{
		DatabasePath:  databasePath,
		SocketPath:    socketPath,
		Authenticator: localWorkflowAuthenticator{},
		Authorizer:    localWorkflowAuthorizer{},
	}, nil
}
