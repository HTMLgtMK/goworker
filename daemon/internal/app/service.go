// Service composition belongs to app: it selects and wires concrete services,
// while lifecycle orchestration lives in daemon/internal/core/service.
package app

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"

	aiacp "github.com/tinguo/goworker/ai-acp"
	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-runtime/observe"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	acpservice "github.com/tinguo/goworker/daemon/internal/core/service/acp"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

type serviceRegistration struct {
	name     string
	register func(*Application, applicationOptions) error
}

var serviceRegistrations = []serviceRegistration{
	{name: "workflow", register: registerWorkflowService},
	{name: "scheduler", register: registerSchedulerService},
	{name: "acp", register: registerACPService},
	{name: "status", register: registerStatusService},
	{name: "memory-http", register: registerMemoryHTTPService},
}

// registerServices wires every application-owned service into the generic core
// registry. Adding a service belongs here rather than in Application.New so the
// application lifecycle stays independent of concrete service types.
func registerServices(a *Application, options applicationOptions) error {
	for _, registration := range serviceRegistrations {
		if err := registration.register(a, options); err != nil {
			return fmt.Errorf("register service %q: %w", registration.name, err)
		}
	}
	return nil
}

func registerWorkflowService(a *Application, options applicationOptions) error {
	if options.workflow == nil {
		// 配置驱动形态：`workflow.enabled` 显式开启，且只落在 CLI 壳进程
		// （mode != ""）。mobile 进程内装配不落 socket，走显式注入路径。
		if !a.Config.Workflow.Enabled || options.mode == "" {
			return nil
		}
		workflowOptions, err := workflowOptionsFromConfig(a)
		if err != nil {
			return err
		}
		options.workflow = workflowOptions
	}
	service, err := newDaemonWorkflowService(*options.workflow)
	if err != nil {
		return err
	}
	if err := a.Services.Register(service); err != nil {
		return fmt.Errorf("register workflow service: %w", err)
	}
	return nil
}

func registerStatusService(a *Application, options applicationOptions) error {
	// 只有 CLI 壳声明了 mode 才注册：mobile 等进程内装配不落查询 socket。
	if options.mode == "" {
		return nil
	}
	if err := a.Services.Register(&statusService{app: a}); err != nil {
		return fmt.Errorf("register status service: %w", err)
	}
	return nil
}

func registerACPService(a *Application, options applicationOptions) error {
	// 显式注入连接 = 装配层明确要求 ACP（mobile Host 的进程内管道形态），
	// 配置开关只管默认的 Unix socket 形态 —— 连接都给了没 service 是装配 bug。
	if !a.Config.Frontend.ACP.Enabled && options.acpConnection == nil {
		return nil
	}

	sessions, err := resolveACPSessions(a)
	if err != nil {
		return err
	}

	var logger *slog.Logger
	if a.Log != nil {
		logger = a.Log.Logger
	}
	acp, err := newACPService(acpServiceOptions{
		socketPath:                 a.Config.Frontend.ACP.Socket,
		observer:                   a.telemetry.Observer(),
		connection:                 options.acpConnection,
		providerWriteAuthorizer:    options.providerWriteAuthorizer,
		memoryTransportGrantIssuer: options.memoryTransportGrantIssuer,
		evaluate:                   a.Engine.Eval,
		commands:                   a.Engine.Commands,
		sessions:                   sessions,
		logger:                     logger,
	})
	if err != nil {
		return fmt.Errorf("construct ACP service: %w", err)
	}
	if err := a.Services.Register(acp); err != nil {
		return fmt.Errorf("register ACP service: %w", err)
	}
	return nil
}

func resolveACPSessions(a *Application) (model.SessionSource, error) {
	sessions, err := a.SessionSource()
	if err == nil {
		return sessions, nil
	}
	if errors.Is(err, ErrCapabilityUnavailable) {
		return nil, nil
	}
	return nil, fmt.Errorf("resolve session source: %w", err)
}

type acpServiceOptions struct {
	observer                   observe.Observer
	socketPath                 string
	connection                 io.ReadWriteCloser
	providerWriteAuthorizer    acpservice.ProviderWriteAuthorizer
	memoryTransportGrantIssuer acpservice.MemoryTransportGrantIssuer
	evaluate                   acpservice.Evaluator
	commands                   func() []model.Command
	sessions                   model.SessionSource
	logger                     *slog.Logger
}

// newACPService constructs the daemon's main ACP endpoint without starting it.
// Application registers the returned concrete service with the core registry so
// all application services share one lifecycle.
func newACPService(options acpServiceOptions) (*acpservice.Service, error) {
	if options.evaluate == nil {
		return nil, errors.New("app: ACP evaluator is required")
	}
	if options.socketPath == "" {
		options.socketPath = FrontendSocketPath()
	}
	if options.logger == nil {
		options.logger = slog.Default()
	}
	if options.sessions == nil {
		options.logger.Warn("acp service: session capability unavailable, sessions will not be declared to the daemon")
	}

	var listenerFactory acpservice.ListenerFactory
	if options.connection != nil {
		listenerFactory = newACPConnectionListenerFactory(options.connection, options.logger)
	} else {
		listenerFactory = newACPUnixListenerFactory(options.socketPath, options.logger)
	}

	providerWriteAuthorizer := options.providerWriteAuthorizer
	if providerWriteAuthorizer == nil && options.connection == nil {
		// NewUnixListener secures the socket to the daemon's local OS user (0600,
		// with a private 0700 parent when it creates one). This is the existing
		// trusted-local management path; an injected pipe has no authenticated peer
		// identity, so its default remains deny.
		providerWriteAuthorizer = func(string) bool { return true }
	}
	memoryGrantIssuer := options.memoryTransportGrantIssuer
	if memoryGrantIssuer == nil && options.connection == nil {
		memoryGrantIssuer = func(string) memory.ACPTransportGrant {
			return memory.NewLocalUnixACPTransportGrant()
		}
	}

	// 无会话数据源时显式关闭 loader/lister 自动发现：FrontendHandler 静态实现
	// 了这两个接口，auto-discovery 会让 initialize 通告 loadSession，客户端随即
	// 协商一个调用必然失败的能力。
	var serverOptions []aiacp.ServerOption
	serverOptions = append(serverOptions, aiacp.WithAgentCapability(xgwprotocol.XGWorkerCapability{}))
	if options.sessions == nil {
		serverOptions = append(serverOptions,
			aiacp.WithSessionLoader(nil),
			aiacp.WithSessionLister(nil),
		)
	}

	// gate 全 daemon 一份：prompt 执行与会话切换（session/new、load-current）跨
	// 所有连接互斥。放在工厂闭包里被捕获，每连接 handler 共享同一把门禁。
	return acpservice.NewService(
		acpservice.NewObservedFrontendHandlerFactoryWithMemoryGrantIssuer(options.evaluate, options.commands, options.sessions, acpservice.NewSessionGate(), options.observer, providerWriteAuthorizer, memoryGrantIssuer),
		listenerFactory,
		serverOptions...,
	), nil
}

func newACPUnixListenerFactory(socketPath string, logger *slog.Logger) acpservice.ListenerFactory {
	return func() (acpservice.Listener, error) {
		listener, err := acpservice.NewUnixListener(socketPath)
		if err != nil {
			return nil, fmt.Errorf("create Unix listener: %w", err)
		}
		if logger != nil {
			logger.Info("acp service listening", "socket", socketPath)
		}
		return listener, nil
	}
}

func newACPConnectionListenerFactory(conn io.ReadWriteCloser, logger *slog.Logger) acpservice.ListenerFactory {
	return func() (acpservice.Listener, error) {
		listener, err := acpservice.NewConnectionListener(conn)
		if err != nil {
			return nil, fmt.Errorf("create connection listener: %w", err)
		}
		if logger != nil {
			logger.Info("acp service attached to connection")
		}
		return listener, nil
	}
}

// The host supplies both execution and local notification adapters. Register
// before ACP so shutdown first closes frontend admission, then the scheduler,
// then the Agent plugin/runtime.
func registerSchedulerService(a *Application, _ applicationOptions) error {
	// Cron is a built-in capability of the persistent Agent host, not an
	// independently configurable service. In-memory and no-agent variants
	// cannot provide its durable admission and recovery guarantees.
	if !a.Config.Session.Enabled {
		return nil
	}
	sessions, err := resolveACPSessions(a)
	if err != nil {
		return err
	}
	host, ok := sessions.(interface {
		scheduler.RunExecutor
		SetScheduler(*scheduler.Service)
		SchedulerUpdated(string)
		SchedulerPersistenceAvailable() bool
	})
	if !ok {
		return nil
	}
	if !host.SchedulerPersistenceAvailable() {
		slog.Warn("scheduler unavailable: session persistence unavailable")
		return nil
	}
	service := scheduler.New(filepath.Join(config.DefaultDir(), "scheduler"), host, host.SchedulerUpdated)
	if err := a.Services.Register(&isolatedSchedulerService{Service: service}); err != nil {
		return err
	}
	// Keep the reference even on startup failure: without an authoritative
	// scheduler snapshot the Agent must not garbage-collect potential targets.
	host.SetScheduler(service)
	return nil
}

// Cron is durable but optional to ordinary Agent execution. Keep failure
// isolation at the application composition boundary, not in the registry or
// in scheduler.Service.Start (whose standalone callers still get the error).
type isolatedSchedulerService struct{ *scheduler.Service }

func (s *isolatedSchedulerService) Start() error {
	if err := s.Service.Start(); err != nil {
		slog.Error("scheduler unavailable: startup failed; ordinary Agent remains available", "err", err)
	}
	return nil
}
