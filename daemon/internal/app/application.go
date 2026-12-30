// Package app assembles the daemon backend shared by the CLI, Android host,
// and ACP worker entry points.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/logger"
	"github.com/tinguo/goworker/ai-runtime/telemetry"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	coreservice "github.com/tinguo/goworker/daemon/internal/core/service"
	acpservice "github.com/tinguo/goworker/daemon/internal/core/service/acp"
)

// Application is the fully assembled backend exposed to frontend hosts.
type Application struct {
	telemetry *telemetry.Runtime
	Config    *config.Config
	Runtime   *runtimeconfig.Config
	Engine    *engine.Engine
	Log       *logger.Logger
	Services  *coreservice.Registry
	// Mode 是装配来源声明的运行形态（CLI 壳传 "daemon"/"tui"），随 status 快照
	// 展示。空 = 非 CLI 壳装配（mobile 等），status 服务不注册。
	Mode string

	startedAt     time.Time
	memoryProfile *memoryProfile
}

var ErrCapabilityUnavailable = errors.New("capability unavailable")

type applicationOptions struct {
	acpConnection              io.ReadWriteCloser
	providerWriteAuthorizer    acpservice.ProviderWriteAuthorizer
	memoryTransportGrantIssuer acpservice.MemoryTransportGrantIssuer
	mode                       string
	workflow                   *WorkflowServiceOptions
}

// Option customizes Application assembly without exposing ACP transport
// factories. Connections are adapted to listeners by the app composition root.
type Option func(*applicationOptions)

// WithACPConnection serves ACP over an already-established full-duplex
// connection, such as a mobile pipe. A nil connection leaves the default Unix
// socket transport in place. Global config writes over injected connections are
// denied unless WithACPProviderWriteAuthorizer explicitly grants them.
func WithACPConnection(conn io.ReadWriteCloser) Option {
	return func(options *applicationOptions) {
		if conn != nil {
			options.acpConnection = conn
		}
	}
}

// WithACPProviderWriteAuthorizer injects the per-connection authorization policy
// for global config writes, including providers and the default approval mode.
// The callback receives the server-generated connection ID. A nil callback restores
// transport defaults: trusted Unix local
// connections are allowed; injected/unknown transports are denied.
func WithACPProviderWriteAuthorizer(authorizer acpservice.ProviderWriteAuthorizer) Option {
	return func(options *applicationOptions) {
		options.providerWriteAuthorizer = authorizer
	}
}

func WithACPMemoryTransportGrantIssuer(issuer acpservice.MemoryTransportGrantIssuer) Option {
	return func(options *applicationOptions) {
		options.memoryTransportGrantIssuer = issuer
	}
}

// WithMode 声明 CLI 壳的运行形态（"daemon" 或 "tui"），随 status 快照展示。
// 仅 CLI 壳使用；不设置即视为进程内装配，status 服务不注册。
func WithMode(mode string) Option {
	return func(options *applicationOptions) {
		options.mode = mode
	}
}

func (a *Application) SessionSource() (model.SessionSource, error) {
	capability, ok := a.Engine.Capability(model.SessionSourceCapability)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrCapabilityUnavailable, model.SessionSourceCapability)
	}
	source, ok := capability.(model.SessionSource)
	if !ok {
		return nil, fmt.Errorf("capability %q has type %T, want model.SessionSource", model.SessionSourceCapability, capability)
	}
	return source, nil
}

// loadConfigAndLogger 装配前置两步：配置装载 + 日志初始化。New 与 RunACPWorker 共用。
// slog 全局默认 logger 在这里接上（插件/provider 都走 slog）。
func loadConfigAndLogger() (*config.Config, *logger.Logger, error) {
	cfgPath := config.DefaultPath()
	cfg := config.Load(cfgPath)
	if cfg == nil {
		// Load 遇到无效配置会返回 nil（具体原因它已经记日志了）。
		// 不挡一下的话下一行 cfg.Log 就是空指针解引用——配置写错一个字段
		// 换来一个段错误，排查成本高得离谱。
		return nil, nil, fmt.Errorf("invalid config: %s\nsee the log above; fix it and retry, or delete the file to start with defaults", cfgPath)
	}

	// 初始化日志器（等级过滤 + 可选文件轮转/清理）
	log, err := logger.Setup(cfg.Log)
	if err != nil {
		return nil, nil, fmt.Errorf("init logger: %w", err)
	}
	// 插件/provider 用全局 slog 打日志（agent 插件没有自己的 logger 句柄），
	// 默认它只进 stderr、忽略 config 的 log.level/log.file —— 接上配置的 handler 后，
	// log.level: debug 才能看到 llm.chat request/response 这类调试日志。
	slog.SetDefault(log.Logger)
	log.Info("config loaded", "path", cfgPath)
	if cfg.Log.File != "" {
		log.Info("log file", "path", cfg.Log.File)
	} else {
		log.Info("log to stderr only")
	}
	return cfg, log, nil
}

// New assembles the application and returns setup errors to the frontend host.
func New(options ...Option) (*Application, error) {
	appOptions := applicationOptions{}
	for _, option := range options {
		if option != nil {
			option(&appOptions)
		}
	}

	cfg, log, err := loadConfigAndLogger()
	if err != nil {
		return nil, err
	}

	// ai-runtime 聚合配置（各插件的目录路径注入见 RegisterPlugins 装配链）
	runtimeCfg := cfg.ToRuntime()

	// 沙箱门禁的环境覆盖（GOWORKER_SANDBOX_MODE）：非法值按启动失败处理，
	// 装配到此只占用了配置/日志，回收日志即可 —— 插件还没起。
	if err := applySandboxModeOverride(runtimeCfg); err != nil {
		log.Error("invalid sandbox mode override", "error", err)
		log.Close()
		return nil, err
	}

	observability, telemetryErr := telemetry.New(context.Background(), cfg.Telemetry)
	if telemetryErr != nil {
		log.Warn("telemetry disabled: initialization failed", "err", telemetryErr)
	}
	e := engine.NewEngine(cfg, runtimeCfg, log, engine.WithRuntimeConfigOverride(applySandboxModeOverride))

	// 注册拦截器
	e.Use(engine.LoggingInterceptor(log))

	a := &Application{
		telemetry: observability,
		Config:    cfg,
		Runtime:   runtimeCfg,
		Engine:    e,
		Log:       log,
		Services:  coreservice.NewRegistry(),
		Mode:      appOptions.mode,
		startedAt: time.Now(),
	}

	// 注册插件：builtin 的条件导入决定编译集合，registry factory 负责统一装配。
	if err := RegisterPlugins(a); err != nil {
		// 失败路径与原 main 的 defer 语义对齐：先 StopAll（已启动的插件回收）再关日志，
		// 最后经 error 交壳层决定退出方式（CLI exit 1 / mobile 转 Java 异常）。
		log.Error("register plugins failed", "error", err)
		e.StopAll()
		_ = a.closeMemoryProfile()
		a.shutdownTelemetry()
		log.Close()
		return nil, fmt.Errorf("register plugins failed: %w", err)
	}

	// 内置命令
	e.RegisterBuiltinCommands()

	// 启动插件
	if err := e.StartAll(); err != nil {
		log.Error("start plugins failed", "error", err)
		e.StopAll()
		_ = a.closeMemoryProfile()
		a.shutdownTelemetry()
		log.Close()
		return nil, fmt.Errorf("start plugins failed: %w", err)
	}

	// 发送启动事件
	e.Notify(model.Event{Type: model.EventPluginStarted, Payload: "system"})

	cleanup := func() {
		if stopErr := a.Services.Stop(); stopErr != nil {
			log.Error("stop services after startup failure", "error", stopErr)
		}
		e.StopAll()
		_ = a.closeMemoryProfile()
		a.shutdownTelemetry()
		_ = log.Close()
	}

	if err := registerServices(a, appOptions); err != nil {
		cleanup()
		return nil, fmt.Errorf("register services: %w", err)
	}
	if err := a.Services.Start(); err != nil {
		cleanup()
		return nil, fmt.Errorf("start services: %w", err)
	}
	return a, nil
}

// Stop shuts down services, plugins, and logging, in that order.
func (a *Application) Stop() {
	if a == nil {
		return
	}
	if a.Services != nil {
		if err := a.Services.Stop(); err != nil && a.Log != nil {
			a.Log.Error("stop services failed", "error", err)
		}
	}
	if a.Engine != nil {
		a.Engine.StopAll()
	}
	if err := a.closeMemoryProfile(); err != nil && a.Log != nil {
		a.Log.Error("close memory profile failed", "error", err)
	}
	a.shutdownTelemetry()
	if a.Log != nil {
		_ = a.Log.Close()
	}
}

func (a *Application) shutdownTelemetry() {
	if a.telemetry == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if err := a.telemetry.Shutdown(ctx); err != nil && a.Log != nil {
		a.Log.Warn("telemetry shutdown failed", "err", err)
	}
}

func (a *Application) closeMemoryProfile() error {
	if a.memoryProfile == nil {
		return nil
	}
	err := a.memoryProfile.Close()
	a.memoryProfile = nil
	return err
}
