package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/logger"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// Engine 是 goworker 的核心引擎。
//
// 职责：
//   - 插件注册与生命周期管理
//   - 命令注册与路由
//   - Tool 注册（MCP / AI）
//   - 中间件链
//   - 事件广播
type Engine struct {
	configMu              sync.Mutex
	config                *config.Config
	runtimeCfg            *runtimeconfig.Config // legacy construction-time pointer; never mutated after construction
	runtimeState          atomic.Pointer[runtimeconfig.Config]
	runtimeConfigOverride func(*runtimeconfig.Config) error
	configPath            string
	configEpoch           string
	configRevision        uint64
	log                   *logger.Logger
	plugins               map[string]model.Plugin
	pluginOrder           []string
	started               map[string]bool
	stopped               map[string]bool
	stopRequested         bool
	commands              map[string]model.Command
	tools                 map[string]model.Tool
	interceptors          []model.PluginInterceptor
	listeners             []func(model.Event)
	capabilities          map[string]any
	fallbackHandler       func(ctx *model.Context) error // 未匹配命令的兜底处理器
}

type EngineOption func(*Engine)

// WithRuntimeConfigOverride reapplies host-owned overrides before runtime updates
// are published. Callers must prepare the initial runtime config themselves.
// The daemon config remains the persistent source of truth.
func WithRuntimeConfigOverride(override func(*runtimeconfig.Config) error) EngineOption {
	return func(e *Engine) {
		e.runtimeConfigOverride = override
	}
}

// NewEngine 创建一个引擎并关联全局配置与日志器。
// l 为 nil 时回落到 stderr logger，避免调用方误传 nil 导致内部 panic。
var ErrConfigRevisionConflict = model.ErrConfigRevisionConflict

func newConfigEpoch() string {
	var epoch [16]byte
	if _, err := rand.Read(epoch[:]); err != nil {
		// rand.Read is expected to succeed on supported hosts; the fallback still makes
		// accidental cross-process revision reuse vanishingly unlikely.
		return fmt.Sprintf("%x-%d", time.Now().UnixNano(), configEpochFallback.Add(1))
	}
	return hex.EncodeToString(epoch[:])
}

var configEpochFallback atomic.Uint64

func NewEngine(cfg *config.Config, runtimeCfg *runtimeconfig.Config, l *logger.Logger, options ...EngineOption) *Engine {
	if l == nil {
		l, _ = logger.Setup(logger.Default()) // 空 File 配置必然成功
	}
	if cfg == nil {
		cfg = config.Default()
	}
	if runtimeCfg == nil {
		runtimeCfg = cfg.ToRuntime()
	}
	initialRuntime := cloneRuntimeConfig(runtimeCfg)
	e := &Engine{
		config:         cloneDaemonConfig(cfg),
		runtimeCfg:     runtimeCfg,
		configPath:     config.DefaultPath(),
		configEpoch:    newConfigEpoch(),
		configRevision: 1,
		log:            l,
		plugins:        make(map[string]model.Plugin),
		pluginOrder:    make([]string, 0),
		started:        make(map[string]bool),
		stopped:        make(map[string]bool),
		commands:       make(map[string]model.Command),
		tools:          make(map[string]model.Tool),
		interceptors:   make([]model.PluginInterceptor, 0),
		listeners:      make([]func(model.Event), 0),
		capabilities:   make(map[string]any),
	}
	for _, option := range options {
		if option != nil {
			option(e)
		}
	}
	e.runtimeState.Store(initialRuntime)
	return e
}

// Config returns a detached copy of the latest daemon configuration.
func (e *Engine) Config() *config.Config {
	e.configMu.Lock()
	defer e.configMu.Unlock()
	return cloneDaemonConfig(e.config)
}

// ConfigSnapshot returns a detached copy of the current runtime configuration.
func (e *Engine) ConfigSnapshot() *runtimeconfig.Config {
	return cloneRuntimeConfig(e.runtimeState.Load())
}

// ConfigSnapshotWithRevision returns one detached config snapshot and an opaque generation.
func (e *Engine) ConfigSnapshotWithRevision() (*runtimeconfig.Config, string) {
	e.configMu.Lock()
	defer e.configMu.Unlock()
	return cloneRuntimeConfig(e.runtimeState.Load()), e.currentConfigRevision()
}

func (e *Engine) currentConfigRevision() string {
	return fmt.Sprintf("%s-%d", e.configEpoch, e.configRevision)
}

// SaveConfig persists a replacement runtime configuration for compatibility.
// Under a runtime override, its snapshot cannot express whether Sandbox.Mode changed
// intentionally, so mode updates must use UpdateConfig instead.
// New callers should use UpdateConfig to avoid overwriting concurrent changes.
func (e *Engine) SaveConfig(cfg any) error {
	return e.saveConfig(cfg, config.Save)
}

// UpdateConfig serializes a mutation against the latest config, persists it, and only
// publishes the candidate after the write succeeds. Mutators execute once under configMu.
func (e *Engine) UpdateConfig(mutate func(*runtimeconfig.Config) error) (*runtimeconfig.Config, error) {
	if mutate == nil {
		return nil, fmt.Errorf("UpdateConfig: mutator is nil")
	}
	candidate, _, err := e.updateConfigAtRevision("", mutate, config.Save)
	return candidate, err
}

// UpdateConfigAtRevision is UpdateConfig with optimistic concurrency control. A zero
// expected revision disables the check; stale revisions fail without running the mutator.
func (e *Engine) UpdateConfigAtRevision(expected string, mutate func(*runtimeconfig.Config) error) (*runtimeconfig.Config, string, error) {
	if mutate == nil {
		return nil, "", fmt.Errorf("UpdateConfig: mutator is nil")
	}
	candidate, revision, err := e.updateConfigAtRevision(expected, mutate, config.Save)
	return candidate, revision, err
}

func (e *Engine) updateConfigAtRevision(expected string, mutate func(*runtimeconfig.Config) error, save func(*config.Config, string) error) (*runtimeconfig.Config, string, error) {
	e.configMu.Lock()
	defer e.configMu.Unlock()
	currentRevision := e.currentConfigRevision()
	if expected != "" && expected != currentRevision {
		return nil, currentRevision, fmt.Errorf("%w: expected %q, current %q", ErrConfigRevisionConflict, expected, currentRevision)
	}
	// Runtime overrides are effective-only. Mutators operate on the persisted base so
	// an unchanged overridden value remains distinguishable from an explicit update.
	candidateRuntime := cloneRuntimeConfig(e.config.ToRuntime())
	if err := mutate(candidateRuntime); err != nil {
		return nil, currentRevision, err
	}
	candidateDaemon := e.daemonConfigForRuntimeUpdate(candidateRuntime)
	candidateRuntime = candidateDaemon.ToRuntime()
	if err := e.applyRuntimeConfigOverride(candidateRuntime); err != nil {
		return nil, currentRevision, fmt.Errorf("UpdateConfig: apply runtime override: %w", err)
	}
	if err := candidateRuntime.LLM.Validate(); err != nil {
		return nil, currentRevision, fmt.Errorf("UpdateConfig: invalid LLM configuration: %w", err)
	}
	if err := save(candidateDaemon, e.configPath); err != nil {
		return nil, currentRevision, err
	}
	e.publishConfig(candidateDaemon, candidateRuntime)
	return cloneRuntimeConfig(candidateRuntime), e.currentConfigRevision(), nil
}

func (e *Engine) saveConfig(cfg any, save func(*config.Config, string) error) error {
	rc, ok := cfg.(*runtimeconfig.Config)
	if !ok {
		return fmt.Errorf("SaveConfig: unexpected config type %T", cfg)
	}
	e.configMu.Lock()
	defer e.configMu.Unlock()
	candidateRuntime := cloneRuntimeConfig(rc)
	// With an override, a replacement snapshot cannot distinguish an explicit mode
	// update from the effective value returned by ConfigSnapshot.
	if e.runtimeConfigOverride != nil {
		candidateRuntime.Sandbox.Mode = e.config.Sandbox.Mode
	}
	candidateDaemon := e.daemonConfigForRuntimeUpdate(candidateRuntime)
	candidateRuntime = candidateDaemon.ToRuntime()
	if err := e.applyRuntimeConfigOverride(candidateRuntime); err != nil {
		return fmt.Errorf("SaveConfig: apply runtime override: %w", err)
	}
	if err := candidateRuntime.LLM.Validate(); err != nil {
		return fmt.Errorf("SaveConfig: invalid LLM configuration: %w", err)
	}
	if err := save(candidateDaemon, e.configPath); err != nil {
		return err
	}
	e.publishConfig(candidateDaemon, candidateRuntime)
	return nil
}

func (e *Engine) publishConfig(daemonCfg *config.Config, runtimeCfg *runtimeconfig.Config) {
	e.config = cloneDaemonConfig(daemonCfg)
	e.runtimeState.Store(cloneRuntimeConfig(runtimeCfg))
	e.configRevision++
}

// UpdateDaemonConfig serializes changes made through daemon-only configuration paths.
func (e *Engine) UpdateDaemonConfig(mutate func(*config.Config) error) error {
	if mutate == nil {
		return fmt.Errorf("UpdateDaemonConfig: mutator is nil")
	}
	e.configMu.Lock()
	defer e.configMu.Unlock()
	candidateDaemon := cloneDaemonConfig(e.config)
	if err := mutate(candidateDaemon); err != nil {
		return err
	}
	candidateRuntime := cloneRuntimeConfig(candidateDaemon.ToRuntime())
	if err := e.applyRuntimeConfigOverride(candidateRuntime); err != nil {
		return fmt.Errorf("UpdateDaemonConfig: apply runtime override: %w", err)
	}
	if err := candidateRuntime.LLM.Validate(); err != nil {
		return fmt.Errorf("UpdateDaemonConfig: invalid LLM configuration: %w", err)
	}
	if err := saveConfigPath(candidateDaemon, e.configPath); err != nil {
		return err
	}
	e.publishConfig(candidateDaemon, candidateRuntime)
	return nil
}

func (e *Engine) daemonConfigForRuntimeUpdate(candidate *runtimeconfig.Config) *config.Config {
	candidateDaemon := cloneDaemonConfig(e.config)
	candidateDaemon.ApplyRuntime(candidate)
	if candidate.Sandbox.Mode == e.config.Sandbox.Mode {
		// The runtime override is applied after persistence and never enters the file.
		candidateDaemon.Sandbox.Mode = e.config.Sandbox.Mode
	}
	return candidateDaemon
}

func (e *Engine) applyRuntimeConfigOverride(cfg *runtimeconfig.Config) error {
	if e.runtimeConfigOverride == nil {
		return nil
	}
	return e.runtimeConfigOverride(cfg)
}

func saveConfigPath(cfg *config.Config, path string) error { return config.Save(cfg, path) }

func cloneRuntimeConfig(src *runtimeconfig.Config) *runtimeconfig.Config {
	if src == nil {
		return nil
	}
	clone := *src
	clone.LLM = src.LLM.Clone()
	clone.Reviewer = src.Reviewer.Clone()
	clone.Sandbox.DeniedPatterns = append([]string(nil), src.Sandbox.DeniedPatterns...)
	clone.Sandbox.RiskyPatterns = append(src.Sandbox.RiskyPatterns[:0:0], src.Sandbox.RiskyPatterns...)
	clone.Sandbox.SafeCommands = append([]string(nil), src.Sandbox.SafeCommands...)
	clone.Sandbox.AllowRules = cloneSandboxAllowRules(src.Sandbox.AllowRules)
	clone.Sandbox.ToolAllowRules = append(src.Sandbox.ToolAllowRules[:0:0], src.Sandbox.ToolAllowRules...)
	clone.MCP.Servers = append(src.MCP.Servers[:0:0], src.MCP.Servers...)
	for i := range clone.MCP.Servers {
		clone.MCP.Servers[i].Args = append([]string(nil), src.MCP.Servers[i].Args...)
	}
	clone.Orchestration.Workers = append(src.Orchestration.Workers[:0:0], src.Orchestration.Workers...)
	for i := range clone.Orchestration.Workers {
		clone.Orchestration.Workers[i].Args = append([]string(nil), src.Orchestration.Workers[i].Args...)
	}
	clone.Orchestration.Routes = append(src.Orchestration.Routes[:0:0], src.Orchestration.Routes...)
	for i := range clone.Orchestration.Routes {
		clone.Orchestration.Routes[i].Keywords = append([]string(nil), src.Orchestration.Routes[i].Keywords...)
	}
	return &clone
}

func cloneSandboxAllowRules(rules []sandbox.AllowRuleConfig) []sandbox.AllowRuleConfig {
	clone := append(rules[:0:0], rules...)
	for i := range clone {
		clone[i].Effects = append([]string(nil), rules[i].Effects...)
	}
	return clone
}

func cloneDaemonAllowRules(rules []config.AllowRuleConfig) []config.AllowRuleConfig {
	clone := append(rules[:0:0], rules...)
	for i := range clone {
		clone[i].Effects = append([]string(nil), rules[i].Effects...)
	}
	return clone
}

func cloneDaemonConfig(src *config.Config) *config.Config {
	if src == nil {
		return nil
	}
	clone := *src
	clone.LLM = src.LLM.Clone()
	clone.Reviewer = src.Reviewer.Clone()
	clone.Sandbox.DeniedPatterns = append([]string(nil), src.Sandbox.DeniedPatterns...)
	clone.Sandbox.RiskyPatterns = append(src.Sandbox.RiskyPatterns[:0:0], src.Sandbox.RiskyPatterns...)
	clone.Sandbox.SafeCommands = append([]string(nil), src.Sandbox.SafeCommands...)
	clone.Sandbox.AllowRules = cloneDaemonAllowRules(src.Sandbox.AllowRules)
	clone.Sandbox.ToolAllowRules = append(src.Sandbox.ToolAllowRules[:0:0], src.Sandbox.ToolAllowRules...)
	clone.MCP.Servers = append(src.MCP.Servers[:0:0], src.MCP.Servers...)
	for i := range clone.MCP.Servers {
		clone.MCP.Servers[i].Args = append([]string(nil), src.MCP.Servers[i].Args...)
	}
	clone.Orchestration.Workers = append(src.Orchestration.Workers[:0:0], src.Orchestration.Workers...)
	for i := range clone.Orchestration.Workers {
		clone.Orchestration.Workers[i].Args = append([]string(nil), src.Orchestration.Workers[i].Args...)
	}
	clone.Orchestration.Routes = append(src.Orchestration.Routes[:0:0], src.Orchestration.Routes...)
	for i := range clone.Orchestration.Routes {
		clone.Orchestration.Routes[i].Keywords = append([]string(nil), src.Orchestration.Routes[i].Keywords...)
	}
	return &clone
}

// SetFallbackHandler 设置未匹配命令的兜底处理器。
// 当用户输入不是任何已注册命令时，引擎会调用此 handler 而非返回错误。
func (e *Engine) SetFallbackHandler(fn func(ctx *model.Context) error) {
	e.fallbackHandler = fn
}

func (e *Engine) RegisterCapability(name string, capability any) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("capability name is required")
	}
	if capability == nil {
		return fmt.Errorf("capability %q is nil", name)
	}
	if _, exists := e.capabilities[name]; exists {
		return fmt.Errorf("capability %q already registered", name)
	}
	e.capabilities[name] = capability
	return nil
}

func (e *Engine) Capability(name string) (any, bool) {
	capability, ok := e.capabilities[name]
	return capability, ok
}

func (e *Engine) UnregisterCapability(name string) {
	delete(e.capabilities, name)
}

// ---- Middleware ----

// Use 注册一个中间件，按注册顺序依次执行。
func (e *Engine) Use(interceptor model.PluginInterceptor) {
	e.interceptors = append(e.interceptors, interceptor)
}

// ---- Plugin ----

// Register 注册一个插件并初始化。
func (e *Engine) Register(p model.Plugin) error {
	name := p.Name()
	if _, exists := e.plugins[name]; exists {
		return fmt.Errorf("plugin %q already registered", name)
	}

	// 依赖检查
	if dp, ok := p.(model.DependentPlugin); ok {
		for _, dep := range dp.Dependencies() {
			if _, exists := e.plugins[dep]; !exists {
				return fmt.Errorf("plugin %q depends on %q, not registered", name, dep)
			}
		}
	}

	// 构造 Hub 适配器，暴露有限 API 给插件
	hub := e.pluginHub()

	// Init
	if err := p.Init(hub); err != nil {
		return fmt.Errorf("plugin %q init: %w", name, err)
	}

	e.plugins[name] = p
	e.pluginOrder = append(e.pluginOrder, name)
	e.log.Info("plugin registered", "name", name)
	return nil
}

// pluginHub 构造 *model.Hub 适配器，将 Engine 的方法暴露给插件。
func (e *Engine) pluginHub() *model.Hub {
	return &model.Hub{
		RegisterCommand: func(cmd model.Command) error {
			return e.RegisterCommand(cmd)
		},
		RegisterTool: func(tool model.Tool) error {
			return e.RegisterTool(tool)
		},
		AddEventListener: func(fn func(model.Event)) {
			e.listeners = append(e.listeners, fn)
		},
		Plugin: func(name string) model.Plugin {
			return e.plugins[name]
		},
		Plugins: func() []string {
			return e.Plugins()
		},
		Tools: func() []model.Tool {
			return e.Tools()
		},
		Notify: func(event model.Event) {
			e.Notify(event)
		},
		Eval: func(ctx *model.Context, input string) error {
			return e.Eval(ctx, input)
		},
		Config:                     e.ConfigSnapshot(),
		ConfigSnapshot:             e.ConfigSnapshot,
		ConfigSnapshotWithRevision: e.ConfigSnapshotWithRevision,
		UpdateConfig:               e.UpdateConfig,
		UpdateConfigAtRevision:     e.UpdateConfigAtRevision,
		SaveConfig:                 e.SaveConfig,
		SetFallbackHandler: func(fn func(ctx *model.Context) error) {
			e.SetFallbackHandler(fn)
		},
		RegisterCapability:   e.RegisterCapability,
		Capability:           e.Capability,
		UnregisterCapability: e.UnregisterCapability,
	}
}

// Command 注册

// RegisterCommand 注册一个命令，支持别名。
func (e *Engine) RegisterCommand(cmd model.Command) error {
	if _, exists := e.commands[cmd.Name]; exists {
		return fmt.Errorf("command %q already registered", cmd.Name)
	}
	e.commands[cmd.Name] = cmd

	for _, alias := range cmd.Aliases {
		if _, exists := e.commands[alias]; exists {
			e.log.Warn("alias conflicts, skipping", "alias", alias)
			continue
		}
		e.commands[alias] = cmd
	}

	e.log.Info("command registered", "command", cmd.Name)
	return nil
}

// Commands 返回所有已注册的命令（去重）。
func (e *Engine) Commands() []model.Command {
	seen := make(map[string]bool)
	out := make([]model.Command, 0, len(e.commands))
	for _, cmd := range e.commands {
		if !seen[cmd.Name] {
			seen[cmd.Name] = true
			out = append(out, cmd)
		}
	}
	return out
}

// ---- Tool 注册 ----

func (e *Engine) RegisterTool(tool model.Tool) error {
	if _, exists := e.tools[tool.Name]; exists {
		return fmt.Errorf("tool %q already registered", tool.Name)
	}
	e.tools[tool.Name] = tool
	e.log.Info("tool registered", "tool", tool.Name)
	return nil
}

func (e *Engine) Tools() []model.Tool {
	out := make([]model.Tool, 0, len(e.tools))
	for _, tool := range e.tools {
		out = append(out, tool)
	}
	// map 迭代顺序随机 → 排序保证稳定。工具清单会进 system prompt 与请求 tools 字段，
	// 顺序一旦抖动，整条前缀就变，LLM 前缀缓存全部击穿 —— 排序的代价远小于此。
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ---- 核心执行 ----

// Eval 解析输入并执行命令，经过中间件链。
func (e *Engine) Eval(ctx *model.Context, input string) error {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return fmt.Errorf("empty input")
	}

	name := parts[0]
	cmd, exists := e.commands[name]
	if !exists {
		if e.fallbackHandler != nil {
			// 不以 / 开头的是自然语言输入，把全部内容传给 fallback
			if strings.HasPrefix(input, "/") {
				ctx.Args = parts[1:]
			} else {
				ctx.Args = parts
			}
			return e.fallbackHandler(ctx)
		}
		return fmt.Errorf("unknown command: %q", name)
	}

	ctx.Args = parts[1:]
	if cmd.Authorize != nil {
		if err := cmd.Authorize(ctx); err != nil {
			return err
		}
	}

	// 洋葱模型：从最后一个 interceptor 开始往前层层包裹。
	// 执行时从最外层往里剥，每个 interceptor 调 next() 进入下一层，
	// next() 返回后执行收尾逻辑（剥洋葱）。
	//
	// 注册 [A, B, C] → 构建 [A → B → C → handler]
	// 执行 A → B → C → handler → C → B → A
	var next func() error

	// 最内层：curry 住 ctx，把 Handler 转换成 func() error
	next = func() error { return cmd.Handler(ctx) }

	for i := len(e.interceptors) - 1; i >= 0; i-- {
		interceptor := e.interceptors[i]
		// 用中间变量固定住 "当前 next"，防止闭包捕获循环变量
		handler := next
		next = func() error {
			return interceptor(ctx, handler)
		}
	}

	// 从最外层 interceptor 开始执行
	return next()
}

// ---- 生命周期 ----

func (e *Engine) StartAll() error {
	if e.stopRequested {
		return fmt.Errorf("engine lifecycle already stopped")
	}
	for _, name := range e.pluginOrder {
		if e.started[name] {
			continue
		}
		plugin := e.plugins[name]
		if err := plugin.Start(); err != nil {
			e.StopAll()
			return fmt.Errorf("plugin %q start: %w", name, err)
		}
		e.started[name] = true
		e.Notify(model.Event{Type: model.EventPluginStarted, Payload: name})
		e.log.Info("plugin started", "name", name)
	}
	return nil
}

func (e *Engine) StopAll() {
	e.stopRequested = true
	for i := len(e.pluginOrder) - 1; i >= 0; i-- {
		name := e.pluginOrder[i]
		if e.stopped[name] {
			continue
		}
		wasStarted := e.started[name]
		if err := e.plugins[name].Stop(); err != nil {
			e.log.Error("plugin stop error", "name", name, "error", err)
			continue
		}
		e.stopped[name] = true
		if wasStarted {
			e.Notify(model.Event{Type: model.EventPluginStopped, Payload: name})
		}
		e.log.Info("plugin stopped", "name", name)
	}
}

// AddEventListener 注册外部事件监听者（前端桥接 statusbar 等场景）。
func (e *Engine) AddEventListener(fn func(model.Event)) {
	e.listeners = append(e.listeners, fn)
}

// Notify 向所有 EventAwarePlugin 和外部监听者广播事件。
func (e *Engine) Notify(event model.Event) {
	for _, name := range e.pluginOrder {
		p := e.plugins[name]
		if ep, ok := p.(model.EventAwarePlugin); ok {
			if err := ep.OnEvent(event); err != nil {
				e.log.Error("plugin OnEvent error", "name", name, "event", event.Type, "error", err)
			}
		}
	}
	for _, fn := range e.listeners {
		fn(event)
	}
}

// ---- 查询 ----

func (e *Engine) Plugin(name string) model.Plugin {
	return e.plugins[name]
}

func (e *Engine) Plugins() []string {
	return append([]string(nil), e.pluginOrder...)
}

func (e *Engine) HasPlugin(name string) bool {
	_, ok := e.plugins[name]
	return ok
}
