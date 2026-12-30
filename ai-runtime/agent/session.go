package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	coreagent "github.com/tinguo/goworker/ai-core/agent"
	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/session"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

// Session 管理会话状态与 Run、Compact、流式输出和历史写入。

// NewSession 创建一个会话。usage 初始清零，conversation 从空开始。
// 有 store 时从持久化恢复会话（重启恢复），无 store（nil）时纯内存。
func NewSession(deps SessionDeps) *Session {
	deps.RunMiddlewares = append([]RunMiddleware(nil), deps.RunMiddlewares...)
	deps.AgentMiddlewareFactories = append([]func() core.Middleware(nil), deps.AgentMiddlewareFactories...)
	if deps.Observer != nil {
		deps.RunMiddlewares = append(deps.RunMiddlewares, runTelemetryMiddleware{observer: deps.Observer})
		deps.AgentMiddlewareFactories = append(deps.AgentMiddlewareFactories, func() core.Middleware { return middlewares.NewTelemetryMiddleware() })
	}
	s := &Session{
		usage:         core.NewUsageTracker(),
		deps:          deps,
		workDir:       deps.CWD,
		securityState: session.SecurityState{ApprovalMode: session.ApprovalModeManual},
	}
	if deps.SecurityStore != nil {
		s.securityState = normalizedSecurityState(deps.SecurityStore.SecurityState())
	} else if validAgentApprovalMode(deps.InitialApprovalMode) {
		s.securityState.ApprovalMode = deps.InitialApprovalMode
	}
	_ = s.refreshConversation() // 构造时无并发，锁无害；与运行时共用统一刷新路径
	return s
}

func cloneRuntimeConfig(cfg *runtimeconfig.Config) *runtimeconfig.Config {
	if cfg == nil {
		return nil
	}
	clone := *cfg
	clone.LLM = cfg.LLM.Clone()
	clone.Reviewer = cfg.Reviewer.Clone()
	clone.Sandbox.DeniedPatterns = append([]string(nil), cfg.Sandbox.DeniedPatterns...)
	clone.Sandbox.RiskyPatterns = append(cfg.Sandbox.RiskyPatterns[:0:0], cfg.Sandbox.RiskyPatterns...)
	clone.Sandbox.SafeCommands = append([]string(nil), cfg.Sandbox.SafeCommands...)
	clone.Sandbox.AllowRules = append(cfg.Sandbox.AllowRules[:0:0], cfg.Sandbox.AllowRules...)
	for i := range clone.Sandbox.AllowRules {
		clone.Sandbox.AllowRules[i].Effects = append([]string(nil), cfg.Sandbox.AllowRules[i].Effects...)
	}
	clone.Sandbox.ToolAllowRules = append(cfg.Sandbox.ToolAllowRules[:0:0], cfg.Sandbox.ToolAllowRules...)
	clone.MCP.Servers = append(cfg.MCP.Servers[:0:0], cfg.MCP.Servers...)
	for i := range clone.MCP.Servers {
		clone.MCP.Servers[i].Args = append([]string(nil), cfg.MCP.Servers[i].Args...)
	}
	clone.Dispatch.Workers = append(cfg.Dispatch.Workers[:0:0], cfg.Dispatch.Workers...)
	for i := range clone.Dispatch.Workers {
		clone.Dispatch.Workers[i].Args = append([]string(nil), cfg.Dispatch.Workers[i].Args...)
	}
	clone.Dispatch.Routes = append(cfg.Dispatch.Routes[:0:0], cfg.Dispatch.Routes...)
	for i := range clone.Dispatch.Routes {
		clone.Dispatch.Routes[i].Keywords = append([]string(nil), cfg.Dispatch.Routes[i].Keywords...)
	}
	return &clone
}

func (s *Session) configSnapshot() *runtimeconfig.Config {
	if s.deps.ConfigSnapshot != nil {
		return cloneRuntimeConfig(s.deps.ConfigSnapshot())
	}
	return cloneRuntimeConfig(s.deps.Config)
}

// SetCWD 更新会话工作目录（client 经 wire 重新声明、宿主校验后写入，如
// session/load 重新声明 cwd）。锁内写入，与 Run 的读取互斥。
func (s *Session) SetCWD(cwd string) {
	s.mu.Lock()
	s.workDir = cwd
	s.mu.Unlock()
}

// cwd 返回会话工作目录快照（空 = 未声明，工具回退 cfg.AllowedWorkDir）。
func (s *Session) cwd() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workDir
}

func sessionSandboxConfig(cfg *runtimeconfig.Config) *sandbox.Config {
	compiled := sandbox.NewFromConfig(&cfg.Sandbox)
	compiled.AllowRules = nil
	compiled.ToolAllowRules = nil
	return compiled
}

// Run 执行一轮对话并提交历史。模型错误作为消息写入后按 Failed/Cancelled 记账；
// 持久化失败优先返回 Failed 且 Persisted=false，成功时 Completed 且 Persisted=true。
// 空输入不启动执行；第二返回值仅用于调用层错误。
func (s *Session) Run(ctx context.Context, req RunRequest, cb RunCallbacks) (result RunResult, retErr error) {
	runHooks := currentRunLifecycle(ctx)
	if runHooks == nil {
		ctx, runHooks = s.beginRunLifecycle(ctx, RunLifecycleEvent{ParentContext: req.LifecycleParent})
		runHooks.Started()
		defer func() { runHooks.Finished(result) }()
	}
	req.Input = req.Input.Snapshot()
	input, inputErr := req.Input.PlainText()
	if inputErr != nil {
		return RunResult{State: RunFailed, Err: inputErr}, inputErr
	}
	if input == "" {
		if cb.Write != nil {
			cb.Write("用法: /agent <你的问题>\n")
		}
		// 未进入 ReAct，不创建 AgentRun：记取消态，成功/失败/持久化均无从谈起。
		return RunResult{State: RunCancelled}, nil
	}

	// A run observes one immutable session-security revision. Changes made while it
	// executes are visible only to a later Run.
	var securitySnapshot session.SecurityState
	if req.securitySnapshot != nil {
		securitySnapshot = cloneSecurityState(*req.securitySnapshot)
	} else {
		securitySnapshot = s.SecurityState()
	}
	ctx = withSecurityStateSnapshot(ctx, securitySnapshot)
	prepareCtx, finishPrepare := runHooks.Phase(ctx, RunPhasePrepare)
	defer func() {
		outcome := core.OutcomeFromError(result.Err)
		if result.State == RunFailed {
			outcome = core.OutcomeError
		}
		if result.State == RunCancelled && outcome == core.OutcomeSuccess {
			outcome = core.OutcomeCancelled
		}
		finishPrepare(RunPhaseResult{Outcome: outcome, Err: result.Err})
	}()

	cfg := req.Config
	if cfg == nil {
		cfg = s.configSnapshot()
	} else {
		cfg = cloneRuntimeConfig(cfg)
	}
	if cfg == nil {
		err := errors.New("agent: runtime configuration is unavailable")
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ %v\n", err))
		}
		return RunResult{State: RunFailed, Err: err, Persisted: false}, nil
	}

	// usage 是会话累计账本：跨多次 /agent 累计，直到 /new 用新对象替换当前会话才清零。
	// Session rules are independent of legacy global allow-lists; old rules require explicit import.
	sandboxCfg := sessionSandboxConfig(cfg)
	// 会话工作目录渗透：client 声明经宿主校验，并在每轮按本轮 cfg 快照重新验证，
	// 避免 Sandbox 边界收紧后沿用旧声明。通过后才优先作为工具执行目录 —— bash 的
	// cmd.Dir 与 read/write 的相对路径基准都取自 AllowedWorkDir；为空则回退现行为
	//（cfg.AllowedWorkDir，NewFromConfig 兜底进程 cwd）。只改本会话的沙箱配置副本，
	// 不动全局配置。
	if cwd := s.cwd(); cwd != "" {
		if s.deps.ValidateCWD != nil {
			if err := s.deps.ValidateCWD(cwd, cfg); err != nil {
				if cb.Write != nil {
					cb.Write(fmt.Sprintf("✘ %v\n", err))
				}
				return RunResult{State: RunFailed, Err: err, Persisted: false}, nil
			}
		}
		sandboxCfg.AllowedWorkDir = cwd
	}
	hostTools := &core.HostToolCollector{}
	memoryAccess := RunMemoryAccess{}
	if identity, ok := RunIdentityFromContext(ctx); ok {
		scope := s.deps.MemoryScope
		if scope == (memory.Scope{}) {
			scope = memory.Scope{Kind: memory.ScopeGlobal}
		}
		candidate := RunMemoryAccess{
			Actor: memory.Actor{Kind: memory.ActorRun, ID: identity.RunID},
			Grant: req.MemoryGrant, Scope: scope, SessionID: identity.SessionID,
		}
		if candidate.Validate() == nil {
			memoryAccess = candidate
		}
	}
	req.ToolOptions.MemoryAccess = memoryAccess
	req.ToolOptions.HostTools = hostTools
	tools := s.deps.CollectTools(sandboxCfg, req.ToolOptions)
	// 连接级工具源惰性合并：probe 只在本轮确实收集工具时发生一次，probe 失败
	// 返回空切片，不影响 bash/mcp 工具。
	if req.ToolSource != nil {
		tools = append(tools, req.ToolSource(prepareCtx)...)
	}
	toolSet, err := core.NewToolSet(hostTools.Tools(), tools)
	if err != nil {
		err = fmt.Errorf("agent: assemble tools: %w", err)
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ %v\n", err))
		}
		return RunResult{State: RunFailed, Err: err}, nil
	}
	tools = toolSet.Definitions()

	// 命令决策审计：配置开启时首次 Run 惰性打开，复用文件句柄（不每轮重开）。
	if s.audit == nil && cfg.Sandbox.AuditLog {
		lg, err := sandbox.OpenAudit(s.deps.AuditDir)
		if err != nil {
			slog.Warn("sandbox: audit open failed, audit disabled", "err", err)
		} else {
			s.audit = lg
		}
	}

	provider, err := s.deps.NewProvider(cfg)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ Provider 配置错误: %v\n", err))
		}
		return RunResult{State: RunFailed, Err: err, Persisted: false}, nil
	}
	decisions := make(chan hitl.Decision, 1)
	// 每 Run 一实例的错误捕获(AC-1):捕获 AfterAgentEvent.Err 供最终记账,
	// 见 errcapture.go 的 happens-before 论证。
	errCap := &runErrorCapture{}
	policy, reviewer, policyEnabled := s.autoApprovalDependencies(ctx, securitySnapshot, sandboxCfg, cfg)
	mws := s.buildMiddlewareChain(cb, provider, sandboxCfg, cfg, decisions, errCap, policy, reviewer, policyEnabled, securitySnapshot.ApprovalMode == session.ApprovalModeAuto || securitySnapshot.ApprovalMode == session.ApprovalModeAcceptEdits, toolSet)
	inputIDCapture := &inputMessageIDCapture{}
	mws = append(mws, inputIDCapture)
	systemPrompt := s.buildSystemPrompt(cfg, tools)

	opts := []coreagent.Option{
		coreagent.WithMaxIterations(cfg.LLM.MaxIterations),
		coreagent.WithModelInputPreparer(s.newModelInputPreparer(provider, cfg, memoryAccess)),
	}
	agent := coreagent.NewAgent(provider, systemPrompt, toolSet, mws, opts...)

	// agentCtx 不设硬超时：多轮 tool call 总耗时不可控，5 分钟硬超时只会在工具循环
	// 中途切断会话，且超时瞬间 sendToken 会把唯一的错误提示吞掉，前端表现成"莫名停止"。
	// 兜底交给单次请求自身：provider http 30s 超时；bash 类子进程工具受 60s 限制。
	finishPrepare(RunPhaseResult{Outcome: core.OutcomeSuccess})
	agentCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 快照历史给本轮的 Run（工具重入触发的 /compact 不会污染本次运行的输入）
	s.mu.Lock()
	conv := s.conversation
	s.mu.Unlock()

	tokenCh, msgCh, err := agent.Run(agentCtx, conv, req.Input)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ %v\n", err))
		}
		// Cancellation and deadlines map to cancelled, never failed, while user-visible
		// output is unchanged. This is defensive since ai-core normally returns no sync error.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return RunResult{State: RunCancelled, Err: err, Persisted: false}, nil
		}
		return RunResult{State: RunFailed, Err: err, Persisted: false}, nil
	}
	s.streamTokens(cfg, cb, agentCtx, tokenCh, decisions)

	// 保存对话历史；请求准备阶段的临时上下文不会写入 History。
	messages := <-msgCh
	// 等待 msgCh 与 agent goroutine 的发送建立 happens-before，确保错误捕获可见。
	runErr := errCap.captured()
	if len(messages) > 1 {
		_, finishPersist := runHooks.Phase(ctx, RunPhasePersist)
		defer func() {
			if result.Persisted {
				finishPersist(RunPhaseResult{Outcome: core.OutcomeSuccess})
			} else {
				finishPersist(RunPhaseResult{Outcome: core.OutcomeError, Err: result.Err})
			}
		}()
		conv2 := messages[1:] // messages[0] 是 system prompt
		if s.deps.Store == nil {
			// 纯内存模式：保持旧行为。内存 conversation 即事实源，RunCompleted 记 Persisted=true。
			s.mu.Lock()
			s.conversation = conv2
			s.mu.Unlock()
		} else {
			// 持久化模式：检测压缩 → compact 或直接 commit。
			// 「模型成功 ≠ 持久化成功」：Compact/Commit 失败一律 RunFailed+Persisted=false，
			// 绝不记 RunCompleted；Checkpoint 失败维持 warn 不改 State。
			if from, to, summary, ok := session.DetectCompact(conv, conv2); ok {
				// conv2[0] 是摘要（system），由 compact 节点承载，不落 msg
				if err := s.deps.Store.Compact(from, to, summary); err != nil {
					slog.Warn("session: compact failed", "err", err)
					return RunResult{State: RunFailed, Err: fmt.Errorf("session: compact conversation: %w", err), Persisted: false}, nil
				}
				if len(conv2) > 1 {
					if err := s.commitRunMessages(ctx, conv2[1:], inputIDCapture.id, req.MemoryGrant); err != nil {
						slog.Warn("session: commit after compact failed", "err", err)
						return RunResult{State: RunFailed, Err: fmt.Errorf("session: commit conversation: %w", err), Persisted: false}, nil
					}
				}
			} else {
				if err := s.commitRunMessages(ctx, conv2, inputIDCapture.id, req.MemoryGrant); err != nil {
					slog.Warn("session: commit failed", "err", err)
					return RunResult{State: RunFailed, Err: fmt.Errorf("session: commit conversation: %w", err), Persisted: false}, nil
				}
			}
			// 提交后自动打 checkpoint，作为 /rewind 回溯锚点（plan「核心模型」）
			if err := s.deps.Store.Checkpoint(Truncate(input, 80)); err != nil {
				slog.Warn("session: checkpoint after commit failed", "err", err)
			}
			if err := s.refreshConversation(); err != nil {
				slog.Warn("session: refresh conversation after run failed", "err", err)
			}
		}
	}
	// runErr 在消息历史写入后记账；持久化失败则提前返回 Failed。
	if runErr != nil {
		state := RunFailed
		if errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) {
			state = RunCancelled
		}
		return RunResult{State: state, Err: runErr, Persisted: true}, nil
	}
	return RunResult{State: RunCompleted, Persisted: true}, nil
}

// streamTokens 消费 agent 的流式输出：渲染 token、转发 HITL 决策。
// HITL 决策由前端按 spec 契约完成，plugin 只负责转交；agentCtx 取消时决策投递放弃。
func (s *Session) streamTokens(cfg *runtimeconfig.Config, cb RunCallbacks, agentCtx context.Context, tokenCh <-chan core.Token, decisions chan hitl.Decision) {
	runHooks := currentRunLifecycle(agentCtx)
	for tok := range tokenCh {
		runHooks.Token(tok)
		// 先输出内容再检查 Done — Done token 也可能带内容（如错误信息）。
		// 空 content 的 Done 也要转发：前端靠它定稿未完成的流式渲染。
		showToken := tok.Type != core.TokenTypeThinking || cfg.LLM.Thinking.Show
		isToolLifecycle := tok.Type == core.TokenTypeToolCall || tok.Type == core.TokenTypeToolResult
		if showToken && cb.EmitToken != nil && (tok.Content != "" || tok.Done || isToolLifecycle) {
			cb.EmitToken(tok)
		}
		if showToken && cb.WriteToken != nil && (tok.Content != "" || tok.Done) {
			kind, c := renderKind(tok)
			cb.WriteToken(kind, c, tok.Done)
		}
		if tok.Done {
			break
		}
		if tok.Type == core.TokenTypeEvent && tok.Event != nil && tok.Event.Type == hitl.EventInterrupt {
			var req hitl.InterruptRequest
			if err := json.Unmarshal(tok.Event.Data, &req); err != nil {
				slog.Warn("hitl: decode interrupt event failed", "err", err)
				continue
			}
			decision := hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
			if cb.Decide != nil {
				decision = cb.Decide(&req)
			}
			select {
			case decisions <- decision:
			case <-agentCtx.Done():
			}
			continue
		}
	}
	if cb.Write != nil {
		cb.Write("\n")
	}
}

func (s *Session) autoApprovalDependencies(ctx context.Context, state session.SecurityState, sandboxCfg *sandbox.Config, cfg *runtimeconfig.Config) (sandbox.PolicySnapshot, middlewares.AutoReviewer, bool) {
	policyEnabled := state.ApprovalMode == session.ApprovalModeManual || state.ApprovalMode == session.ApprovalModeAcceptEdits || state.ApprovalMode == session.ApprovalModeAuto
	identity, ok := RunIdentityFromContext(ctx)
	sessionID := "unmanaged-run"
	if ok {
		sessionID = identity.SessionID
	}
	policyRules := sessionPolicyRules(sessionID, state.Rules)
	policy, err := sandbox.NewPolicySnapshot(sessionID, sandbox.ApprovalMode(state.ApprovalMode), sandboxCfg, policyRules)
	if err != nil {
		slog.Warn("sandbox: build run policy snapshot failed; session approval will deny", "err", err)
		return sandbox.PolicySnapshot{}, nil, policyEnabled
	}
	if (state.ApprovalMode != session.ApprovalModeAuto && state.ApprovalMode != session.ApprovalModeAcceptEdits) || s.deps.NewReviewer == nil || cfg == nil {
		return policy, nil, policyEnabled
	}
	review, err := s.deps.NewReviewer(cfg)
	if err != nil {
		slog.Warn("reviewer: construct reviewer failed; auto approval will deny", "err", err)
		return policy, nil, policyEnabled
	}
	return policy, review, policyEnabled
}

func sessionPolicyRules(sessionID string, rules []session.ScopedRule) []sandbox.SessionAllowRule {
	converted := make([]sandbox.SessionAllowRule, 0, len(rules))
	for _, rule := range rules {
		if rule.ToolID != "bash" {
			continue
		}
		var scope struct {
			Kind   string   `json:"kind"`
			Tokens []string `json:"tokens"`
		}
		if err := json.Unmarshal(rule.Scope, &scope); err != nil || scope.Kind != "command_tokens" || len(scope.Tokens) == 0 {
			continue
		}
		maxRisk, err := sandbox.ParseRiskLevel(rule.Risk)
		if err != nil {
			continue
		}
		effects, ok := sessionRuleEffects(rule.Effects)
		if !ok || effects == 0 {
			continue
		}
		converted = append(converted, sandbox.SessionAllowRule{
			ID: rule.ID, SessionID: sessionID, ToolIdentity: "bash",
			CommandTokens: append([]string(nil), scope.Tokens...), MaxRisk: maxRisk,
			Effects: effects, Scope: "command_tokens",
		})
	}
	return converted
}

func sessionRuleEffects(names []string) (sandbox.Effects, bool) {
	var effects sandbox.Effects
	for _, name := range names {
		switch name {
		case "file_read":
			effects = effects.Add(sandbox.EffectFileRead)
		case "file_write":
			effects = effects.Add(sandbox.EffectFileWrite)
		case "network":
			effects = effects.Add(sandbox.EffectNetwork)
		case "privileged":
			effects = effects.Add(sandbox.EffectPrivileged)
		case "destructive":
			effects = effects.Add(sandbox.EffectDestructive)
		case "secret_access":
			effects = effects.Add(sandbox.EffectSecretAccess)
		case "process_spawn":
			effects = effects.Add(sandbox.EffectProcessSpawn)
		case "code_execution":
			effects = effects.Add(sandbox.EffectCodeExecution)
		default:
			return 0, false
		}
	}
	return effects, true
}

// buildMiddlewareChain 组装普通中间件；HITL 放在链尾，审批前的参数修改由其他 hook 完成。
func (s *Session) buildMiddlewareChain(cb RunCallbacks, provider core.Provider, sandboxCfg *sandbox.Config, cfg *runtimeconfig.Config, decisions chan hitl.Decision, errCap *runErrorCapture, policy sandbox.PolicySnapshot, autoReviewer middlewares.AutoReviewer, policyEnabled, autoMode bool, toolSet *core.ToolSet) []core.Middleware {
	publish := func(event string, data any) {
		if cb.Publish != nil {
			cb.Publish(event, data)
		}
	}

	hitlOptions := []middlewares.HITLOption{middlewares.WithAudit(s.audit)}
	if s.deps.SecurityStore != nil {
		hitlOptions = append(hitlOptions, middlewares.WithSessionAllowAlways(s.AddScopedRule))
	}
	if policyEnabled {
		identity := func(ctx context.Context) (string, string, bool) {
			runIdentity, ok := RunIdentityFromContext(ctx)
			if ok {
				return runIdentity.SessionID, runIdentity.RunID, true
			}
			if policy.ApprovalMode() == sandbox.ApprovalModeManual {
				return policy.SessionID(), "unmanaged-run", true
			}
			return "", "", false
		}
		hitlOptions = append(hitlOptions, middlewares.WithSessionPolicy(policy, identity, autoReviewer, toolSet))
		// Keep observing fail-closed denials even if snapshot construction failed.
		if autoMode {
			hitlOptions = append(hitlOptions, middlewares.WithAutoDecisionObserver(func(event session.AutoDecisionEvent) {
				publish(session.EventAutoDecision, event)
			}))
		}
	}
	hitlMw := middlewares.NewHITLMiddleware(*sandboxCfg, hitl.NewChannelDecisionProvider(decisions), hitlOptions...)
	// usage：观察 AfterModel 记账（累计到会话边界才清零），publish 抛 core.Usage 快照。
	// 事件契约在 ai-runtime/config（UsageEvent），前端 addon 订阅后自行渲染 —— statusbar 不进 SDK。
	runContextWindow := contextWindow(cfg)
	usageMw := middlewares.NewUsageMiddleware(s.usage, func(u core.Usage) {
		publish(runtimeconfig.EventUsage, runtimeconfig.UsageEvent{
			Usage:         u,
			ContextWindow: u.LastPromptContextWindow,
		})
	}, runContextWindow)
	// iteration：每轮迭代发一个计数事件
	iterationMw := middlewares.NewIterationMiddleware(func() {
		publish(runtimeconfig.EventIteration, nil)
	})
	mws := []core.Middleware{usageMw, iterationMw}
	for _, factory := range s.deps.AgentMiddlewareFactories {
		if factory != nil {
			if mw := factory(); mw != nil {
				mws = append(mws, mw)
			}
		}
	}
	// Title updates outlive a run and use the host's session event publisher.
	if s.deps.TitleStore != nil && provider != nil {
		once := s.deps.TitleOnce
		if once == nil {
			once = &s.titleOnce
		}
		mws = append(mws, middlewares.NewTitleMiddleware(s.deps.TitleStore, once, provider, cfg, s.deps.SessionEvent))
	}
	// The policy must see the final arguments immediately before dispatch.
	return append(mws, errCap, hitlMw)
}

func (s *Session) newModelInputPreparer(provider core.Provider, cfg *runtimeconfig.Config, access RunMemoryAccess) *middlewares.ModelInputPreparer {
	window := contextWindow(cfg)
	var memoryMw *middlewares.MemoryMiddleware
	if s.deps.MemoryReader != nil {
		memoryMw = middlewares.NewMemoryMiddleware(newMemoryServiceAdapter(s.deps.MemoryReader, access), cfg.Memory, window)
	} else if s.deps.Memory != nil {
		memoryMw = middlewares.NewMemoryMiddleware(&memoryClientAdapter{client: s.deps.Memory}, cfg.Memory, window)
	}
	compressionMw := middlewares.NewCompressionMiddleware(s.newCompressor(provider, cfg, true), window, cfg.LLM.CompressAt)
	return middlewares.NewModelInputPreparer(memoryMw, compressionMw)
}

func contextWindow(cfg *runtimeconfig.Config) int {
	_, provider, err := cfg.LLM.ResolveCurrent()
	if err != nil {
		return 0
	}
	return provider.ContextWindow
}

// newCompressor 构造压缩器，onCompress 统一记进 token 账本（/usage 能看到压缩）。
// protectSystem=true：history[0] 是本轮注入的系统提示，压掉模型就忘了怎么用工具；
// /compact 场景 conversation 不含系统提示，首位可能是上次的摘要，允许被再次滚动，传 false。
func (s *Session) newCompressor(provider core.Provider, cfg *runtimeconfig.Config, protectSystem bool) *middlewares.Compressor {
	window := contextWindow(cfg)
	return middlewares.NewCompressorWithCallbacks(provider, cfg.LLM.CompactKeep, protectSystem, func(r middlewares.CompressReport) {
		s.usage.RecordCompaction(core.Compaction{
			BeforeMsgs: r.BeforeMsgs, AfterMsgs: r.AfterMsgs, Tokens: r.Tokens,
			ContextWindow: window,
		})
	}, func(usage *core.UsageInfo, estimate int) {
		// 不完整响应产生了实际调用，但没有完成压缩；记账时不伪造 Compaction 事件。
		s.usage.RecordWithContextWindow(-1, estimate, usage, window)
	})
}

// Compact 执行 /compact：压缩会丢原文，先固化到任务档案，再压缩当前 conversation。
func (s *Session) Compact(ctx context.Context, cb RunCallbacks) error {
	cfg := s.configSnapshot()
	if cfg == nil {
		return errors.New("agent: runtime configuration is unavailable")
	}
	if s.deps.Store == nil {
		// 纯内存模式：保持旧逻辑
		return s.compactMemory(ctx, cb, cfg)
	}
	return s.compactStore(ctx, cb, cfg)
}

// compactMemory 纯内存压缩（store 禁用时的回退路径）。
func (s *Session) compactMemory(ctx context.Context, cb RunCallbacks, cfg *runtimeconfig.Config) error {
	s.mu.Lock()
	history := s.conversation
	before := len(history)
	s.mu.Unlock()

	// 压缩会丢原文，先固化到任务档案 —— 这是原文丢失前的最后一次机会。
	if s.deps.Memory != nil {
		publishStage(cb, "固化记忆中")
		sum, err := s.checkpoint(ctx, history, cfg)
		if err != nil {
			if cb.Write != nil {
				cb.Write(fmt.Sprintf("⚠ Memory consolidation failed (original text lost after compression): %v\n", err))
			}
		} else if notice := RenderCheckpointNotice(sum); notice != "" && cb.Write != nil {
			cb.Write(notice)
		}
	}

	if before == 0 {
		if cb.Write != nil {
			cb.Write("(no conversation history yet — run /agent first)\n")
		}
		return nil
	}

	provider, err := s.deps.NewProvider(cfg)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ Provider 配置错误: %v\n", err))
		}
		return nil
	}
	compressor := s.newCompressor(provider, cfg, false)
	publishStage(cb, "压缩会话历史中")

	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	compacted, err := compressor.Compress(cctx, history)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ 压缩失败: %v\n", err))
		}
		return nil
	}
	if len(compacted) >= before {
		if cb.Write != nil {
			cb.Write("(history too short or no safe split point; not compacted)\n")
		}
		return nil
	}

	s.mu.Lock()
	s.conversation = compacted
	s.mu.Unlock()
	if cb.Write != nil {
		cb.Write(fmt.Sprintf("✔ 已压缩: %d 条 → %d 条\n", before, len(compacted)))
	}
	return nil
}

// compactStore store 持久化模式压缩：ActiveView 先固化 → 压缩 → detectCompact → 落 compact。
func (s *Session) compactStore(ctx context.Context, cb RunCallbacks, cfg *runtimeconfig.Config) error {
	// 先固化再折叠（原文丢失前最后一次机会）
	publishStage(cb, "固化记忆中")
	_, _ = s.consolidate(ctx, cfg)

	view := s.deps.Store.ActiveView()
	if len(view) == 0 {
		if cb.Write != nil {
			cb.Write("(no conversation history yet — run /agent first)\n")
		}
		return nil
	}
	before := len(view)

	provider, err := s.deps.NewProvider(cfg)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ Provider 配置错误: %v\n", err))
		}
		return nil
	}
	// protectSystem=false：conversation 不含系统提示，首位可能是上次的摘要，允许被再次滚动
	compressor := s.newCompressor(provider, cfg, false)
	publishStage(cb, "压缩会话历史中")

	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	compacted, err := compressor.Compress(cctx, view)
	if err != nil {
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✘ 压缩失败: %v\n", err))
		}
		return nil
	}
	if len(compacted) >= before {
		if cb.Write != nil {
			cb.Write("(history too short or no safe split point; not compacted)\n")
		}
		return nil
	}

	// detectCompact 检测压缩前后变化，提取摘要 + 覆盖段
	if from, to, summary, ok := session.DetectCompact(view, compacted); ok {
		if err := s.deps.Store.Compact(from, to, summary); err != nil {
			if cb.Write != nil {
				cb.Write(fmt.Sprintf("✘ 压缩失败: %v\n", err))
			}
			return nil
		}
		if err := s.refreshConversation(); err != nil {
			if cb.Write != nil {
				cb.Write(fmt.Sprintf("✘ 刷新会话失败: %v\n", err))
			}
			return nil
		}
		if cb.Write != nil {
			cb.Write(fmt.Sprintf("✔ 已压缩: %d 条 → %d 条\n", before, len(s.conversation)))
		}
	} else {
		// 不可压缩（detectCompact 判断不满足条件），保持现状
		if cb.Write != nil {
			cb.Write("(history too short or no safe split point; not compacted)\n")
		}
	}
	return nil
}

// Conversation 返回当前 conversation 的锁内快照。只读用途统一走这里：
// /history 展示、/usage 估算、checkpoint 固化、/new 归档共用。
func (s *Session) Conversation() []core.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conversation
}

// ReloadFromStore 从持久化 store 刷新 conversation 为当前活跃视图。
// /rewind 等操作改变 store head 后调用，使内存 session 与磁盘状态同步。
func (s *Session) ReloadFromStore() error {
	return s.refreshConversation()
}

// refreshConversation 从 store 刷新 conversation 为当前活跃视图。
// store 为 nil 时 no-op（纯内存模式）。NewSession/Run/compactStore/rewind 共用，
// 锁内一致刷新，避免各写各的同步逻辑漂移。
func (s *Session) refreshConversation() error {
	if s.deps.Store == nil {
		return nil
	}
	s.mu.Lock()
	s.conversation = s.deps.Store.ActiveView()
	s.mu.Unlock()
	return nil
}

// LastUsageContextWindow returns the context window used by the most recent recorded model call.
func (s *Session) LastUsageContextWindow() int {
	return s.usage.Snapshot().LastPromptContextWindow
}

// UsageSnapshot 返回当前会话的用量数据（/usage 展示用，渲染留 Plugin 层）。
func (s *Session) UsageSnapshot() ([]core.Usage, []core.Compaction, core.Usage) {
	return s.usage.SnapshotAll()
}

// buildSystemPrompt 生成系统提示词。
func (s *Session) buildSystemPrompt(cfg *runtimeconfig.Config, tools []core.Tool) string {
	var b strings.Builder
	b.WriteString("You are a general assistant with tool access.\n")
	b.WriteString("Use tools when you need to explore, run commands, or modify files.\n")
	b.WriteString("Think step by step. After getting tool results, continue reasoning.\n")
	b.WriteString("When you have enough info, provide a complete answer.\n\n")

	// 注入 AGENT.md + USER.md（memory disabled 或装载失败时 Instruction 为 nil，跳过指令段）
	if s.deps.Instruction != nil {
		b.WriteString(s.deps.Instruction.Snapshot())
	}

	// 注入 tools 清单
	b.WriteString("Available tools:\n")
	for _, t := range tools {
		b.WriteString(fmt.Sprintf("- %s: %s\n", t.Name, t.Description))
	}
	b.WriteString("\nRespond naturally. Use tools when needed.")
	return b.String()
}
