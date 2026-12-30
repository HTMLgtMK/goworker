package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	appconfig "github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// 本文件是配置与诊断类命令：/agent /new /model /usage /compact /skills /history /rules。
// 命令逻辑全部委托给 Session SDK，这里只做 model.Context → RunCallbacks 的薄适配。

// ---- /agent 命令 ----

// sessionGateKey 是 withSession 的 ctx 重入标记：agent 运行期间 collectTools
// 嵌套 hub.Eval 执行会话命令时，嵌套调用已经处于 gate 临界区内，直接放行，
// 避免重复排队死锁。标记值经 ai-core 的工具执行链路（agent.go 的 toolCtx）
// 流入嵌套 Eval。
type sessionGateKey struct{}

// errAgentStopping 表示 Stop 已关闭维护请求入口。避免命令继续访问正在收尾的
// store、memory 或 MCP 资源；停机后新请求与 manager 的 closed 错误语义一致。
var errAgentStopping = errors.New("agent: plugin is stopping")

// inFlightTracker 是插件级维护请求屏障。外部维护命令不属于 AgentRun，
// manager.Close 不会等待它们；Stop 关闭入口后等待已登记请求，再释放其依赖资源。
// 计数和 closed 状态共用一把锁，确保 WaitGroup.Add 不会与零计数 Wait 竞争。
// 零值可用；Run 内嵌套 Eval 由 manager.Close 的 run.done 等待面覆盖。
type inFlightTracker struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	closed bool
}

// enter 登记一个外部在途维护请求；Stop 已关闭入口（closed）时拒绝并返回 false。
func (f *inFlightTracker) enter() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	f.wg.Add(1)
	return true
}

// exit 摘除登记；必须与成功的 enter 一一配对（调用方以 defer 持有）。
func (f *inFlightTracker) exit() { f.wg.Done() }

// closeAdmission 关闭新的维护请求入口但不等待既有请求。幂等；与 enter 使用
// 同一把锁，保证请求要么在关闭前完成登记、要么被拒绝。
func (f *inFlightTracker) closeAdmission() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
}

func (f *inFlightTracker) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// wait 只等待已经登记的维护请求；入口必须先由 closeAdmission 关闭。这里不持有
// tracker 锁，避免 Stop 等待请求或 manager 时形成锁环。幂等。
func (f *inFlightTracker) wait() { f.wg.Wait() }

// withSession resolves by binding, falls back to current, and executes under the runtime gate.
// A dangling binding is an explicit error. The resolved runtime is injected for nested
// operations; runs reenter via sessionGateKey to avoid deadlocking on their own gate.
func (p *AgentPlugin) withSession(ctx context.Context, run func(context.Context) error) error {
	// nil ctx 归一(既有测试直接构造 Context 不带 Ctx):按无绑定处理。
	if ctx == nil {
		ctx = context.Background()
	}
	// Run 内部嵌套 Eval 已经持有 Session Gate，必须绕过 tracker 和再次排队；这类
	// 闭包属于 manager 管理的 Run 生命周期，manager.Close 会等待其 run.done。
	if owner, _ := ctx.Value(sessionGateKey{}).(*AgentPlugin); owner == p {
		return run(ctx)
	}
	// 外部维护请求在插件入口即被接受/拒绝，不能等拿到 Session Gate 后才登记。
	if !p.inFlight.enter() {
		return errAgentStopping
	}
	defer p.inFlight.exit()

	rt, err := p.sessionRuntimeIn(ctx)
	if err != nil {
		return err
	}
	if rt == nil {
		return fmt.Errorf("agent: no active session")
	}
	release, err := rt.AcquireRun(ctx)
	if err != nil {
		return err
	}
	defer release()
	return run(injectResolvedSession(context.WithValue(ctx, sessionGateKey{}, p), rt))
}

func withPluginContext(ctx *model.Context, runCtx context.Context) *model.Context {
	copy := *ctx
	copy.Ctx = runCtx
	return &copy
}

// cancelCleanupTimeout bounds the wait for a canceled run to reach a persisted terminal state.
const cancelCleanupTimeout = 10 * time.Second

// requestContext normalizes a nil model.Context.Ctx to an uncancellable request.
func requestContext(ctx *model.Context) context.Context {
	if ctx == nil || ctx.Ctx == nil {
		return context.Background()
	}
	return ctx.Ctx
}

// admitAgent validates and submits an Agent prompt. handleAgent and the frontend
// SubmitPrompt capability share this single admission path so checks, callbacks,
// and security/tool policy can never diverge.
func (p *AgentPlugin) admitAgent(ctx *model.Context, input string) (runtimeagent.RunHandle, error) {
	if ctx == nil {
		return runtimeagent.RunHandle{}, fmt.Errorf("agent: prompt context required")
	}
	if err := p.sessionCWDErrorIn(ctx.Ctx); err != nil {
		return runtimeagent.RunHandle{}, err
	}
	reqCtx := requestContext(ctx)
	rt, err := p.sessionRuntimeIn(reqCtx)
	if err != nil {
		return runtimeagent.RunHandle{}, err
	}
	if rt == nil {
		return runtimeagent.RunHandle{}, fmt.Errorf("agent: no active session")
	}
	// A tool executing in this Run cannot synchronously wait on its own FIFO.
	if identity, ok := runtimeagent.RunIdentityFromContext(reqCtx); ok && identity.SessionID == rt.ID {
		return runtimeagent.RunHandle{}, runtimeagent.ErrRunActive
	}
	// Archived sessions remain read-only even when a connection has not loaded them.
	// Reject prompts here; history and usage remain read-only, and /new creates a new session.
	if st := p.storeFor(rt); st != nil && st.Archived() {
		return runtimeagent.RunHandle{}, fmt.Errorf("agent: session %q is archived and read-only", rt.ID)
	}
	handle, err := p.SubmitRun(rt.ID, runtimeagent.RunRequest{
		LifecycleParent: reqCtx,
		ValidateStart:   reqCtx.Err,
		Input:           core.TextInput(input),
		ToolSource:      ctx.ToolSource,
		ToolOptions:     ctx.ToolOptions,
		MemoryGrant:     p.admitMemoryRunGrant(rt.ID, agentcontrol.ACPMemoryTransportGrantFromCtx(reqCtx)),
	}, callbacksFromPlugin(ctx))
	if err != nil {
		return runtimeagent.RunHandle{}, err
	}
	return handle, nil
}

// handleAgent runs a prompt against the resolved session and waits for its run to finish.
// If the caller cancels, it submits cancellation and waits briefly for terminal persistence;
// a cleanup timeout returns cancellation_pending while the run continues in the background.
func (p *AgentPlugin) handleAgent(ctx *model.Context) error {
	reqCtx := requestContext(ctx)
	handle, err := p.admitAgent(ctx, strings.Join(ctx.Args, " "))
	if err != nil {
		return err
	}
	res, waitErr := handle.Wait(reqCtx)
	if waitErr != nil {
		// Wait 仅以 ctx.Err() 失败(RunHandle.Wait 契约)⇒ 请求 ctx 已取消:
		// Legacy 取消语义显式落地(Adapter 形态)。取消结果分类:只有
		// 「取消已发出(成功)」与「可证实的幂等空操作」才继续收尾等待,其余
		// 失败不假设取消已发出。
		if cerr := p.CancelRunSync(handle.SessionID, handle.RunID); cerr != nil {
			switch {
			case errors.Is(cerr, runtimeagent.ErrRunNotFound):
				// 取消与完成竞争落败:对已终态 Run 的取消是幂等空操作。
				// finalizeRun 先 run.finish 关 done 再清 active(runtime.go),
				// Active() 已清 ⇒ 终态已落盘,收尾 Wait 立即返回真实终态。
			case errors.Is(cerr, runtimeagent.ErrManagerClosed):
				// 宿主已关闭:manager.Close 取消全部在途 Run 并等待终态落盘,
				// 收尾等待消费的正是宿主关闭驱动的收敛结果。
			default:
				// 非预期失败(路由丢失等):取消是否落地不可知,继续等待可能在
				// Run 未收到取消信号时无限阻塞。slog.Error 留痕(sessionID/
				// runID/取消原因)并显式上抛,绝不静默吞掉、不伪装已取消。
				slog.Error("agent: prompt cancel failed", "session", handle.SessionID, "run", handle.RunID, "err", cerr)
				return fmt.Errorf("agent: cancel run %s in session %s after caller cancel: %w", handle.RunID, handle.SessionID, cerr)
			}
		}
		// Wait with a fresh, bounded context for terminal persistence.
		// The journal is written before done closes; timeout returns cancellation_pending while the run
		// continues and remains queryable by RunID.
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cancelCleanupTimeout)
		res, waitErr = handle.Wait(cleanupCtx)
		cancelCleanup()
		if waitErr != nil {
			return fmt.Errorf("run %s cancellation pending: %w", handle.RunID, waitErr)
		}
	}
	slog.Debug("agent: run finished", "state", res.State, "persisted", res.Persisted, "err", res.Err)
	if !handle.HasStarted() && res.State == runtimeagent.RunFailed {
		return res.Err
	}
	return nil
}

// callbacksFromPlugin 把 model.Context 的 I/O 回调适配成 runtimeagent.RunCallbacks。
// WriteToken 只在 ctx 提供时注入，避免把 nil 包装成非 nil 绕过 SDK 的 nil 保护。
func callbacksFromPlugin(ctx *model.Context) runtimeagent.RunCallbacks {
	cb := runtimeagent.RunCallbacks{
		Write:   ctx.Writer,
		Decide:  ctx.Decide,
		Publish: ctx.Publish,
	}
	if ctx.EmitToken != nil {
		cb.EmitToken = ctx.EmitToken
	}
	if ctx.WriteToken != nil {
		cb.WriteToken = func(kind runtimeagent.RenderKind, content string, done bool) {
			ctx.WriteToken(model.RenderKind(kind), content, done)
		}
	}
	return cb
}

// ---- /new 命令 ----

func (p *AgentPlugin) handleNew(ctx *model.Context) error {
	if ctx != nil && ctx.Ctx != nil {
		if binding := agentcontrol.BindingFromCtx(ctx.Ctx); binding != nil {
			if agentcontrol.ClientIDFromCtx(ctx.Ctx) != "" {
				return fmt.Errorf("agent: /new is not supported in an ACP prompt; use the standard ACP session/new method")
			}
			if binding.Get() == "" {
				binding.Set("")
				ctx.Writer("✔ New session draft ready\n")
				return nil
			}
		}
	}
	return p.withSession(ctx.Ctx, func(runCtx context.Context) error {
		runContext := withPluginContext(ctx, runCtx)
		// A dangling Binding is an explicit error: falling back to current here could
		// create a session for a different connection's selected workspace.
		oldRT, rtErr := p.sessionRuntimeIn(runCtx)
		if rtErr != nil {
			return rtErr
		}
		var old *runtimeagent.Session
		if oldRT != nil {
			old = oldRT.Session()
		}
		oldStore := p.storeFor(oldRT)

		// Capture pending conversation before selecting the new runtime. Creating a
		// session must not archive, rotate, or otherwise mutate the old persisted record.
		var pending []core.Message
		if oldStore != nil {
			pending = oldStore.PendingAfterCursor()
			if len(pending) == 0 && old != nil {
				pending = old.Conversation()
			}
		} else if old != nil {
			pending = old.Conversation()
		}
		consolidate := (p.memory != nil || p.memoryService != nil) && len(pending) > 0

		if binding := agentcontrol.BindingFromCtx(runCtx); binding != nil && agentcontrol.ClientIDFromCtx(runCtx) == "" {
			binding.Set("")
			runContext.Writer("✔ New session draft ready\n")
			runContext.Writer("✔ STM cleared, memory will be retrieved on every query\\n")
			if consolidate {
				if p.memoryService != nil {
					if oldRT == nil {
						runContext.Writer("⚠ service-backed checkpoint has no active session\n")
					} else if err := p.queueServiceCheckpoint(runCtx, oldRT.ID); err != nil {
						runContext.Writer(fmt.Sprintf("⚠ %v\n", err))
					}
				} else {
					p.bgFinalizers.Add(1)
					go func() {
						defer p.bgFinalizers.Done()
						old.CheckpointSync(context.Background(), pending, callbacksFromPlugin(runContext))
					}()
				}
			}
			if oldRT != nil {
				p.tryReleaseSession(oldRT.ID)
			}
			return nil
		}

		cwd := ""
		if oldRT != nil {
			if declared, err := oldRT.DeclaredCWD(); err == nil && !isTmpWorkspacePath(declared) {
				cwd = declared
			}
		}
		resources := p.refreshResources()
		newID, rollback, err := p.createPendingBoundSession(cwd, resources)
		if err != nil {
			return fmt.Errorf("agent: /new create session: %w", err)
		}
		defer p.releasePendingSession(newID)
		newRT := p.manager.Get(newID)
		if newRT == nil {
			rollbackErr := rollback()
			return errors.Join(
				fmt.Errorf("agent: /new created session %q without an attached runtime", newID),
				rollbackErr,
			)
		}
		if err := p.swapCurrentRuntime(newRT); err != nil {
			return errors.Join(
				fmt.Errorf("agent: /new select session %q: %w", newID, err),
				rollback(),
			)
		}

		if p.memory == nil && p.memoryService == nil {
			runContext.Writer("✔ New session started (memory disabled)\n")
		} else {
			runContext.Writer("✔ New session started\n")
		}
		runContext.Writer("✔ STM cleared, memory will be retrieved on every query\\n")

		// Background legacy consolidation survives disconnects and cancellation.
		if consolidate {
			if p.memoryService != nil {
				if oldRT == nil {
					runContext.Writer("⚠ service-backed checkpoint has no active session\n")
				} else if err := p.queueServiceCheckpoint(runCtx, oldRT.ID); err != nil {
					runContext.Writer(fmt.Sprintf("⚠ %v\n", err))
				}
			} else {
				p.bgFinalizers.Add(1)
				go func() {
					defer p.bgFinalizers.Done()
					old.CheckpointSync(context.Background(), pending, callbacksFromPlugin(runContext))
				}()
			}
		}

		// Detach only this caller's prior lifecycle reference. Other connections and
		// active runs keep their existing session/runtime alive.
		if oldRT != nil {
			if clientID := agentcontrol.ClientIDFromCtx(runCtx); clientID != "" && p.control != nil {
				p.UnbindConnectionSession(clientID, oldRT.ID)
			} else {
				p.tryReleaseSession(oldRT.ID)
			}
		}

		// /new clears only the initiating connection's selection; it does not cancel runs.
		if b := agentcontrol.BindingFromCtx(runCtx); b != nil {
			b.Set("")
		}
		return nil
	})
}

// ---- /model 命令 ----

func (p *AgentPlugin) handleModel(ctx *model.Context) error {
	if len(ctx.Args) == 0 {
		p.showConfig(ctx)
		return nil
	}
	switch ctx.Args[0] {
	case "list":
		cfg := p.configSnapshot()
		if cfg == nil {
			ctx.Writer("✘ Provider 配置不可用\n")
			return nil
		}
		names := make([]string, 0, len(cfg.LLM.Providers))
		for name := range cfg.LLM.Providers {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			provider := cfg.LLM.Providers[name]
			modelIDs := make([]string, 0, len(provider.Models))
			for id := range provider.Models {
				modelIDs = append(modelIDs, id)
			}
			sort.Strings(modelIDs)
			for _, id := range modelIDs {
				marker := " "
				if cfg.LLM.Current.Provider == name && cfg.LLM.Current.Model == id {
					marker = "*"
				}
				ctx.Writer(fmt.Sprintf("%s %s/%s (%s)\n", marker, name, id, provider.Type))
			}
		}
	case "use":
		if len(ctx.Args) != 2 {
			ctx.Writer("用法: /model use <provider>\n")
			return nil
		}
		providerName := ctx.Args[1]
		if err := p.updateRuntimeConfig(func(cfg *runtimeconfig.Config) error {
			provider, ok := cfg.LLM.Providers[providerName]
			if !ok || len(provider.Models) == 0 {
				return fmt.Errorf("provider %q 不存在或没有可用模型", providerName)
			}
			modelID := cfg.LLM.Current.Model
			if _, ok := provider.Models[modelID]; !ok {
				modelIDs := make([]string, 0, len(provider.Models))
				for id := range provider.Models {
					modelIDs = append(modelIDs, id)
				}
				sort.Strings(modelIDs)
				modelID = modelIDs[0]
			}
			cfg.LLM.Current = runtimeconfig.CurrentConfig{Provider: providerName, Model: modelID}
			return cfg.LLM.Validate()
		}); err != nil {
			ctx.Writer(fmt.Sprintf("✘ 切换失败: %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ 已切换到 provider %s\n", providerName))
	case "set":
		if len(ctx.Args) != 2 {
			ctx.Writer("用法: /model set <key>=<value>\n")
			return nil
		}
		kv := strings.SplitN(ctx.Args[1], "=", 2)
		if len(kv) != 2 {
			ctx.Writer("格式错误，示例: /model set context_window=128k\n")
			return nil
		}
		if err := p.updateRuntimeConfig(func(cfg *runtimeconfig.Config) error {
			return setModelField(cfg, kv[0], kv[1])
		}); err != nil {
			ctx.Writer(fmt.Sprintf("✘ 更新失败: %v\n", err))
			return nil
		}
		ctx.Writer(fmt.Sprintf("✔ %s 已更新\n", kv[0]))
	case "help":
		ctx.Writer("用法: /model | /model list | /model use <provider> | /model set <key>=<value>\n")
		ctx.Writer("当前模型字段: model, context_window, thinking_request_mode, thinking_effort, max_tokens\n")
		ctx.Writer("Provider 字段: endpoint, api_key, auth_type\n")
		ctx.Writer("全局字段: global.compress_at, global.compact_keep, global.max_iterations, global.thinking_show\n")
	default:
		ctx.Writer("未知子命令，使用 /model help 查看用法\n")
	}
	return nil
}

func (p *AgentPlugin) configSnapshot() *runtimeconfig.Config {
	if p.hub != nil && p.hub.ConfigSnapshot != nil {
		return p.hub.ConfigSnapshot()
	}
	return p.cfg
}

func (p *AgentPlugin) updateRuntimeConfig(mutate func(*runtimeconfig.Config) error) error {
	if p.hub == nil || p.hub.UpdateConfig == nil {
		return fmt.Errorf("配置更新服务不可用")
	}
	_, err := p.hub.UpdateConfig(mutate)
	if err != nil {
		return fmt.Errorf("保存失败: %w", err)
	}
	return nil
}

func setModelField(cfg *runtimeconfig.Config, key, value string) error {
	if cfg == nil {
		return fmt.Errorf("runtime config is unavailable")
	}
	if strings.HasPrefix(key, "global.") {
		switch strings.TrimPrefix(key, "global.") {
		case "compress_at":
			parsed, err := runtimeconfig.ParseCompressAt(value)
			if err != nil {
				return err
			}
			cfg.LLM.CompressAt = parsed
		case "compact_keep":
			parsed, err := runtimeconfig.ParseCompactKeep(value)
			if err != nil {
				return err
			}
			cfg.LLM.CompactKeep = parsed
		case "max_iterations":
			parsed, err := runtimeconfig.ParseMaxIterations(value)
			if err != nil {
				return err
			}
			cfg.LLM.MaxIterations = parsed
		case "thinking_show":
			parsed, err := runtimeconfig.ParseThinkingShow(value)
			if err != nil {
				return err
			}
			cfg.LLM.Thinking.Show = parsed
		default:
			return fmt.Errorf("未知全局配置项: %s", key)
		}
		return cfg.LLM.Validate()
	}

	providerName := cfg.LLM.Current.Provider
	provider, ok := cfg.LLM.Providers[providerName]
	if !ok {
		return fmt.Errorf("当前 provider %q 不存在", providerName)
	}
	modelID := cfg.LLM.Current.Model
	modelConfig, ok := provider.Models[modelID]
	if !ok {
		return fmt.Errorf("当前 model %q 不存在", modelID)
	}
	switch key {
	case "endpoint":
		provider.Endpoint = value
	case "model":
		if _, exists := provider.Models[value]; !exists {
			return fmt.Errorf("provider %q 中不存在 model %q", providerName, value)
		}
		cfg.LLM.Current.Model = value
	case "api_key":
		provider.APIKey = value
	case "context_window":
		parsed, err := runtimeconfig.ParseContextWindow(value)
		if err != nil {
			return err
		}
		modelConfig.ContextWindow = parsed
	case "thinking_request_mode":
		parsed, err := runtimeconfig.ParseThinkingRequestMode(value)
		if err != nil {
			return err
		}
		modelConfig.Thinking.RequestMode = parsed
	case "thinking_effort":
		parsed, err := runtimeconfig.ParseThinkingEffort(value)
		if err != nil {
			return err
		}
		modelConfig.Thinking.Effort = parsed
	case "auth_type":
		provider.AuthType = runtimeconfig.AnthropicAuthType(value)
	case "max_tokens":
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return fmt.Errorf("无效 max_tokens: %s", value)
		}
		modelConfig.MaxTokens = parsed
	default:
		return fmt.Errorf("未知配置项: %s", key)
	}
	provider.Models[modelID] = modelConfig
	cfg.LLM.Providers[providerName] = provider
	return cfg.LLM.Validate()
}

func (p *AgentPlugin) showConfig(ctx *model.Context) {
	cfg := p.configSnapshot()
	if cfg == nil {
		ctx.Writer("✘ Provider 配置不可用\n")
		return
	}
	provider, modelConfig, err := cfg.LLM.ResolveCurrent()
	if err != nil {
		ctx.Writer(fmt.Sprintf("✘ Provider 配置错误: %v\n", err))
		return
	}
	keyDisplay := "(未设置)"
	if provider.APIKey != "" {
		keyDisplay = "***"
	}
	ctx.Writer(fmt.Sprintf("Provider:       %s (%s)\n", cfg.LLM.Current.Provider, provider.Type))
	ctx.Writer(fmt.Sprintf("Endpoint:       %s\n", appconfig.RedactEndpoint(provider.Endpoint)))
	ctx.Writer(fmt.Sprintf("Model:          %s\n", cfg.LLM.Current.Model))
	ctx.Writer(fmt.Sprintf("API Key:        %s\n", keyDisplay))
	ctx.Writer(fmt.Sprintf("Context Window: %d\n", modelConfig.ContextWindow))
	ctx.Writer(fmt.Sprintf("Compress At:    %v\n", cfg.LLM.CompressAt))
	ctx.Writer(fmt.Sprintf("Compact Keep:   %d\n", cfg.LLM.CompactKeep))
	ctx.Writer(fmt.Sprintf("Max Iterations: %d\n", cfg.LLM.MaxIterations))
	ctx.Writer(fmt.Sprintf("Thinking Show:  %t\n", cfg.LLM.Thinking.Show))
	if provider.Type == runtimeconfig.ProviderTypeOpenAI {
		ctx.Writer(fmt.Sprintf("Thinking Mode:  %s\n", modelConfig.Thinking.RequestMode))
		ctx.Writer(fmt.Sprintf("Thinking Effort: %s\n", modelConfig.Thinking.Effort))
	}
	ctx.Writer(fmt.Sprintf("Sandbox Mode:   %s\n", cfg.Sandbox.Mode))
}

func selectedContextWindow(cfg *runtimeconfig.Config) int {
	if cfg == nil {
		return 0
	}
	_, modelConfig, err := cfg.LLM.ResolveCurrent()
	if err != nil {
		return 0
	}
	return modelConfig.ContextWindow
}

// ---- /usage 命令 ----

func (p *AgentPlugin) handleUsage(ctx *model.Context) error {
	if isUnboundDraft(ctx.Ctx) {
		ctx.Writer("(no active session)\n")
		return nil
	}
	return p.withSession(ctx.Ctx, func(runCtx context.Context) error {
		runContext := withPluginContext(ctx, runCtx)
		// /usage 不执行工具（无嵌套 Eval 可换会话），闭包内一次性解析本回合会话
		// (binding 优先)。
		s := p.boundSessionIn(runCtx)
		if s == nil {
			runContext.Writer("(no active session)\n")
			return nil
		}
		calls, comps, total := s.UsageSnapshot()
		currentWindow := selectedContextWindow(p.configSnapshot())
		if len(calls) == 0 && len(comps) == 0 {
			runContext.Writer("(no agent calls yet — run /agent first)\n")
			return nil
		}

		if len(calls) > 0 {
			runContext.Writer(fmt.Sprintf("usage: %d model calls this session\n\n", len(calls)))
			for i, c := range calls {
				line := fmt.Sprintf("  #%-2d  in %-7s  out %-7s  (est %s)",
					i+1, runtimeagent.Humanize(c.PromptTokens), runtimeagent.Humanize(c.CompletionTokens), runtimeagent.Humanize(c.EstimateTokens))
				// 模型没返回 cache 字段时明细保持简洁，不挂一串 0。
				if c.PromptCacheHitTokens+c.PromptCacheMissTokens > 0 {
					line += fmt.Sprintf("  hit: %-7s miss: %-7s / %s",
						runtimeagent.Humanize(c.PromptCacheHitTokens), runtimeagent.Humanize(c.PromptCacheMissTokens), runtimeagent.Humanize(c.PromptCacheHitTokens+c.PromptCacheMissTokens))
				}
				runContext.Writer(line + "\n")
			}
			runContext.Writer("\n")
			totalLine := fmt.Sprintf("  total: in %s  out %s  total %s",
				runtimeagent.Humanize(total.PromptTokens), runtimeagent.Humanize(total.CompletionTokens), runtimeagent.Humanize(total.TotalTokens))
			if rate, ok := total.CacheHitRate(); ok {
				totalLine += fmt.Sprintf("  cache %.1f%% (%s hit / %s miss)",
					rate, runtimeagent.Humanize(total.PromptCacheHitTokens), runtimeagent.Humanize(total.PromptCacheMissTokens))
			}
			runContext.Writer(totalLine + "\n")

			// context usage uses "last prompt / window" — the final ReAct request already holds all history.
			if w := total.LastPromptContextWindow; w > 0 && total.LastPromptTokens > 0 {
				pct := float64(total.LastPromptTokens) / float64(w) * 100
				runContext.Writer(fmt.Sprintf("  context: %.2f%% (last in %s / window %s)\n",
					pct, runtimeagent.Humanize(total.LastPromptTokens), runtimeagent.Humanize(w)))
			}
		}

		// 压缩记录：压缩是循环外的模型调用，消耗和效果都该看得见。
		if len(comps) > 0 {
			var msgsIn, msgsOut, tokens int
			for _, c := range comps {
				msgsIn += c.BeforeMsgs
				msgsOut += c.AfterMsgs
				tokens += c.Tokens
			}
			runContext.Writer(fmt.Sprintf("  compact: %d time(s), %d msgs → %d msgs (summarize %s)\n",
				len(comps), msgsIn, msgsOut, runtimeagent.Humanize(tokens)))
		}

		// 当前历史占用：压缩后的直观体现，不必等下一次模型调用。
		conv := s.Conversation()
		if convLen := len(conv); convLen > 0 {
			convEst := core.EstimateTokens(conv)
			line := fmt.Sprintf("  history: %s est (%d msgs)", runtimeagent.Humanize(convEst), convLen)
			if w := currentWindow; w > 0 {
				line += fmt.Sprintf(", %.2f%% of window", float64(convEst)/float64(w)*100)
			}
			runContext.Writer(line + "\n")
		}
		return nil
	})
}

// ---- /compact 命令 ----

func (p *AgentPlugin) handleCompact(ctx *model.Context) error {
	return p.withSession(ctx.Ctx, func(runCtx context.Context) error {
		runContext := withPluginContext(ctx, runCtx)
		s := p.boundSessionIn(runCtx)
		if s == nil {
			runContext.Writer("(no active session)\n")
			return nil
		}
		// 只读执法收尾（「只读保留终态」）：写型维护命令与
		// prompt/run 提交同源拒 archived（store 持久事实，重启后依然拒）——
		// ACP 客户端归档一个 CLI 正在用的会话后，/compact 不再能写穿终态。
		// 取数用本命令既有的 currentStoreIn 解析链（同一 gate 临界区、同一会话）。
		if st := p.currentStoreIn(runCtx); st != nil && st.Archived() {
			return fmt.Errorf("agent: session %q is archived and read-only", st.SessionID())
		}
		if compactErr := s.Compact(runCtx, callbacksFromPlugin(runContext)); compactErr != nil {
			return compactErr
		}
		if p.memoryService != nil {
			runtime, err := p.sessionRuntimeIn(runCtx)
			if err != nil {
				return err
			}
			if err := p.queueServiceCheckpoint(runCtx, runtime.ID); err != nil {
				runContext.Writer(fmt.Sprintf("⚠ %v\n", err))
			}
		}
		return nil

	})
}

// ---- /skills 命令 ----

func (p *AgentPlugin) handleSkills(ctx *model.Context) error {
	resources := p.currentResources()
	if ctx != nil && ctx.Ctx != nil {
		if rt, err := p.sessionRuntimeIn(ctx.Ctx); err == nil && rt != nil {
			resources = p.resourcesForSession(rt.ID)
		}
	}
	if len(resources.skills) == 0 {
		ctx.Writer("(no skills loaded — drop SKILL.md files in ~/.config/goworker/skills/ or .goworker/skills/)\n")
		return nil
	}
	ctx.Writer(fmt.Sprintf("skills: %d loaded\n\n", len(resources.skills)))
	for _, s := range resources.skills {
		ctx.Writer(fmt.Sprintf("  - %s: %s\n", s.Name, s.Description))
	}
	return nil
}

// ---- /history 命令 ----

func isUnboundDraft(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	binding := agentcontrol.BindingFromCtx(ctx)
	return binding != nil && binding.Get() == ""
}

func (p *AgentPlugin) handleHistory(ctx *model.Context) error {
	if isUnboundDraft(ctx.Ctx) {
		ctx.Writer("(no conversation history yet — run /agent first)\n")
		return nil
	}
	return p.withSession(ctx.Ctx, func(runCtx context.Context) error {
		runContext := withPluginContext(ctx, runCtx)
		var conv []core.Message
		if s := p.boundSessionIn(runCtx); s != nil {
			conv = s.Conversation()
		}
		if len(conv) == 0 {
			runContext.Writer("(no conversation history yet — run /agent first)\n")
			return nil
		}

		runContext.Writer(fmt.Sprintf("history: %d messages\n\n", len(conv)))
		for i, m := range conv {
			runContext.Writer(fmt.Sprintf("  #%-2d [%-9s] %s\n", i+1, m.Role, runtimeagent.DescribeMessage(m)))
		}
		return nil
	})
}

// ---- /rules 命令 ----

// handleRules 只读展示当前生效的指令快照 —— 与注入 system prompt 的内容一致，
// 方便核对"agent 到底被灌了什么规矩"。
func (p *AgentPlugin) handleRules(ctx *model.Context) error {
	resources := p.currentResources()
	if ctx != nil && ctx.Ctx != nil {
		if rt, err := p.sessionRuntimeIn(ctx.Ctx); err == nil && rt != nil {
			resources = p.resourcesForSession(rt.ID)
		}
	}
	var instructions *memory.InstructionSet
	if resources != nil {
		instructions = resources.instruction
	}
	if instructions == nil {
		ctx.Writer("declarative instructions disabled (memory.enabled=false or load failed)\n")
		return nil
	}
	snap := instructions.Snapshot()
	if snap == "" {
		ctx.Writer("(no active instructions — global AGENTS.md/USER.md go in ~/.config/goworker/, project AGENTS.md in the project root)\n")
		return nil
	}
	ctx.Writer(snap + "\n")
	return nil
}

// loadInstructions 构造声明式指令快照。失败降级为 nil（指令禁用，不阻塞）。
func (p *AgentPlugin) loadInstructions() *memory.InstructionSet {
	cwd, err := os.Getwd()
	if err != nil {
		cwd = "."
	}
	inst, err := memory.LoadInstructions(
		p.paths.ConfigDir,
		cwd,
		memory.Cap{
			UserMaxChars:   p.cfg.Memory.UserMaxChars,
			AgentsMaxChars: p.cfg.Memory.AgentsMaxChars,
		},
	)
	if err != nil {
		slog.Warn("instructions load failed, instructions disabled", "err", err)
		return nil
	}
	return inst
}
