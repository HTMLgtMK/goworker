// ACP worker 模式：把 ai-runtime Session 暴露成 ACP Agent（stdio）。
// `goworker acp` 启动后，任意 ACP Client（包括本项目的 dispatcher，或 Zed 等
// 编辑器）都能把 ZCode 当作 worker 驱动：session/prompt 的文本即 agent 输入，
// token 流经 session/update 回传。
package acpworker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	dispatch "github.com/tinguo/goworker/ai-dispatch"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// ACPWorkerDeps 是 worker 模式的最小装配输入。
type ACPWorkerDeps struct {
	Config   *runtimeconfig.Config
	AuditDir string // sandbox 审计目录（可空）
	// Nil disables persistent Allow always for worker sessions.
	SecurityStoreForSession func(sessionID string) runtimeagent.SecurityStateStore
	// NewProvider and NewReviewer override the default factories when the host needs
	// to supply worker-local provider implementations.
	NewProvider func(*runtimeconfig.Config) (core.Provider, error)
	NewReviewer func(*runtimeconfig.Config) (middlewares.AutoReviewer, error)
}

// acpWorker 实现 dispatch.TaskHandler：一个 ACP session 对应一个 Session 会话。
type acpWorker struct {
	deps ACPWorkerDeps

	mu              sync.Mutex
	runMu           sync.Mutex // serializes Session.Run calls
	sessions        map[string]*runtimeagent.Session
	caller          DeviceCaller           // client-ward 调用通道（dispatch.Server），nil = 未知
	deviceTools     []DeviceToolDescriptor // 探测到的客户端设备工具（连接级，一次探测全会话复用）
	reviewerLimiter *reviewer.Limiter
}

// ServeACPWorker 在给定连接上服务 ACP worker 协议，返回 Server 便于测试与关闭。
func ServeACPWorker(rwc io.ReadWriteCloser, deps ACPWorkerDeps) *dispatch.Server {
	return dispatch.ServeConn(rwc, &acpWorker{deps: deps, sessions: map[string]*runtimeagent.Session{}})
}

// SetSessionServer 实现 SessionServerAware：捕获 client-ward 调用通道并探测
// 设备工具清单（一次探测，连接内所有会话复用；失败按无能力处理，不阻塞会话建立）。
func (w *acpWorker) SetSessionServer(sessionID, cwd string, server *dispatch.Server) {
	w.mu.Lock()
	w.caller = server
	w.mu.Unlock()
	if descs := probeDeviceTools(server); len(descs) > 0 {
		w.mu.Lock()
		w.deviceTools = descs
		w.mu.Unlock()
	}
	w.setSession(sessionID, cwd)
}

// SetSession 建 Session（无 Server 引用的调用路径：设备工具不可用，仅 DefaultTools）。
func (w *acpWorker) SetSession(sessionID, cwd string) {
	w.setSession(sessionID, cwd)
}

// setSession creates a session using the cwd supplied by the trusted orchestrator.
// The cwd becomes the sandbox work directory for commands and relative file access.
// It is not checked against AllowedWorkDir: dispatch worktrees may be outside that
// prefix, and the caller is within the worker's trust boundary.
func (w *acpWorker) setSession(sessionID, cwd string) {
	var securityStore runtimeagent.SecurityStateStore
	if w.deps.SecurityStoreForSession != nil {
		securityStore = w.deps.SecurityStoreForSession(sessionID)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	collectTools := func(cfg *sandbox.Config, options runtimeagent.ToolCollectionOptions) []core.Tool {
		if options.DisableDefaultTools {
			return nil
		}
		return runtimeagent.DefaultTools(cfg, options.HostTools)
	}
	if w.caller != nil && len(w.deviceTools) > 0 {
		// Session IDs are minted by the dispatch adapter, then used as the worker
		// runtime ID. Bind the relay to that trusted ID; arbitrary tool contexts
		// and calls from another session remain fail-closed.
		relayed := RelayDeviceToolsForSession(w.caller, w.deviceTools, sessionID)
		collectTools = func(cfg *sandbox.Config, options runtimeagent.ToolCollectionOptions) []core.Tool {
			tools := make([]core.Tool, 0, len(relayed)+3)
			if !options.DisableDefaultTools {
				tools = append(tools, runtimeagent.DefaultTools(cfg, options.HostTools)...)
			}
			return append(tools, relayed...)
		}
	}

	if w.reviewerLimiter == nil {
		limit := runtimeconfig.ReviewerConfig{}.EffectiveLimits().MaxConcurrent
		if w.deps.Config != nil {
			limit = w.deps.Config.Reviewer.EffectiveLimits().MaxConcurrent
		}
		w.reviewerLimiter = reviewer.NewLimiter(limit)
	}
	initialMode := session.ApprovalModeManual
	if w.deps.Config != nil && w.deps.Config.Session.ValidateDefaultApprovalMode() == nil {
		switch mode := session.ApprovalMode(w.deps.Config.Session.DefaultApprovalMode); mode {
		case session.ApprovalModeAuto, session.ApprovalModeAcceptEdits:
			initialMode = mode
		}
	}
	newProvider := w.deps.NewProvider
	if newProvider == nil {
		newProvider = ProviderFactory(acpHTTPClient())
	}
	newReviewer := w.deps.NewReviewer
	if newReviewer == nil {
		newReviewer = workerReviewerFactory(acpHTTPClient(), w.reviewerLimiter)
	}
	w.sessions[sessionID] = runtimeagent.NewSession(runtimeagent.SessionDeps{
		InitialApprovalMode: initialMode,
		Config:              w.deps.Config,
		AuditDir:            w.deps.AuditDir,
		CWD:                 cwd,
		Memory:              nil,
		CollectTools:        collectTools,
		NewProvider:         newProvider,
		NewReviewer:         newReviewer,
		Store:               nil, // worker 会话由调用方管理生命周期，本地不持久化
		SecurityStore:       securityStore,
	})
}

// workerReviewerFactory keeps a shared limit even when a timed-out provider is still running.
func workerReviewerFactory(client *http.Client, limiter *reviewer.Limiter) func(*runtimeconfig.Config) (middlewares.AutoReviewer, error) {
	providerFactory := ReviewerProviderFactory(client)
	return func(cfg *runtimeconfig.Config) (middlewares.AutoReviewer, error) {
		provider, err := providerFactory(cfg)
		if err != nil {
			return nil, err
		}
		limits := cfg.Reviewer.EffectiveLimits()
		return reviewer.NewWithLimiter(reviewer.Config{
			Timeout:        time.Duration(limits.TimeoutSeconds) * time.Second,
			MaxInputBytes:  limits.MaxInputBytes,
			MaxOutputBytes: limits.MaxOutputBytes,
			MaxConcurrent:  limits.MaxConcurrent,
		}, provider, limiter)
	}
}

// Run 执行一回合：session/prompt 文本进 Session.Run，token 流映射为 session/update。
func (w *acpWorker) Run(ctx context.Context, sessionID, prompt string, rep dispatch.Reporter) (string, error) {
	w.mu.Lock()
	session, ok := w.sessions[sessionID]
	w.mu.Unlock()
	if !ok {
		return "", statusError(fmt.Sprintf("unknown session %q (call session/new first)", sessionID))
	}

	w.runMu.Lock()
	defer w.runMu.Unlock()
	cb := runtimeagent.RunCallbacks{
		Write: func(text string) {
			rep.MessageChunk(sessionID, text)
		},
		EmitToken: func(token core.Token) {
			rep.Update(sessionID, TokenToUpdate(token))
		},
		// HITL 经 ACP 授权请求回传提交方（dispatcher 侧按 worker 的 on_permission
		// 策略决定是自动放行还是转给订阅者）。决策失败一律拒绝，见 DecideViaACP。
		Decide: model.DecideViaACP(ctx, rep, sessionID),
	}
	// Use the manager's admission path to issue a trusted identity and security snapshot.
	// This worker has always serialized runs; a short-lived manager preserves that
	// lifecycle while keeping request cancellation tied to the ACP prompt.
	manager := runtimeagent.NewSessionManager()
	defer manager.Close()
	if err := manager.Register(runtimeagent.NewSessionRuntime(sessionID, session)); err != nil {
		return "", fmt.Errorf("register worker session: %w", err)
	}
	handle, err := manager.StartRun(sessionID, runtimeagent.RunRequest{Input: prompt}, cb)
	if err != nil {
		return "", fmt.Errorf("start worker run: %w", err)
	}
	if _, err := handle.Wait(ctx); err != nil {
		_ = manager.CancelRun(sessionID, handle.RunID)
		return "", err
	}
	return protocol.StopEndTurn, nil
}

// TokenToUpdate 把结构化 runtime token 映射为 ACP session/update 的唯一映射：
// stdio worker（acpWorker）与主会话 ACP 前端（core/service/acp 的 FrontendHandler）
// 两处共用，保证两条 ACP 入口的工具生命周期/思考/正文渲染一致。
func TokenToUpdate(token core.Token) protocol.SessionUpdateBody {
	switch token.Type {
	case core.TokenTypeThinking:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentThoughtChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	case core.TokenTypeToolCall:
		raw, ok := ToolCallRaw(token.ToolCall)
		if !ok {
			return protocol.SessionUpdateBody{}
		}
		return protocol.SessionUpdateBody{Raw: raw}
	case core.TokenTypeToolResult:
		raw, ok := ToolUpdateRaw(token.ToolCallID, token.Content)
		if !ok {
			return protocol.SessionUpdateBody{}
		}
		return protocol.SessionUpdateBody{Raw: raw}
	default:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentMessageChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	}
}

// acpToolCall 是 tool_call 的透传载荷。title 只放工具名，参数走 rawInput；
// 合法 JSON 对象原样内嵌，客户端按对象读取。
type acpToolCall struct {
	SessionUpdate string `json:"sessionUpdate"`
	ToolCallID    string `json:"toolCallId"`
	Title         string `json:"title,omitempty"`
	Status        string `json:"status,omitempty"`
	RawInput      any    `json:"rawInput,omitempty"`
}

// acpToolCallUpdate 是 tool_call_update 的透传载荷。输出走 rawOutput；title
// 不填，客户端更新已有调用时保留 tool_call 里的工具名。
type acpToolCallUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	ToolCallID    string `json:"toolCallId"`
	Status        string `json:"status,omitempty"`
	RawOutput     string `json:"rawOutput,omitempty"`
}

// ToolCallRaw 构造 tool_call 的 Raw 载荷。live（TokenToUpdate）与历史重放
// （plugins/agent）共用这一份，避免两条路径的字段语义漂移。
func ToolCallRaw(tc core.ToolCall) (json.RawMessage, bool) {
	data, err := json.Marshal(acpToolCall{
		SessionUpdate: protocol.UpdateToolCall,
		ToolCallID:    tc.ID,
		Title:         tc.Function.Name,
		Status:        "in_progress",
		RawInput:      rawInputValue(tc.Function.Arguments),
	})
	if err != nil {
		return nil, false
	}
	return data, true
}

// ToolUpdateRaw 构造 tool_call_update 的 Raw 载荷（status=completed，输出文本
// 走 rawOutput）。与 ToolCallRaw 同理，live 与历史重放共用。
func ToolUpdateRaw(toolCallID, output string) (json.RawMessage, bool) {
	data, err := json.Marshal(acpToolCallUpdate{
		SessionUpdate: protocol.UpdateToolCallUpdate,
		ToolCallID:    toolCallID,
		Status:        "completed",
		RawOutput:     output,
	})
	if err != nil {
		return nil, false
	}
	return data, true
}

// rawInputValue 把调用参数包装成客户端友好的形状：合法 JSON 对象内嵌为对象，
// 其余退化为字符串；空串省略字段。
func rawInputValue(args string) any {
	args = strings.TrimSpace(args)
	if args == "" {
		return nil
	}
	if json.Valid([]byte(args)) && strings.HasPrefix(args, "{") {
		return json.RawMessage(args)
	}
	return args
}

// statusError 生成 -32000 RPC 错误（protocol.Conn 会识别 *RPCError）。
func statusError(message string) error {
	return &protocol.RPCError{Code: -32000, Message: message}
}

// acpHTTPClient worker 模式的 LLM 客户端：与 agent 插件同为 2min 总超时。
func acpHTTPClient() *http.Client {
	return &http.Client{Timeout: 2 * time.Minute}
}

// stdioConn 把进程 stdin/stdout 拼成 ACP 传输通道；Close 不关进程标准流。
type stdioConn struct{}

func (stdioConn) Read(b []byte) (int, error)  { return os.Stdin.Read(b) }
func (stdioConn) Write(b []byte) (int, error) { return os.Stdout.Write(b) }
func (stdioConn) Close() error                { return nil }

// Stdio 返回 worker 模式的标准传输通道。
func Stdio() io.ReadWriteCloser { return stdioConn{} }
