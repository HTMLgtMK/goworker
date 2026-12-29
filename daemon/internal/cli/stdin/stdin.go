package stdin

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rivo/uniseg"

	term "github.com/charmbracelet/x/term"

	"github.com/tinguo/goworker/ai-dispatch/task"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/cli/statusbar"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// Width 返回当前终端列数（atomic，SIGWINCH 与渲染并发访问安全）。
func (f *StdinFrontend) Width() int { return int(f.termWidth.Load()) }

// rawNL 在 raw mode 下 \n 不会自动回车到行首，需要补 \r
const (
	rawNL         = "\r\n"
	thinkingColor = "\033[38;5;244m"
	ansiReset     = "\033[0m"
)

// StdinFrontend 是一个基于标准输入/输出的用户界面。
//
// 字节从 os.Stdin 由 dispatchStdin goroutine 读取，经 KeyDecoder 解码为按键事件，
// 再按 consumer stack 责任链路由：栈顶消费者优先，第一个消费的节点终止。
// keyWatcher 常驻栈底，取消键穿透所有行消费者后由它统一处理。
type StdinFrontend struct {
	engine *engine.Engine
	editor *LineEditor
	// binding scopes every command from this CLI frontend to its selected session.
	binding      *agentcontrol.SessionBinding
	connectionID string
	// 终端列数，用于 markdown 渲染的 word wrap 和 HR 宽度。
	// SIGWINCH goroutine 写、token 消费 goroutine 读，必须 atomic。
	termWidth atomic.Int32

	stack         *ConsumerStack
	decoder       *KeyDecoder
	keyWatcher    *keyWatcher   // 常驻栈底，处理取消键
	hitlConsumer  *HITLConsumer // HITL 会话消费者（decide 时压栈）
	cancelCh      chan struct{} // keyWatcher → LineEditor.ReadLine 的取消信号
	modalCancelCh chan struct{} // keyWatcher → HITLConsumer.readLine 的取消信号

	agentCtx    context.Context
	agentCancel context.CancelFunc

	cancelledByUser atomic.Bool // 用户按了 Esc/Ctrl+C
	modalActive     atomic.Bool // 模态审批已接管输入（覆盖 beginModal 到 readLine 的窗口）

	uiMu          sync.Mutex // serializes stream state, terminal output and line editing
	events        *sessionEventStream
	liveSessionID string // resumed selections replay history, then attach at its cursor
	sb            *statusbar.Bar
	stream        *streamRenderer // 流式 token 增量渲染器

	// runMu guards the TUI view of this frontend's queued prompts (see run_queue.go).
	runMu       sync.Mutex
	ownedRuns   []*ownedPrompt
	queuedOwned map[string]string
	ownedPhase  bool
}

func NewStdinFrontend(engine *engine.Engine, config *config.StdinConfig) *StdinFrontend {
	if config.Theme != "" {
		SetTheme(config.Theme)
	}

	sb := statusbar.New()
	sb.Use(NewProgressAddon(), NewIterationAddon(), NewUsageAddon(), NewTaskAddon())

	// dispatcher 事件桥接：dispatcher 任务跑在后台 goroutine（无命令 Context），
	// 不能走 /agent 的 ctx.Publish 注入链，改经 Engine 事件总线常驻转发。
	// Bar 未运行时事件积压在 addon channel（满则丢），不阻塞 dispatcher。
	engine.AddEventListener(func(event model.Event) {
		switch model.EventType(event.Type) {
		case model.EventType(task.EventTaskStatus), model.EventType(task.EventTaskProgress):
			sb.Publish(string(event.Type), event.Payload)
		}
	})

	f := &StdinFrontend{
		engine:        engine,
		binding:       &agentcontrol.SessionBinding{},
		sb:            sb,
		stack:         NewConsumerStack(),
		stream:        newStreamRenderer(nil),
		cancelCh:      make(chan struct{}, 1),
		modalCancelCh: make(chan struct{}, 1),
	}
	f.connectionID = fmt.Sprintf("stdin-%p", f)
	f.stream.bind(f)
	return f
}

// dispatchStdin 是唯一的 os.Stdin 字节读取者，投递给 KeyDecoder 解码。
func (f *StdinFrontend) dispatchStdin() {
	var b [1]byte
	for {
		n, err := os.Stdin.Read(b[:])
		if err != nil || n == 0 {
			return
		}
		f.decoder.In() <- b[0]
	}
}

// isHITL 返回当前是否处于 HITL 会话中（栈顶为 HITL 消费者）。
// HITL 期间的输出独占一行，不重绘状态栏。
func (f *StdinFrontend) isHITL() bool {
	return f.hitlConsumer != nil && f.stack.Top() == f.hitlConsumer
}

// modalOwnsInput reports whether cancel keys belong to the modal approval,
// including the short window between beginModal and HITLConsumer becoming active.
func (f *StdinFrontend) modalOwnsInput() bool {
	return f.modalActive.Load() || f.isHITL()
}

func drainSignal(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case <-ch:
	default:
	}
}

// Write 实现 model.Context 的 Writer 回调。
// raw mode 下 \n 不回车，手动补 \r。先清掉已有的 \r 避免双倍。
// 如果有 status bar 在底部，先清再写最后重绘，确保新内容在状态栏上方。
func (f *StdinFrontend) Write(s string) {
	f.withTerminal(func() {
		f.stream.finish()
		f.writeRaw(s)
	})
}

// withTerminal owns the input region and stream cursor for one render operation.
func (f *StdinFrontend) withTerminal(fn func()) {
	f.uiMu.Lock()
	defer f.uiMu.Unlock()
	if f.editor != nil && !f.editor.paused.Load() {
		restore := f.editor.suspendInput()
		defer restore()
	}
	fn()
}

// writeRaw is used only while uiMu is held (or by the serial stream renderer).
func (f *StdinFrontend) writeRaw(s string) {
	content := strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", rawNL)
	// The editable line must be redrawn at column zero, below every output block.
	if f.editor != nil && f.editor.active.Load() && !f.editor.paused.Load() && content != "" && !strings.HasSuffix(content, rawNL) {
		content += rawNL
	}
	f.sb.WithLock(func() {
		if f.sb.Active() && !f.isHITL() {
			f.sb.Clear()
		}
		fmt.Fprint(f.stream.out, content)
		if f.sb.Active() && !f.isHITL() {
			fmt.Fprint(f.stream.errOut, rawNL)
			f.sb.Draw()
		}
	})
}

// handleToken 处理 WriteToken 回调：text/thinking 走流式增量渲染，
// tool 类 token 先定稿未完成的流式段落再按整块渲染。done 定稿全部。
func (f *StdinFrontend) handleToken(kind model.RenderKind, content string, done bool) {
	f.withTerminal(func() { f.renderToken(kind, content, done) })
}

func (f *StdinFrontend) renderToken(kind model.RenderKind, content string, done bool) {
	switch kind {
	case model.KindText, model.KindThinking:
		if content != "" {
			f.stream.append(kind, content)
		}
	case model.KindToolCall:
		f.stream.finish()
		f.writeToolCall(content)
	case model.KindToolResult:
		f.stream.finish()
		f.writeToolResult(content)
	}
	if done {
		f.stream.finish()
	}
}

// thinkingHeader 是 thinking 块的头行前缀，内容首行紧跟其后同行开始。
const thinkingHeader = "✻ Thinking"

// formatThinking 把 thinking 文本渲染成灰色弱化的定稿块（流式消息定稿复用）。
// 形态：内容首行紧跟 "✻ Thinking" 头行（空两格），续行悬挂对齐到锚点列，整体灰色。
func formatThinking(content string, width int) string {
	content = strings.TrimSpace(content)
	if content == "" {
		return ""
	}
	prefixCols := markerThinking.indent + uniseg.StringWidth(thinkingHeader) + 2 // "✻ Thinking  "
	// 先剥掉 glamour 的正文主题色再灰化，否则深色前景覆盖灰色，thinking 看起来和正文同色
	rendered := stripANSI(RenderMarkdown(content, renderWidth(width, prefixCols)))
	lines := normalizeRendered(rendered)
	if len(lines) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString(thinkingHeader + "  " + lines[0])
	pad := strings.Repeat(" ", markerThinking.indent)
	for _, l := range lines[1:] {
		b.WriteString("\n")
		if l != "" {
			// 空行不垫缩进，避免行尾幽灵空白
			b.WriteString(pad)
		}
		b.WriteString(l)
	}
	formatted := b.String()
	formatted = strings.ReplaceAll(formatted, ansiReset, ansiReset+thinkingColor)
	return thinkingColor + formatted + ansiReset
}

// writeToolCall 渲染工具调用 token。
// agent 层只发 name(args) 纯数据，marker（●）和空行分隔归前端。
func (f *StdinFrontend) writeToolCall(content string) {
	if content == "" {
		return
	}
	f.writeRaw("\n" + block(markerText, content) + "\n")
}

// writeToolResult 渲染工具结果 token。
// agent 层只输出纯数据，frontend 负责加 ⎿ 前缀、灰色和缩进。
func (f *StdinFrontend) writeToolResult(content string) {
	content = strings.TrimLeft(content, "\n")
	content = strings.TrimRight(content, "\n") // 去尾随换行，避免 block() 垫出幽灵空白行
	if content == "" {
		return
	}
	f.writeRaw("\n\033[38;5;244m" + block(markerTool, content) + "\033[0m\n")
}

// decide 执行一次 HITL 决策会话，实现 model.Context 的 Decide 契约。
// 将 HITLConsumer 压栈（栈顶，HITL 期间独占输入），会话结束弹出。
// 用户按 Esc/Ctrl+C 取消时，一并取消整个 agent 执行。
func (f *StdinFrontend) decide(req *hitl.InterruptRequest) hitl.Decision {
	decision, canceled := f.decideModal(req)
	if canceled {
		f.cancelledByUser.Store(true)
		if f.agentCancel != nil {
			f.agentCancel()
		}
	}
	return decision
}

// beginModal takes terminal/input ownership for one modal decision: finalize the
// active stream, hide and pause the line editor, and put HITLConsumer on top.
func (f *StdinFrontend) beginModal() {
	f.uiMu.Lock()
	defer f.uiMu.Unlock()
	drainSignal(f.modalCancelCh)
	f.modalActive.Store(true)
	f.stream.finish()
	if f.editor != nil {
		f.editor.hideForModal()
	}
	f.stack.Push(f.hitlConsumer)
}

// endModal releases modal input ownership and redraws the editable line.
func (f *StdinFrontend) endModal() {
	f.uiMu.Lock()
	defer f.uiMu.Unlock()
	f.stack.Pop()
	if f.editor != nil {
		f.editor.restoreAfterModal()
	}
	f.modalActive.Store(false)
	drainSignal(f.modalCancelCh)
}

// decideModal owns the terminal interaction for one modal decision and reports
// whether the user aborted it. The caller decides which run an abort cancels:
// synchronous commands use the command context; queued prompts cancel the run
// that requested the decision.
func (f *StdinFrontend) decideModal(req *hitl.InterruptRequest) (hitl.Decision, bool) {
	f.beginModal()
	defer func() {
		f.endModal()
		// 清掉 HITL 会话内已敲未消费的残留；活跃 editor 的输入属于用户下一条 prompt,
		// 不能被这里抢走。
		f.hitlConsumer.DrainInput()
		if f.editor != nil && !f.editor.IsActive() {
			f.editor.DrainInput()
		}
	}()

	// 清掉状态栏残留行并换行，给 HITL 提示独占一行，避免和状态栏抢位置
	f.withTerminal(func() {
		f.sb.WithLock(func() {
			if f.sb.Active() {
				f.sb.Clear()
			}
			fmt.Fprint(os.Stderr, rawNL)
		})
	})

	return f.hitlConsumer.Run(req)
}

// Run 启动主事件循环。
func (f *StdinFrontend) Run() error {
	editor, err := NewLineEditor(f.cancelCh)
	if err != nil {
		return fmt.Errorf("line editor: %w", err)
	}
	f.editor = editor
	editor.renderMu = &f.uiMu
	editor.beforeLeave = func() {
		// Committing the editable line would invalidate streamRenderer.rows.
		restore := editor.suspendInput()
		f.stream.finish()
		restore()
	}
	defer editor.Close()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		if err := f.finishSession(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "warning: session consolidation failed: %v\r\n", err)
		}
	}()
	// Any exit path (including editor errors) must release owned prompts before
	// session consolidation waits for the session gate.
	defer f.cancelOwnedPrompts()

	// 命令补全候选：Commands() 在运行期不变（全部 Init 时注册），启动时缓存一次
	commands := append([]model.Command(nil), f.engine.Commands()...)
	commands = append(commands, model.Command{Name: "/approval", Description: "List or resolve pending session approvals"})
	editor.SetCompleter(newCompleter(commands))

	f.hitlConsumer = NewHITLConsumer(f.modalCancelCh, f.Write)
	f.hitlConsumer.SetRawWriter(func(s string) {
		f.withTerminal(func() { fmt.Fprint(os.Stderr, s) })
	})
	f.keyWatcher = &keyWatcher{cancelCh: f.cancelCh, modalCancelCh: f.modalCancelCh}
	f.keyWatcher.isModal = f.modalOwnsInput
	f.keyWatcher.editorActive = func() bool { return f.editor != nil && f.editor.IsActive() }
	f.keyWatcher.editorHasInput = func() bool { return f.editor != nil && f.editor.HasInput() }
	f.keyWatcher.onIdleCancel = f.cancelLastOwnedRun
	f.decoder = NewKeyDecoder(func(ev KeyEvent) { f.stack.dispatch(ev) })

	f.stack.Push(f.keyWatcher) // keyWatcher 常驻栈底，取消键统一归它
	f.stack.Push(editor)       // 主输入行消费者

	// 获取终端宽度，失败则用 80 列作为兜底
	f.termWidth.Store(80)
	if w, _, err := term.GetSize(os.Stdin.Fd()); err == nil && w > 0 {
		f.termWidth.Store(int32(w))
	}

	// SIGWINCH 实时跟踪宽度：markdown wrap、流式擦除行数都依赖它，
	// 快照式的启动取值会在 resize 后全部错位
	winch := make(chan os.Signal, 1)
	signal.Notify(winch, syscall.SIGWINCH)
	defer signal.Stop(winch)
	go func() {
		for range winch {
			if w, _, err := term.GetSize(os.Stdin.Fd()); err == nil && w > 0 {
				f.termWidth.Store(int32(w))
			}
		}
	}()

	go f.dispatchStdin()

	// 常驻状态栏刷新循环：active 由 ProgressAddon 的事件驱动（begin 激活/end 停用），
	// 非活跃时空转。ctx 与前端同生命周期。
	sbCtx, sbCancel := context.WithCancel(context.Background())
	defer sbCancel()
	defer f.stopSessionEvents()
	go f.sb.Run(sbCtx, func() bool { return f.stack.Top() == f.hitlConsumer })

	for {
		line, canceled, err := editor.ReadLine()
		if err != nil {
			return err
		}

		// Esc 取消当前输入
		if canceled {
			// ReadLine has already committed the cancelled line.
			continue
		}

		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			continue
		case line == "/quit" || line == "/exit" || line == "/q":
			f.cancelOwnedPrompts()
			f.stopSessionEvents()
			f.Write("bye\n")
			return nil
		}

		if isDraftPrompt(line) && f.binding.Get() == "" {
			if err := f.createDraftSession(); err != nil {
				fmt.Fprintf(os.Stderr, "error: %v\r\n", err)
				f.editor.PreserveInput(line)
				continue
			}
		}

		if err := f.ensureSessionEvents(); err != nil {
			f.Write(fmt.Sprintf("error: %v\n", err))
			if isDraftPrompt(line) {
				f.editor.PreserveInput(line)
				continue
			}
		}
		// Approval decisions come only from a local user input, never through
		// Engine.Eval (which Agents can invoke as a tool).
		if f.handleApprovalCommand(line) {
			continue
		}
		commandCtx := agentcontrol.WithBinding(context.Background(), f.binding)
		commandCtx = agentcontrol.WithCLISecurityClientID(commandCtx, f.connectionID)
		// Capture the selected subscription for this command, rather than reading
		// mutable frontend binding from a delayed callback.
		events := f.events
		writer := func(s string) {
			if events != nil && f.binding.Get() == events.sessionID {
				if !events.waitLatest() && f.binding.Get() == events.sessionID {
					f.Write("[session event output delayed; use /history if needed]\n")
				}
			}
			f.Write(s)
		}
		decide := func(req *hitl.InterruptRequest) hitl.Decision {
			if events != nil {
				events.waitLatest()
			}
			return f.decide(req)
		}
		ctx := model.NewContext(commandCtx, writer, decide, nil)
		ctx.Paginate = f.paginate
		// No-persistence mode has no hub. The old callback is its only renderer.
		if events == nil {
			ctx.WriteToken = f.handleToken
		}

		// Prompts are admitted without waiting when the session event stream is
		// available, so the editor stays live and later prompts queue behind them.
		if f.canSubmitPrompt(events, line) {
			f.submitPrompt(ctx, line, events)
			continue
		}

		// 所有命令（含斜杠命令）统一走取消监听 + 状态栏事件驱动：
		// 长耗时命令（/compact /new 的固化与压缩）期间 Esc 可取消，
		// 状态栏 begin/end 由 runWithCancel 统一发布，命令内部发阶段事件
		f.runWithCancel(ctx, line)
	}
}

// keyWatcher 常驻责任链栈底，统一处理取消键（Esc/Ctrl+C）。
// 模态审批独占取消键；否则 editor 有输入时只清输入，空行时才取消 owned prompt；
// 同步命令运行（editor 不活跃）时仍走 cancelAgent。
type keyWatcher struct {
	cancelCh       chan<- struct{}        // 通知 LineEditor.ReadLine 放弃当前输入
	modalCancelCh  chan<- struct{}        // 通知 HITLConsumer.readLine 中止审批
	cancelAgent    atomic.Pointer[func()] // 取消同步命令的回调（nil 表示无命令在运行）
	isModal        func() bool
	editorActive   func() bool
	editorHasInput func() bool
	onIdleCancel   func()
}

// attach 挂载 agent 取消回调（runWithCancel 在 main goroutine 调用）。
func (k *keyWatcher) attach(fn func()) {
	k.cancelAgent.Store(&fn)
}

// detach 卸载取消回调（agent 结束后调用）。
func (k *keyWatcher) detach() {
	k.cancelAgent.Store(nil)
}

func (k *keyWatcher) signal(ch chan<- struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (k *keyWatcher) Consume(ev KeyEvent) bool {
	if ev.Type != KeyEsc && ev.Type != KeyCtrlC {
		return false
	}
	// 模态审批期间取消键只属于模态，不能打断底层 editor。
	if k.isModal != nil && k.isModal() {
		k.signal(k.modalCancelCh)
		return true
	}
	// 同步命令执行中（editor 不活跃）：沿用原有取消语义。
	if ca := k.cancelAgent.Load(); ca != nil {
		k.signal(k.cancelCh)
		(*ca)()
		return true
	}
	// 异步 prompt 运行/排队中，editor 仍然活跃：先清当前输入，空行才取消 prompt。
	if k.editorActive != nil && k.editorActive() {
		if k.editorHasInput != nil && k.editorHasInput() {
			k.signal(k.cancelCh)
			return true
		}
		if k.onIdleCancel != nil {
			k.onIdleCancel()
		}
		return true
	}
	k.signal(k.cancelCh)
	return true
}

// createDraftSession turns the CLI's empty draft into a bound session only when
// the submitted input actually targets the agent.
func (f *StdinFrontend) createDraftSession() error {
	value, ok := f.engine.Capability(model.SessionSourceCapability)
	if !ok {
		return fmt.Errorf("session creation is unavailable")
	}
	source, ok := value.(model.BoundSessionSource)
	if !ok {
		return fmt.Errorf("session creation is unavailable")
	}
	var (
		sessionID string
		err       error
	)
	if creator, ok := value.(model.DraftSessionCreator); ok {
		sessionID, err = creator.CreateBoundSessionFromDraft("", f.connectionID, f.binding.Draft())
	} else if f.binding.Draft().ApprovalMode != "" {
		return fmt.Errorf("session creation does not support draft approval mode")
	} else if creator, ok := value.(model.ConnectionBoundSessionCreator); ok {
		sessionID, err = creator.CreateBoundSessionForConnection("", f.connectionID)
	} else {
		sessionID, err = source.CreateBoundSession("")
		if err == nil {
			if binder, ok := value.(model.MultiSessionBinder); ok {
				binder.BindConnectionSessionReference(f.connectionID, sessionID)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}
	f.binding.Set(sessionID)
	return nil
}

func (f *StdinFrontend) finishSession(ctx context.Context) error {
	defer f.releaseSessionReference()
	id := f.binding.Get()
	if id == "" {
		return nil
	}
	value, ok := f.engine.Capability(model.SessionSourceCapability)
	if !ok {
		return fmt.Errorf("session capability unavailable for %q", id)
	}
	consolidator, ok := value.(model.SessionConsolidator)
	if !ok {
		return fmt.Errorf("session consolidation unavailable for %q", id)
	}
	return consolidator.ConsolidateSession(ctx, id)
}

func (f *StdinFrontend) releaseSessionReference() {
	if value, ok := f.engine.Capability(model.SessionSourceCapability); ok {
		if releaser, ok := value.(interface{ ReleaseConnection(string) }); ok {
			releaser.ReleaseConnection(f.connectionID)
		} else if binder, ok := value.(model.MultiSessionBinder); ok {
			binder.BindConnectionSessionReference(f.connectionID, "")
		}
	}
}

// runWithCancel starts one command with cancellation and phase reporting.
// 状态栏生命周期事件驱动：命令前发 PhaseBegin、结束后（含取消）发 PhaseEnd，
// 阶段文本由命令内部经 ctx.Publish 发布，ProgressAddon 订阅并驱动 Bar。
func (f *StdinFrontend) runWithCancel(ctx *model.Context, line string) {
	f.cancelledByUser.Store(false)
	parentCtx := ctx.Ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	f.agentCtx, f.agentCancel = context.WithCancel(parentCtx)

	// 注入事件总线：命令（Session.Compact / handleNew 等）经此发阶段事件
	ctx.Publish = func(event string, data any) {
		f.uiMu.Lock()
		defer f.uiMu.Unlock()
		f.sb.Publish(event, data)
	}
	f.withTerminal(func() {
		f.stream.finish()
		f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseBegin})
	})
	defer func() {
		if f.events != nil {
			f.events.waitLatest()
			if f.events.integrity != nil {
				f.reportReplayIntegrity(f.events, f.events.integrity())
			}
		}
		f.withTerminal(func() {
			f.stream.finish()
			f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseEnd})
		})
	}()

	// 包装取消回调：用户取消时置 cancelledByUser，避免 Eval 返回的取消错误被当异常打印
	cancel := f.agentCancel
	f.keyWatcher.attach(func() {
		f.cancelledByUser.Store(true)
		cancel()
		f.Write("\n  ⏹ cancelling...\n")
	})
	defer func() {
		f.keyWatcher.detach()
		f.agentCancel()
		f.agentCtx = nil
		f.agentCancel = nil
		f.editor.DrainInput()
	}()

	// 注入可取消的 context（handleAgent 会 WithTimeout 派生，取消沿链传播）
	ctx.Ctx = f.agentCtx
	boundSessionID := f.binding.Get()

	err := f.engine.Eval(ctx, line)
	next := f.binding.Get()
	fields := strings.Fields(line)
	// Re-selecting the current persisted session explicitly is also a recovery
	// operation: repaint durable history instead of relying on a damaged stream.
	replayCurrent := err == nil && next != "" && len(fields) == 2 && fields[0] == "/resume" && fields[1] == next
	if boundSessionID != next || replayCurrent {
		if boundSessionID != next {
			// Old-session prompts are cancelled on switch; this frontend no longer
			// renders their queue/output or opens their approval modals.
			f.cancelOwnedPrompts()
			f.resetRunQueue()
		}
		f.stopSessionEvents()
		f.liveSessionID = next
		if next != "" {
			f.Write(fmt.Sprintf("Resumed session %s. Loading conversation history...\n", terminalText(next)))
			// Attach immediately, including when the user is idle after /resume.
			if attachErr := f.ensureSessionEventsContext(ctx.Ctx); attachErr != nil {
				f.Write(fmt.Sprintf("error: %v\n", attachErr))
			}
		}
	}
	if boundSessionID != "" && f.binding.Get() == "" {
		f.releaseSessionReference()
	}

	if !f.cancelledByUser.Load() && err != nil {
		f.Write(fmt.Sprintf("error: %v\n", err))
	}
}
