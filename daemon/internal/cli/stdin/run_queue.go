package stdin

import (
	"context"
	"errors"
	"fmt"
	"strings"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// 本文件是 TUI 侧对 Session FIFO 的前端视图。prompt 通过 model.PromptSubmitSource
// 走插件同一条 /agent 准入路径后立即返回；排队位置从已订阅 runtime 的
// PendingRuns 快照读取；输出和历史状态经会话事件流渲染，行编辑器保持可用。

type sessionRunCanceller interface {
	CancelRun(sessionID, connectionID, runID string) error
}

// ownedPrompt 是本前端提交且尚未收尾的一条 prompt。
type ownedPrompt struct {
	sessionID string
	runID     string
	prompt    string
	events    *sessionEventStream
}

func (f *StdinFrontend) capability() any {
	value, _ := f.engine.Capability(model.SessionSourceCapability)
	return value
}

func (f *StdinFrontend) promptSubmitter() model.PromptSubmitSource {
	source, _ := f.capability().(model.PromptSubmitSource)
	return source
}

func (f *StdinFrontend) runCanceller() sessionRunCanceller {
	source, _ := f.capability().(sessionRunCanceller)
	return source
}

// canSubmitPrompt 决定一条输入是否走非阻塞 prompt 路径:必须是给 agent 的 prompt
// (复用草稿会话的同一判定,含 /agent 别名),事件流可用,且宿主提供提交能力。
func (f *StdinFrontend) canSubmitPrompt(events *sessionEventStream, line string) bool {
	return events != nil && f.promptSubmitter() != nil && isDraftPrompt(line)
}

// promptText 取输入交给 prompt handler 的文本,与 handleAgent 的
// strings.Join(ctx.Args, " ") 对齐(空白归一)。只剥离已知的 /agent 命令及别名，
// 不能把任意以 / 开头的输入都当成命令前缀（否则 /tmp/foo 会被吃掉）。
func promptText(line string) string {
	fields := strings.Fields(line)
	if len(fields) > 0 && isAgentPromptCommand(fields[0]) {
		fields = fields[1:]
	}
	return strings.Join(fields, " ")
}

// pendingPosition 返回 runID 在会话排队 FIFO 中的位置(1 起)与等待总数。
// 队列状态属于 SessionRuntime，从当前订阅绑定的 runtime 直接读取。
func (f *StdinFrontend) pendingPosition(events *sessionEventStream, runID string) (position, waiting int, ok bool) {
	rt := events.currentRuntime()
	if rt == nil || runID == "" {
		return 0, 0, false
	}
	pending := rt.PendingRuns()
	for i, id := range pending {
		if id == runID {
			return i + 1, len(pending), true
		}
	}
	return 0, 0, false
}

// submitPrompt 同步完成准入后立即返回行编辑器。准入、校验和回调都由
// AgentPlugin.admitAgent 提供,和 /agent 命令完全同源。
func (f *StdinFrontend) submitPrompt(ctx *model.Context, line string, events *sessionEventStream) {
	submitter := f.promptSubmitter()
	sessionID := f.binding.Get()
	if submitter == nil || sessionID == "" {
		f.runWithCancel(ctx, line)
		return
	}
	text := promptText(line)
	entry := &ownedPrompt{sessionID: sessionID, prompt: text, events: events}

	// 切到别的会话后旧 run 不能再向新会话写输出或弹模态。
	baseWriter := ctx.Writer
	ctx.Writer = func(s string) {
		if f.binding.Get() != sessionID {
			return
		}
		if baseWriter != nil {
			baseWriter(s)
			return
		}
		f.Write(s)
	}
	ctx.Decide = func(req *hitl.InterruptRequest) hitl.Decision {
		if f.binding.Get() != sessionID {
			f.cancelOwned(entry)
			return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
		}
		if events != nil {
			events.waitLatest()
		}
		decision, canceled := f.decideModal(req)
		if canceled {
			f.cancelledByUser.Store(true)
			f.Write("\n  ⏹ cancelling...\n")
			f.cancelOwned(entry)
		}
		return decision
	}
	ctx.Publish = func(event string, data any) {
		f.uiMu.Lock()
		defer f.uiMu.Unlock()
		f.sb.Publish(event, data)
	}

	handle, err := submitter.SubmitPrompt(ctx, text)
	if err != nil {
		f.Write(fmt.Sprintf("error: %v\n", err))
		return
	}
	if f.recordOwnedRun(entry, handle.RunID) {
		f.beginOwnedPhase()
	}
	if position, waiting, queued := f.pendingPosition(events, handle.RunID); queued {
		if f.recordQueuedOwned(entry, handle.RunID) {
			f.Write(fmt.Sprintf("\n⏳ queued (%d/%d): %s\n", position, waiting, terminalText(text)))
		}
	}
	go f.awaitOwnedPrompt(entry, handle)
}

// awaitOwnedPrompt 观察一条已准入 prompt 的终态:负责 pre-start 失败的错误输出
// (事件流里未启动的终止事件不带错误文本)以及队列相位收尾。
func (f *StdinFrontend) awaitOwnedPrompt(entry *ownedPrompt, h runtimeagent.RunHandle) {
	res, err := h.Wait(context.Background())
	if err != nil {
		return
	}
	if !h.HasStarted() && res.State == runtimeagent.RunFailed && res.Err != nil {
		if f.binding.Get() == entry.sessionID {
			f.Write(fmt.Sprintf("error: %v\n", res.Err))
		}
	}
	f.settleOwnedEnd(h.RunID)
}

// ---- owned prompt 记账 ----

// recordOwnedRun 登记一条本前端提交的 prompt;返回 true 表示 owned 相位由空闲
// 转为活跃(调用方据此发布 PhaseBegin)。runID 在锁内写入,和 cancelOwned 的读同步。
func (f *StdinFrontend) recordOwnedRun(entry *ownedPrompt, runID string) bool {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	entry.runID = runID
	f.ownedRuns = append(f.ownedRuns, entry)
	if f.ownedPhase {
		return false
	}
	f.ownedPhase = true
	return true
}

// settleOwnedRun 摘除 runID 对应的 owned prompt;返回 true 表示这是最后一条
// 仍在途的 owned prompt(调用方负责发布 PhaseEnd)。
func (f *StdinFrontend) settleOwnedRun(runID string) bool {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	for i := len(f.ownedRuns) - 1; i >= 0; i-- {
		if f.ownedRuns[i].runID == runID {
			f.ownedRuns = append(f.ownedRuns[:i], f.ownedRuns[i+1:]...)
			break
		}
	}
	delete(f.queuedOwned, runID)
	if len(f.ownedRuns) > 0 || !f.ownedPhase {
		return false
	}
	f.ownedPhase = false
	return true
}

// settleOwnedEnd 在终端锁外用 settleOwned 的结果收尾相位，不触碰共享 stream。
func (f *StdinFrontend) settleOwnedEnd(runID string) {
	if f.settleOwnedRun(runID) {
		f.endOwnedPhase()
	}
}

func (f *StdinFrontend) beginOwnedPhase() {
	f.withTerminal(func() {
		f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseBegin})
	})
}

func (f *StdinFrontend) endOwnedPhase() {
	f.withTerminal(func() {
		f.sb.Publish(runtimeconfig.EventPhase, runtimeconfig.PhaseEvent{Kind: runtimeconfig.PhaseEnd})
	})
}

func (f *StdinFrontend) lastOwnedRun() (ownedPrompt, bool) {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	if len(f.ownedRuns) == 0 {
		return ownedPrompt{}, false
	}
	last := f.ownedRuns[len(f.ownedRuns)-1]
	if last == nil {
		return ownedPrompt{}, false
	}
	return *last, true
}

// recordQueuedOwned 记录一条已确认在排队 FIFO 中的本前端 prompt,用于在
// run.started 事件里渲染「轮到它了」的提示。entry 已被取消/结算时返回 false。
func (f *StdinFrontend) recordQueuedOwned(entry *ownedPrompt, runID string) bool {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	owned := false
	for _, e := range f.ownedRuns {
		if e.runID == runID {
			owned = true
			break
		}
	}
	if !owned {
		return false
	}
	if f.queuedOwned == nil {
		f.queuedOwned = make(map[string]string)
	}
	f.queuedOwned[runID] = entry.prompt
	return true
}

// leaveQueuedOwned 移除排队记录并返回其 prompt 文本;ok 表示该 run 确实排在
// 本前端的 FIFO 中(此时事件流应显示它开始执行)。
func (f *StdinFrontend) leaveQueuedOwned(runID string) (prompt string, ok bool) {
	f.runMu.Lock()
	defer f.runMu.Unlock()
	prompt, ok = f.queuedOwned[runID]
	if ok {
		delete(f.queuedOwned, runID)
	}
	return prompt, ok
}

// resetRunQueue 丢弃当前会话的队列视图(切换会话后旧 run 的后续事件不再由
// 本前端渲染)。owned 相位若活跃则收尾。
func (f *StdinFrontend) resetRunQueue() {
	f.runMu.Lock()
	hadPhase := f.ownedPhase
	f.ownedRuns = nil
	f.queuedOwned = nil
	f.ownedPhase = false
	f.runMu.Unlock()
	if hadPhase {
		f.endOwnedPhase()
	}
}

// ---- 取消 ----

// cancelLastOwnedRun 取消本前端最近提交且仍在途的 prompt:排队 follower 立即
// 摘除,执行中的 head 协作式取消;已终态(ErrRunNotFound)的旧条目跳过继续。
func (f *StdinFrontend) cancelLastOwnedRun() {
	canceller := f.runCanceller()
	if canceller == nil {
		return
	}
	for {
		run, ok := f.lastOwnedRun()
		if !ok {
			return
		}
		_, _, queued := f.pendingPosition(run.events, run.runID)
		err := canceller.CancelRun(run.sessionID, f.connectionID, run.runID)
		if errors.Is(err, runtimeagent.ErrRunNotFound) {
			f.leaveQueuedOwned(run.runID)
			f.settleOwnedEnd(run.runID)
			continue
		}
		if err != nil {
			f.Write(fmt.Sprintf("\n  cancel failed: %v\n", err))
			return
		}
		if queued {
			f.leaveQueuedOwned(run.runID)
			f.Write(fmt.Sprintf("\n  ⏹ cancelled queued prompt: %s\n", terminalText(run.prompt)))
		} else {
			f.Write("\n  ⏹ cancelling...\n")
		}
		f.settleOwnedEnd(run.runID)
		return
	}
}

// cancelOwned 取消一次模态审批被中止时对应的 prompt。
func (f *StdinFrontend) cancelOwned(entry *ownedPrompt) {
	canceller := f.runCanceller()
	if canceller == nil {
		return
	}
	f.runMu.Lock()
	runID := entry.runID
	f.runMu.Unlock()
	if runID != "" {
		_ = canceller.CancelRun(entry.sessionID, f.connectionID, runID)
		return
	}
	// Admission returned a handle before recordOwnedRun ran; the requesting run
	// must be the session's active head at this point (a queued follower cannot
	// request approval).
	if rt := entry.events.currentRuntime(); rt != nil {
		if active := rt.Active(); active != nil {
			_ = canceller.CancelRun(entry.sessionID, f.connectionID, active.ID)
			return
		}
	}
	if run, ok := f.lastOwnedRun(); ok && run.sessionID == entry.sessionID && run.runID != "" {
		_ = canceller.CancelRun(run.sessionID, f.connectionID, run.runID)
	}
}

// cancelOwnedPrompts 静默取消全部 owned prompt,用于退出前端或切换会话。
func (f *StdinFrontend) cancelOwnedPrompts() {
	f.runMu.Lock()
	hadPhase := f.ownedPhase
	f.runMu.Unlock()
	canceller := f.runCanceller()
	for {
		run, ok := f.lastOwnedRun()
		if !ok {
			break
		}
		if canceller != nil && run.runID != "" {
			_ = canceller.CancelRun(run.sessionID, f.connectionID, run.runID)
		}
		f.leaveQueuedOwned(run.runID)
		f.settleOwnedRun(run.runID)
	}
	if hadPhase {
		f.endOwnedPhase()
	}
}
