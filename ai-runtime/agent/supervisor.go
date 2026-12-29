// RunSupervisor runs accepted jobs asynchronously, bounded by per-session gates,
// global run slots, and a pending queue. It acquires gate before run slots and
// releases them in reverse; manager/runtime locks never guard channel waits.
// Reservation and active cleanup are atomic and cover every exit.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	core "github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/session"
)

// RunHandle 是 StartRun 返回的后台运行句柄:调用方经它观察状态(State)与
// 等待终态(Wait),不触碰执行本身。SessionID/RunID 是运行的观察面
// (在其上加法扩展,不删字段);run 是包内记账指针,不导出。
type RunHandle struct {
	SessionID string
	RunID     string

	run *AgentRun
	// submitState 是接受时刻的状态快照(同步段内捕获,此后只读)——
	// SubmitState() 的取值来源;与 State() 的活快照语义区分。
	submitState RunState
}

// State 返回运行当前状态快照(queued/running/终态)。注意这是读取时刻的活
// 快照——execute goroutine 并发推进,fast provider 下读取时可能已是终态。
func (h RunHandle) State() RunState {
	return h.run.snapshot().State
}

// HasStarted distinguishes pre-execution rejection/cancellation from an Agent result.
func (h RunHandle) HasStarted() bool {
	h.run.mu.RLock()
	defer h.run.mu.RUnlock()
	return !h.run.startedAt.IsZero()
}

// SubmitState 返回**接受时刻**的状态(RunAccepted{State} 语义):
// 在 manager.StartRun 同步段内捕获(此时 run 恒为 RunQueued——transition 到
// running 发生在 execute ④),不接受后续推进,是确定性的提交响应值。查询
// 运行的当前进度应使用 State() 或 RunStatus,二者语义不同。
func (h RunHandle) SubmitState() RunState {
	return h.submitState
}

// Wait 阻塞至运行终态或 ctx 取消:终态时返回结果快照(done 关闭前 journal 终态
// 已落盘——finalizeRun 的次序不变量,等待者看到的结果即持久事实);ctx 取消时
// 返回 ctx.Err(),运行本身继续在后台执行(等待与运行生命周期解耦:断连的观察
// 者不影响后台 Run,见 TestRunSurvivesDisconnect)。
func (h RunHandle) Wait(ctx context.Context) (RunResult, error) {
	select {
	case <-h.run.done:
		return h.run.snapshot(), nil
	case <-ctx.Done():
		return RunResult{}, ctx.Err()
	}
}

// StartRun reserves the session and pending slot, binds events, durably records
// queued state when journaling is enabled, then launches execute. Failures roll back
// active/pending and return no handle. SubmitState is the acceptance snapshot;
// caller ctx does not control execution, and callback ownership transfers to execute.
func (m *SessionManager) StartRun(sessionID string, req RunRequest, cb RunCallbacks) (RunHandle, error) {
	// Freeze the complete input before asynchronous admission and validate
	// its current content projection, independent of its origin.
	req.Input = req.Input.Snapshot()
	inputText, err := req.Input.PlainText()
	if err != nil {
		return RunHandle{}, err
	}
	// Only externally displayed inputs need the validated projection in the
	// event stream; the managed Run still owns the typed AgentInput.
	if !req.PublishInputOnStart {
		inputText = ""
	}

	// Close and admission are ordered: after Close freezes admission, it can
	// wait for all accepted jobs, including those on displaced runtimes.
	m.mu.Lock()
	rt := m.runtimes[sessionID]
	if m.closed {
		m.mu.Unlock()
		return RunHandle{}, ErrManagerClosed
	}
	if rt == nil {
		m.mu.Unlock()
		return RunHandle{}, ErrSessionNotFound
	}
	m.managed.Add(1)
	m.mu.Unlock()
	accepted := false
	defer func() {
		if !accepted {
			m.managed.Done()
		}
	}()

	// Reserve global capacity before waiting for a session's durable admission.
	select {
	case m.pending <- struct{}{}:
	default:
		return RunHandle{}, ErrTooManyPending
	}
	defer func() {
		if !accepted {
			<-m.pending
		}
	}()
	rt.queueMu.Lock()
	defer rt.queueMu.Unlock()
	if m.contextOf().Err() != nil {
		return RunHandle{}, ErrManagerClosed
	}
	if len(rt.pending) >= m.maxSessionPending {
		return RunHandle{}, ErrTooManyPending
	}
	if !req.QueueDeadline.IsZero() && !time.Now().Before(req.QueueDeadline) {
		return RunHandle{}, ErrQueueExpired
	}
	run := newAgentRun(newRunID(), sessionID)
	sess, head, reject := rt.reserveRun(run)
	if reject != nil {
		return RunHandle{}, reject
	}
	rollback := func() {
		if head {
			rt.releaseRunReservation(run)
		}
	}

	if req.RequirePersistentJournal && sess.deps.RunJournal == nil {
		rollback()
		return RunHandle{}, ErrRunJournalRequired
	}
	// Wire the optional session EventHub before the durable queued acceptance record.
	// Hub creation failure releases active/pending and aborts submission; it does not begin
	// a run or write journal state. Install the approval fallback before the callback tee.
	hub, err := rt.bindEvents(sessionID, sess.deps.RunEvents)
	if err != nil {
		rollback() // ③ 预留的令牌原路归还(锁外,同 ② 的拒绝路径)
		return RunHandle{}, fmt.Errorf("agent: start run %s in session %s: %w", run.ID, sessionID, err)
	}

	// Persist queued before accepting or returning a handle. This is StartRun's strict
	// write: on failure, release active/pending and return ErrRunJournalWrite without
	// starting execution; other state writes remain best-effort.
	if err := appendRunState(sess, session.RunStateRecord{
		InputMetadata: &req.Input.Metadata,
		Kind:          "state",
		SessionID:     run.SessionID,
		RunID:         run.ID,
		State:         string(RunQueued),
		At:            time.Now(),
	}); err != nil {
		rollback() // ③ 预留的令牌原路归还(锁外,同 ②/⑥ 的拒绝路径)
		return RunHandle{}, fmt.Errorf("agent: start run %s in session %s: %w: %w",
			run.ID, sessionID, ErrRunJournalWrite, err)
	}

	// Derive runCtx from the host context and store cancel before returning, so queued
	// runs are cancellable immediately. Run context values are read-only here.
	runCtx := m.contextOf()
	for _, kv := range m.runCtxValues {
		runCtx = context.WithValue(runCtx, kv.Key, kv.Value)
	}
	// The identity is created after configurable values so only this manager-owned
	// context binding can identify the admitted runtime and its accepted Run.
	identity := RunIdentity{SessionID: run.SessionID, RunID: run.ID, InputMetadata: req.Input.Metadata, HostDefaultsDisabled: req.ToolOptions.DisableDefaultTools}
	runCtx = withManagedRunIdentity(runCtx, identity)
	runCtx, runHooks := sess.beginRunLifecycle(runCtx, RunLifecycleEvent{SessionID: run.SessionID, RunID: run.ID, Queued: true, ParentContext: req.LifecycleParent})
	req.LifecycleParent = nil
	runCtx, cancel := context.WithCancel(runCtx)
	run.mu.Lock()
	run.cancel = cancel
	run.mu.Unlock()

	item := &queuedRun{run: run, sess: sess, req: req, cb: cb, ctx: runCtx, cancel: cancel, inputText: inputText, hub: hub, hooks: runHooks}
	accepted = true
	if head {
		go m.drain(rt, item)
	} else {
		rt.pending = append(rt.pending, item)
		emitRunEvent(hub, run.ID, session.EventRunQueued, map[string]any{"state": string(RunQueued), "input_metadata": req.Input.Metadata})
		if !req.QueueDeadline.IsZero() {
			item.expiry = time.AfterFunc(time.Until(req.QueueDeadline), func() { m.expirePending(rt, run.ID) })
		}
	}
	return RunHandle{SessionID: sessionID, RunID: run.ID, run: run, submitState: RunQueued}, nil
}

// execute owns just the selected head. Pending followers hold neither gate nor
// global execution slot. Terminal journaling and event flushing precede release.
func (m *SessionManager) execute(rt *SessionRuntime, item *queuedRun) (res RunResult, next *queuedRun, hook func(string)) {
	run, req, runCtx, inputText, cb, hub, runHooks := item.run, item.req, item.ctx, item.inputText, item.cb, item.hub, item.hooks
	defer item.cancel()
	var releaseGate, endHistory func()
	var slot, started bool
	defer func() {
		res = normalizeRunResult(res)
		if !started {
			<-m.pending
		}
		if started {
			if res.State == RunFailed && res.Err != nil {
				emitRunEvent(hub, run.ID, session.EventRunError, map[string]any{"err": res.Err.Error()})
			}
			emitRunEvent(hub, run.ID, session.EventRunFinished, map[string]any{"state": string(res.State), "persisted": res.Persisted})
			if hub != nil {
				hub.EndRun()
			}
		} else {
			emitRunEvent(hub, run.ID, session.EventRunFinished, map[string]any{"state": string(res.State), "started": false, "persisted": false})
		}
		res = persistRunResult(item.sess, run, res, runHooks)
		// Handoff and head completion happen while the gate is still held: a
		// synchronous RecordRun acquiring the gate next must observe the
		// post-handoff active state, never this finished head.
		next, hook = m.handoffAfterRun(rt, run, res)
		if slot {
			<-m.runSlots
		}
		if endHistory != nil {
			endHistory()
		}
		if releaseGate != nil {
			releaseGate()
		}
	}()

	waitCtx := runCtx
	if !req.QueueDeadline.IsZero() {
		var stop context.CancelFunc
		waitCtx, stop = context.WithDeadline(runCtx, req.QueueDeadline)
		defer stop()
	}
	var err error
	releaseGate, err = rt.AcquireRun(waitCtx)
	if err != nil {
		res = queuedFailure(runCtx, req, err)
		return
	}
	endHistory = rt.beginHistoryBoundary(hub)
	select {
	case m.runSlots <- struct{}{}:
		slot = true
	case <-waitCtx.Done():
		res = queuedFailure(runCtx, req, waitCtx.Err())
		return
	}
	if err := waitCtx.Err(); err != nil {
		res = queuedFailure(runCtx, req, err)
		return
	}
	if rt.Retired() || rt.Session() != item.sess {
		res = RunResult{State: RunCancelled, Err: context.Canceled}
		return
	}
	if reason := rt.ReadOnlyReason(); reason != nil {
		res = RunResult{State: RunFailed, Err: reason}
		return
	}
	if _, err := rt.DeclaredCWD(); err != nil {
		res = RunResult{State: RunFailed, Err: err}
		return
	}
	if req.ValidateStart != nil {
		if err := req.ValidateStart(); err != nil {
			res = RunResult{State: RunFailed, Err: err}
			return
		}
	}
	securitySnapshot, err := rt.SecurityState()
	if err != nil {
		res = RunResult{State: RunFailed, Err: err}
		return
	}
	req.securitySnapshot = &securitySnapshot
	req.Config = item.sess.configSnapshot()
	if err := waitCtx.Err(); err != nil {
		res = queuedFailure(runCtx, req, err)
		return
	}
	if !req.QueueDeadline.IsZero() && !time.Now().Before(req.QueueDeadline) {
		res = RunResult{State: RunCancelled, Err: ErrQueueExpired}
		return
	}

	<-m.pending
	started = true
	if req.ExecutionTimeout > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(runCtx, req.ExecutionTimeout)
		defer cancel()
	}
	// Approval fallback is bound to the execution context (including timeout).
	if cb.Decide == nil {
		cb.Decide = m.approvals.decideFunc(runCtx, item.sess, run, run.SessionID, hub)
	}
	cb = teeRunCallbacks(cb, hub, run.ID)

	// Only the selected head owns the hub's implicit RunID.
	if hub != nil {
		hub.BeginRun(run.ID)
	}
	run.transition(RunRunning)
	runHooks.Started()
	startedEvent := map[string]any{"state": string(RunRunning), "input_metadata": req.Input.Metadata}
	if req.PublishInputOnStart {
		startedEvent["input"] = inputText
	}
	emitRunEvent(hub, run.ID, session.EventRunStarted, startedEvent)
	journalRunState(item.sess, session.RunStateRecord{Kind: "state", SessionID: run.SessionID, RunID: run.ID, State: string(RunRunning), At: time.Now()})

	// Wrap the per-run ToolSource to inject capability-wait observers into proxy tools.
	// This only applies to background runs; the source must be built fresh per run, since
	// repeated wrapping would stack stale observers.
	if req.ToolSource != nil {
		orig := req.ToolSource
		sess := rt.Session()
		onWait := func(waiting bool) {
			if waiting {
				run.transition(RunWaitingCapability)
				journalRunState(sess, session.RunStateRecord{
					Kind:      "state",
					SessionID: run.SessionID,
					RunID:     run.ID,
					State:     string(RunWaitingCapability),
					At:        time.Now(),
				})
				return
			}
			// 取消收敛守卫(P4 评审 issue4):等待因 ctx 取消退出时不再瞬时
			// 回迁 running——transition 前查 runCtx.Err()==nil,取消路径的
			// RunHandle.State() 轮询者不看到与事实不符的 running(finalizeRun
			// 随后归一 cancelled);重绑成功/等待超时出口(runCtx 未取消)照常
			// 回迁,onWait(true/false) 的调用配对不受影响(守卫只收迁移)。
			if runCtx.Err() == nil {
				run.transition(RunRunning)
			}
		}
		req.ToolSource = func(ctx context.Context) []core.Tool {
			tools := orig(ctx)
			for i := range tools {
				if tools[i].Metadata[capabilityWaitMetaKey] == "" || tools[i].Execute == nil {
					continue
				}
				inner := tools[i].Execute
				tools[i].Execute = func(toolCtx context.Context, args map[string]any) (string, error) {
					return inner(withCapabilityWaitObserver(toolCtx, onWait), args)
				}
			}
			return tools
		}
	}

	// ai-core may return completed after context cancellation, so runCtx is authoritative:
	// override canceled results to RunCancelled while preserving Err and Persisted.
	res, _ = item.sess.Run(runCtx, req, cb)
	if rerr := runCtx.Err(); rerr != nil {
		err := errors.Join(rerr, res.Err)
		res = RunResult{State: RunCancelled, Err: err, Persisted: res.Persisted}
	}

	return
}

// teeRunCallbacks maps token, middleware and approval callbacks into hub events, publishing
// before forwarding any original callback. Token/Publish collectors are supplied even when
// nil; Decide is wrapped only when configured (the approval fallback is installed earlier).
// Calls remain synchronous on execute's goroutine; hub locks do not cover callback waits.
func teeRunCallbacks(cb RunCallbacks, hub *EventHub, runID string) RunCallbacks {
	if hub == nil {
		return cb // RunEvents 未启用:原样透传,零开销路径
	}
	teed := cb
	// EmitToken:nil → 纯事件映射版(daemon 全 nil 提交形态);非 nil →
	// 包装(先发事件再转发原回调)。
	if cb.EmitToken != nil {
		inner := cb.EmitToken
		teed.EmitToken = func(tok core.Token) {
			teeToken(hub, runID, tok)
			inner(tok)
		}
	} else {
		teed.EmitToken = func(tok core.Token) {
			teeToken(hub, runID, tok)
		}
	}
	// Decide 面不变(见函数头):包装只在调用前后各发一条事件。
	if cb.Decide != nil {
		inner := cb.Decide
		teed.Decide = func(req *hitl.InterruptRequest) hitl.Decision {
			// requested 先于决策等待落盘:回放侧在等待期间就能看到「审批挂起」
			// 这一事实(resolved 由返回前的下一行补上)。inner 的阻塞在 hub 锁外
			// (见函数头并发论证)。
			teePublish(hub, runID, session.EventPermissionRequested, req)
			decision := inner(req)
			teePublish(hub, runID, session.EventPermissionResolved, decision)
			return decision
		}
	}
	// Publish:nil → 纯映射版;非 nil → 包装。映射规则见
	// teePublishCallbackEvent(usage/iteration → EventUsageProgress)。
	if cb.Publish != nil {
		inner := cb.Publish
		teed.Publish = func(event string, data any) {
			teePublishCallbackEvent(hub, runID, event, data)
			inner(event, data)
		}
	} else {
		teed.Publish = func(event string, data any) {
			teePublishCallbackEvent(hub, runID, event, data)
		}
	}
	return teed
}

// teePublishCallbackEvent maps usage, iteration and Auto decision callbacks to run events.
func teePublishCallbackEvent(hub *EventHub, runID, event string, data any) {
	switch event {
	case runtimeconfig.EventUsage, runtimeconfig.EventIteration:
		teePublish(hub, runID, session.EventUsageProgress, data)
	case session.EventAutoDecision:
		teePublish(hub, runID, session.EventAutoDecision, data)
	}
}

// teeToken publishes a token as a per-token event with the full token JSON payload:
// tool calls/results map to key events, text Done finalizes a message, thinking/text
// deltas map to their delta events, and runtime events are skipped (Decide handles HITL).
func teeToken(hub *EventHub, runID string, tok core.Token) {
	var typ string
	switch tok.Type {
	case core.TokenTypeToolCall:
		typ = session.EventToolCall
	case core.TokenTypeToolResult:
		typ = session.EventToolResult
	case core.TokenTypeText:
		if tok.Done {
			typ = session.EventAssistantMessageFinalized
		} else {
			typ = session.EventTextDelta
		}
	case core.TokenTypeThinking:
		// thinking token 在实际流中恒为增量(kernel 不发 Done thinking);
		// 若未来出现 Done thinking,仍按增量映射——payload 内的 Done 字段自明。
		typ = session.EventThinkingDelta
	default:
		return
	}
	teePublish(hub, runID, typ, tok)
}

// teePublish marshals and publishes an event. On marshal failure, key events retain their
// boundary with a null payload; deltas are skipped. Publish failures are logged, not fatal.
func teePublish(hub *EventHub, runID, typ string, v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		if !session.IsKeyEvent(typ) {
			return
		}
		payload = json.RawMessage("null")
	}
	if err := hub.Publish(IngressEvent{RunID: runID, Type: typ, Payload: payload}); err != nil {
		slog.Warn("agent: event tee publish failed", "err", err, "run", runID, "type", typ)
	}
}

// emitRunEvent publishes a durable-first run lifecycle key event; nil hubs are a no-op.
// Marshal/Publish failures are logged without changing Run finalization.
func emitRunEvent(hub *EventHub, runID, typ string, payload map[string]any) {
	if hub == nil {
		return
	}
	data, err := json.Marshal(payload)
	if err != nil {
		if !session.IsKeyEvent(typ) {
			return
		}
		data = json.RawMessage("null")
	}
	if err := hub.Publish(IngressEvent{RunID: runID, Type: typ, Payload: data}); err != nil {
		slog.Warn("agent: run lifecycle event publish failed", "err", err, "run", runID, "type", typ)
	}
}
