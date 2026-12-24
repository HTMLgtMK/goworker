package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
)

func (a *Agent) prepareIteration(ctx context.Context, iter int, messages []core.Message, input core.AgentInput, inputMsgID string) core.PreparedModelInput {
	ctx, finish := core.BeginLifecycle(ctx, a.middlewares, core.LifecycleEvent{Phase: core.LifecycleModelInput, Iteration: iter})
	result := core.LifecycleResult{Outcome: core.OutcomeError}
	defer func() { finish(result) }()
	ev := &core.BeforeModelEvent{Ctx: ctx, Iteration: iter, History: messages, Input: input.Snapshot(), InputMsgID: inputMsgID}
	a.fireMiddlewareEvent(ev)
	prepared := a.prepareModelInput(ev)
	result.Err = ctx.Err()
	result.Outcome = core.OutcomeFromError(result.Err)
	return prepared
}

// executeToolCall owns the complete logical tool lifecycle, including rejected
// or malformed calls. Existing policy hooks still run only for a valid entry
// and arguments; AfterTool is still emitted only after an actual execution.
func (a *Agent) executeToolCall(ctx context.Context, iter int, messages []core.Message, tc core.ToolCall, ch chan<- core.Token) (result string) {
	entry, known := a.toolSet.Lookup(tc.Function.Name)
	event := core.LifecycleEvent{Phase: core.LifecycleToolCall, Iteration: iter, Tool: tc, ToolKnown: known, ToolHost: known && entry.IsHost()}
	ctx, finish := core.BeginLifecycle(ctx, a.middlewares, event)
	status := core.LifecycleResult{Outcome: core.OutcomeInvalid}
	defer func() { status.Result = result; finish(status) }()
	switch {
	case tc.Type != "function":
		return fmt.Sprintf("unsupported tool call type: %s", tc.Type)
	case !known:
		return fmt.Sprintf("unknown tool: %s", tc.Function.Name)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(tc.Function.Arguments), &args); err != nil {
		status.Err = err
		return fmt.Sprintf("invalid args: %v", err)
	}
	tool := entry.Definition()
	ev, approved := a.approveToolCall(ctx, event, messages, tc, &tool, entry, args, ch)
	if !approved {
		status = core.LifecycleResult{Outcome: core.OutcomeDenied, Err: ctx.Err()}
		if status.Err != nil {
			status.Outcome = core.OutcomeFromError(status.Err)
		}
		return abortResult(ev.Abort, tc.ID)
	}
	args = ev.Args
	result, status = a.invokeToolCall(ctx, event, entry, args)
	a.fireMiddlewareEvent(&core.AfterToolEvent{Ctx: ctx, Iteration: iter, History: messages, Tool: &tc, Args: args, Result: result, Err: status.Err})
	return result
}

func (a *Agent) approveToolCall(ctx context.Context, event core.LifecycleEvent, messages []core.Message, tc core.ToolCall, tool *core.Tool, entry *core.ToolEntry, args map[string]any, ch chan<- core.Token) (*core.BeforeToolEvent, bool) {
	event.Phase = core.LifecycleToolApproval
	ctx, finish := core.BeginLifecycle(ctx, a.middlewares, event)
	status := core.LifecycleResult{Outcome: core.OutcomeError}
	defer func() { finish(status) }()
	ev := &core.BeforeToolEvent{Ctx: ctx, Iteration: event.Iteration, History: messages, Tool: &tc, ToolDef: tool, Entry: entry, Emit: tokenEmitter{ch: ch}, Args: args}
	a.fireMiddlewareEvent(ev)
	if ev.Abort != nil {
		status = core.LifecycleResult{Outcome: core.OutcomeDenied, Err: ctx.Err()}
		if status.Err != nil {
			status.Outcome = core.OutcomeFromError(status.Err)
		}
		return ev, false
	}
	status.Outcome = core.OutcomeSuccess
	return ev, true
}

func (a *Agent) invokeToolCall(ctx context.Context, event core.LifecycleEvent, entry *core.ToolEntry, args map[string]any) (result string, status core.LifecycleResult) {
	event.Phase = core.LifecycleToolExecute
	ctx, finish := core.BeginLifecycle(ctx, a.middlewares, event)
	status.Outcome = core.OutcomeError
	defer func() { status.Result = result; finish(status) }()
	ctx, toolStatus := core.WithToolOutcome(ctx)
	toolCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	result, status.Err = entry.Execute(toolCtx, args)
	status.Outcome = toolStatus.Outcome(status.Err)
	if err := toolCtx.Err(); err != nil {
		status.Outcome = core.OutcomeFromError(err)
	}
	if status.Err != nil {
		result = fmt.Sprintf("error: %v", status.Err)
	}
	return result, status
}
