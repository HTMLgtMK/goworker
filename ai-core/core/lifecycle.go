package core

import (
	"context"
	"log/slog"
	"sync"
)

// LifecyclePhase describes engine operations, not telemetry or storage concerns.
// The legacy BeforeTool/AfterTool policy hooks retain their original semantics.
type LifecyclePhase string

const (
	LifecycleModelInput   LifecyclePhase = "model_input"
	LifecycleToolCall     LifecyclePhase = "tool_call"
	LifecycleToolApproval LifecyclePhase = "tool_approval"
	LifecycleToolExecute  LifecyclePhase = "tool_execute"
)

// LifecycleEvent is a value snapshot of one operation. ToolKnown is false for
// unregistered tools. The lifecycle hook has no executor or mutable policy
// event; policy/argument changes belong to the legacy BeforeTool hook.
type LifecycleEvent struct {
	Phase     LifecyclePhase
	Iteration int
	Tool      ToolCall
	ToolKnown bool
	ToolHost  bool
}

type LifecycleResult struct {
	Outcome string
	Err     error
	Result  string // Tool result, when available; consumers choose what to retain.
}

// LifecycleMiddleware is a paired before/after hook. OnLifecycleStart may
// derive a child context for the operation, but must preserve its cancellation,
// deadline and values. The returned completion function runs exactly once
// (reverse registration order), even if the operation rejects or fails.
// A scope is local to the call, so nested/concurrent calls require no ID map.
// Existing policy/argument-mutating middleware continues to use BeforeTool.
type LifecycleMiddleware interface {
	Middleware
	OnLifecycleStart(context.Context, LifecycleEvent) (context.Context, func(LifecycleResult))
}

// BeginLifecycle dispatches optional hooks. A bad observational hook cannot
// bypass policy or prevent another hook from completing. Hooks are synchronous
// and must return promptly. No hooks means no allocation or context change.
func BeginLifecycle(ctx context.Context, mws []Middleware, event LifecycleEvent) (context.Context, func(LifecycleResult)) {
	var completions []func(LifecycleResult)
	for _, mw := range mws {
		if hook, ok := mw.(LifecycleMiddleware); ok {
			child, finish := startLifecycleHook(ctx, hook, event)
			if child != nil {
				ctx = WithLifecycleValues(ctx, child)
			}
			if finish != nil {
				completions = append(completions, finish)
			}
		}
	}
	if len(completions) == 0 {
		return ctx, noopLifecycleFinish
	}
	var once sync.Once
	return ctx, func(result LifecycleResult) {
		once.Do(func() {
			for i := len(completions) - 1; i >= 0; i-- {
				finishLifecycleHook(completions[i], result)
			}
		})
	}
}

func noopLifecycleFinish(LifecycleResult) {}

func startLifecycleHook(ctx context.Context, hook LifecycleMiddleware, event LifecycleEvent) (child context.Context, finish func(LifecycleResult)) {
	defer func() {
		if recover() != nil {
			slog.Error("agent lifecycle start hook panicked", "phase", event.Phase)
			child = ctx
			finish = nil
		}
	}()
	return hook.OnLifecycleStart(ctx, event)
}
func finishLifecycleHook(finish func(LifecycleResult), result LifecycleResult) {
	defer func() {
		if recover() != nil {
			slog.Error("agent lifecycle finish hook panicked")
		}
	}()
	finish(result)
}

// WithLifecycleValues carries scope-specific values (for example a trace
// parent) while preserving the original operation's deadline and cancellation.
// Falling back to the original context also preserves runtime-private values
// when a hook accidentally returns a context with no parent.
func WithLifecycleValues(parent, values context.Context) context.Context {
	if values == nil {
		return parent
	}
	return lifecycleValuesContext{Context: parent, values: values}
}

type lifecycleValuesContext struct {
	context.Context
	values context.Context
}

func (c lifecycleValuesContext) Value(key any) any {
	if v := c.values.Value(key); v != nil {
		return v
	}
	return c.Context.Value(key)
}
