package middlewares

import (
	"context"
	"strings"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
)

// TelemetryMiddleware implements the generic engine hooks, independently of
// the exporter. Runtime assembles one instance per Agent Run; its counters
// belong to that run (not to a session or global map).
type TelemetryMiddleware struct {
	modelRounds int64
	toolCalls   int64
}

func NewTelemetryMiddleware() *TelemetryMiddleware { return &TelemetryMiddleware{} }
func (*TelemetryMiddleware) Name() string          { return "telemetry" }
func (m *TelemetryMiddleware) OnBeforeAgent(*core.BeforeAgentEvent) *core.MiddlewareResponse {
	m.modelRounds = 0
	m.toolCalls = 0
	return nil
}
func (m *TelemetryMiddleware) OnBeforeModel(*core.BeforeModelEvent) *core.MiddlewareResponse {
	m.modelRounds++
	return nil
}
func (m *TelemetryMiddleware) OnAfterAgent(ev *core.AfterAgentEvent) *core.MiddlewareResponse {
	run := observe.RunObservation(ev.Ctx)
	run.Count("model.rounds", m.modelRounds)
	run.Count("tool.calls", m.toolCalls)
	return nil
}
func (m *TelemetryMiddleware) OnLifecycleStart(ctx context.Context, event core.LifecycleEvent) (context.Context, func(core.LifecycleResult)) {
	var op observe.Operation
	switch event.Phase {
	case core.LifecycleModelInput:
		op.Name = observe.ObserveInput
	case core.LifecycleToolCall:
		op.Name = observe.ObserveTool
		m.toolCalls++
	case core.LifecycleToolApproval:
		op.Name = observe.ObserveApproval
	case core.LifecycleToolExecute:
		op.Name = observe.ObserveExecute
	default:
		return ctx, nil
	}
	if event.Phase != core.LifecycleModelInput {
		op.Tool, op.ToolType = "unknown", "unknown"
		op.CallID = event.Tool.ID
		if event.ToolKnown {
			op.Tool = event.Tool.Function.Name
			switch {
			case event.ToolHost:
				op.ToolType = "host"
			case strings.HasPrefix(op.Tool, "sys_"):
				op.ToolType = "device"
			case strings.HasPrefix(op.Tool, "mcp_"):
				op.ToolType = "mcp"
			case strings.HasPrefix(op.Tool, "skill_"):
				op.ToolType = "skill"
			default:
				op.ToolType = "external"
			}
		}
	}
	ctx, obs := observe.StartObservation(ctx, op)
	return ctx, func(result core.LifecycleResult) { obs.End(result.Outcome) }
}

var _ core.LifecycleMiddleware = (*TelemetryMiddleware)(nil)
