package agent

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

type lifecycleRecord struct {
	phase   core.LifecyclePhase
	id      string
	start   bool
	outcome string
}
type lifecycleRecorder struct{ records []lifecycleRecord }

func (*lifecycleRecorder) Name() string { return "lifecycle-recorder" }
func (r *lifecycleRecorder) OnLifecycleStart(ctx context.Context, e core.LifecycleEvent) (context.Context, func(core.LifecycleResult)) {
	r.records = append(r.records, lifecycleRecord{phase: e.Phase, id: e.Tool.ID, start: true})
	return ctx, func(result core.LifecycleResult) {
		r.records = append(r.records, lifecycleRecord{phase: e.Phase, id: e.Tool.ID, outcome: result.Outcome})
	}
}

func TestToolLifecyclePairsForAllDispatchExits(t *testing.T) {
	calls := []core.ToolCall{
		{ID: "ok", Type: "function", Function: core.ToolCallFunction{Name: "ok", Arguments: "{}"}},
		{ID: "error", Type: "function", Function: core.ToolCallFunction{Name: "fail", Arguments: "{}"}},
		{ID: "denied", Type: "function", Function: core.ToolCallFunction{Name: "deny", Arguments: "{}"}},
		{ID: "unknown", Type: "function", Function: core.ToolCallFunction{Name: "missing", Arguments: "{}"}},
		{ID: "invalid", Type: "function", Function: core.ToolCallFunction{Name: "ok", Arguments: "not json"}},
		{ID: "unsupported", Type: "custom", Function: core.ToolCallFunction{Name: "ok", Arguments: "{}"}},
	}
	rec := &lifecycleRecorder{}
	never := func(context.Context, map[string]any) (string, error) { t.Error("denied tool executed"); return "", nil }
	tools := []core.Tool{
		{Name: "ok", Execute: func(context.Context, map[string]any) (string, error) { return "success", nil }},
		{Name: "fail", Execute: func(context.Context, map[string]any) (string, error) { return "", errors.New("failure") }},
		{Name: "deny", Execute: never},
	}
	a := NewAgent(&multiToolThenFinalProvider{calls: calls}, "", testToolSet(t, tools), []core.Middleware{rec, abortNamedToolMiddleware{name: "deny"}})
	tokenCh, msgCh, err := a.Run(t.Context(), nil, core.TextInput("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	for range tokenCh {
	}
	<-msgCh
	// Nested phases end before their parent. Invalid/unknown/unsupported
	// calls never start approval or execute; denied calls never execute.
	var actual []lifecycleRecord
	for _, r := range rec.records {
		if r.phase != core.LifecycleModelInput {
			actual = append(actual, r)
		}
	}
	var want []lifecycleRecord
	addStart := func(id string, phase core.LifecyclePhase) {
		want = append(want, lifecycleRecord{phase: phase, id: id, start: true})
	}
	addEnd := func(id string, phase core.LifecyclePhase, outcome string) {
		want = append(want, lifecycleRecord{phase: phase, id: id, outcome: outcome})
	}
	addCall := func(id, outcome string, approve, execute bool) {
		addStart(id, core.LifecycleToolCall)
		if approve {
			addStart(id, core.LifecycleToolApproval)
			if execute {
				addEnd(id, core.LifecycleToolApproval, core.OutcomeSuccess)
			} else {
				addEnd(id, core.LifecycleToolApproval, core.OutcomeDenied)
			}
		}
		if execute {
			addStart(id, core.LifecycleToolExecute)
			addEnd(id, core.LifecycleToolExecute, outcome)
		}
		addEnd(id, core.LifecycleToolCall, outcome)
	}
	addCall("ok", core.OutcomeSuccess, true, true)
	addCall("error", core.OutcomeError, true, true)
	addCall("denied", core.OutcomeDenied, true, false)
	for _, id := range []string{"unknown", "invalid", "unsupported"} {
		addCall(id, core.OutcomeInvalid, false, false)
	}
	if !reflect.DeepEqual(actual, want) {
		t.Fatalf("lifecycle\ngot  %+v\nwant %+v", actual, want)
	}
	var prep int
	for _, r := range rec.records {
		if r.phase == core.LifecycleModelInput && !r.start {
			prep++
		}
	}
	if prep != 2 {
		t.Errorf("model preparation completions=%d", prep)
	}
}

func TestToolLifecycleCancellationAndBusinessFailure(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		cancel     bool
	}{{"cancelled", core.OutcomeCancelled, true}, {"business_failure", core.OutcomeTimeout, false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rec := &lifecycleRecorder{}
			tool := core.Tool{Name: "fixture", Execute: func(ctx context.Context, _ map[string]any) (string, error) {
				if tc.cancel {
					cancel()
				} else {
					core.ReportToolOutcome(ctx, core.OutcomeTimeout)
				}
				return "tool failure result", nil
			}}
			call := core.ToolCall{ID: "c", Type: "function", Function: core.ToolCallFunction{Name: "fixture", Arguments: "{}"}}
			a := NewAgent(&singleToolThenFinalProvider{call: call}, "", testToolSet(t, []core.Tool{tool}), []core.Middleware{rec})
			tokens, messages, err := a.Run(ctx, nil, core.TextInput("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			for range tokens {
			}
			<-messages
			for _, phase := range []core.LifecyclePhase{core.LifecycleToolCall, core.LifecycleToolExecute} {
				n := 0
				for _, r := range rec.records {
					if r.phase == phase && !r.start {
						n++
						if r.outcome != tc.want {
							t.Errorf("%s outcome=%s want %s", phase, r.outcome, tc.want)
						}
					}
				}
				if n != 1 {
					t.Errorf("%s completion count=%d", phase, n)
				}
			}
		})
	}
}
