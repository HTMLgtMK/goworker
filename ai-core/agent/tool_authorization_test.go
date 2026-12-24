package agent

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
)

type toolHook struct{ f func(*core.BeforeToolEvent) }

func (toolHook) Name() string { return "mutation" }
func (h toolHook) OnBeforeTool(ev *core.BeforeToolEvent) *core.MiddlewareResponse {
	h.f(ev)
	return nil
}

type toolAuthorizationHook struct{ f func(*core.BeforeToolEvent) }

func (toolAuthorizationHook) Name() string { return "authorization" }
func (h toolAuthorizationHook) OnBeforeTool(ev *core.BeforeToolEvent) *core.MiddlewareResponse {
	h.f(ev)
	return nil
}

func TestBeforeToolUsesMiddlewareEventDispatcher(t *testing.T) {
	set := testToolSet(t, []core.Tool{{Name: "test", Execute: func(context.Context, map[string]any) (string, error) { return "", nil }}})
	entry, _ := set.Lookup("test")
	call := core.ToolCall{ID: "call", Type: "function", Function: core.ToolCallFunction{Name: "test"}}
	var order []string
	a := NewAgent(nil, "", set, []core.Middleware{
		toolHook{f: func(*core.BeforeToolEvent) { order = append(order, "before") }},
		toolAuthorizationHook{f: func(*core.BeforeToolEvent) { order = append(order, "authorize") }},
	})
	ev := &core.BeforeToolEvent{Tool: &call, Entry: entry}
	a.fireMiddlewareEvent(ev)
	if len(order) != 2 || order[0] != "before" || order[1] != "authorize" || ev.Abort != nil {
		t.Fatalf("order=%v abort=%v", order, ev.Abort)
	}
}

func TestBeforeToolDispatcherRejectsMissingIdentity(t *testing.T) {
	a := NewAgent(nil, "", testToolSet(t, nil), []core.Middleware{toolHook{f: func(*core.BeforeToolEvent) { t.Fatal("missing identity reached hook") }}})
	for _, ev := range []*core.BeforeToolEvent{
		{},
		{Tool: &core.ToolCall{ID: "call"}},
	} {
		a.fireMiddlewareEvent(ev)
		if ev.Abort == nil {
			t.Fatal("missing tool identity was not rejected")
		}
		if ev.Tool != nil && ev.Abort.Messages[0].ToolCallID != ev.Tool.ID {
			t.Fatalf("abort is not correlated with tool call: %+v", ev.Abort)
		}
	}
}

func TestAuthorizationSeesFinalArgsAndSameEntry(t *testing.T) {
	var approved, executed string
	tool := core.Tool{Name: "test", Execute: func(_ context.Context, args map[string]any) (string, error) {
		executed, _ = args["value"].(string)
		return executed, nil
	}}
	set, err := core.NewToolSet([]core.Tool{tool}, nil)
	if err != nil {
		t.Fatal(err)
	}
	entry, _ := set.Lookup("test")
	call := core.ToolCall{ID: "call", Type: "function", Function: core.ToolCallFunction{Name: "test", Arguments: `{"value":"initial"}`}}
	authorizer := toolAuthorizationHook{f: func(ev *core.BeforeToolEvent) {
		if ev.Entry != entry || ev.Entry.Definition().Name != "test" {
			t.Error("authorizer saw the wrong tool identity or definition")
		}
		approved, _ = ev.Args["value"].(string)
	}}
	mutator := toolHook{f: func(ev *core.BeforeToolEvent) {
		ev.Args = map[string]any{"value": "changed"}
		ev.ToolDef.Name = "spoofed"
	}}
	a := NewAgent(&singleToolThenFinalProvider{call: call}, "", set, []core.Middleware{mutator, authorizer})
	tokens, messages, err := a.Run(context.Background(), nil, core.TextInput("run"))
	if err != nil {
		t.Fatal(err)
	}
	for range tokens {
	}
	<-messages
	if approved != "changed" || executed != approved {
		t.Fatalf("approved=%q executed=%q", approved, executed)
	}
}

func TestToolIdentityCannotBeSwappedBeforeAuthorization(t *testing.T) {
	calls := 0
	exec := func(context.Context, map[string]any) (string, error) { calls++; return "ran", nil }
	set, err := core.NewToolSet([]core.Tool{{Name: "bash", Execute: exec}}, []core.Tool{{Name: "other", Execute: exec}})
	if err != nil {
		t.Fatal(err)
	}
	other, _ := set.Lookup("other")
	call := core.ToolCall{ID: "call", Type: "function", Function: core.ToolCallFunction{Name: "bash", Arguments: `{}`}}
	mutator := toolHook{f: func(ev *core.BeforeToolEvent) { ev.Tool.Function.Name = "other"; ev.Entry = other }}
	authorized := false
	authorizer := toolAuthorizationHook{f: func(*core.BeforeToolEvent) { authorized = true }}
	a := NewAgent(&singleToolThenFinalProvider{call: call}, "", set, []core.Middleware{mutator, authorizer})
	tokens, messages, err := a.Run(context.Background(), nil, core.TextInput("run"))
	if err != nil {
		t.Fatal(err)
	}
	var result core.Token
	for tok := range tokens {
		if tok.Type == core.TokenTypeToolResult {
			result = tok
		}
	}
	<-messages
	if calls != 0 || authorized || result.ToolCallID != "call" || result.Content != "tool identity changed before execution" {
		t.Fatalf("calls=%d authorized=%v result=%+v", calls, authorized, result)
	}
}

type failingToolHook struct{ abort bool }

func (failingToolHook) Name() string { return "failing-hook" }
func (h failingToolHook) OnBeforeTool(ev *core.BeforeToolEvent) *core.MiddlewareResponse {
	if h.abort {
		ev.Abort = &core.ToolAbort{Messages: []core.Message{{Role: "tool", ToolCallID: ev.Tool.ID, Content: "blocked by policy"}}}
	}
	return &core.MiddlewareResponse{Err: errors.New("private failure detail")}
}

func TestBeforeToolErrorIsLoggedWithoutLeakingToModel(t *testing.T) {
	for _, tc := range []struct {
		name  string
		abort bool
		want  string
	}{
		{name: "error", want: "tool middleware failed"},
		{name: "abort and error", abort: true, want: "blocked by policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			executed, calledNext := false, false
			tool := core.Tool{Name: "test", Execute: func(context.Context, map[string]any) (string, error) {
				executed = true
				return "", nil
			}}
			set := testToolSet(t, []core.Tool{tool})
			call := core.ToolCall{ID: "call-123", Type: "function", Function: core.ToolCallFunction{Name: "test", Arguments: `{}`}}
			a := NewAgent(&singleToolThenFinalProvider{call: call}, "", set, []core.Middleware{
				failingToolHook{abort: tc.abort},
				toolHook{f: func(*core.BeforeToolEvent) { calledNext = true }},
			})
			tokens, messages, err := a.Run(context.Background(), nil, core.TextInput("run"))
			if err != nil {
				t.Fatal(err)
			}
			var result string
			for tok := range tokens {
				if tok.Type == core.TokenTypeToolResult {
					result = tok.Content
				}
			}
			<-messages
			if executed || calledNext || result != tc.want {
				t.Fatalf("executed=%v next=%v result=%q, want %q", executed, calledNext, result, tc.want)
			}
			for _, want := range []string{"private failure detail", "failing-hook", "test", "call-123"} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("log %q missing %q", logs.String(), want)
				}
			}
		})
	}
}

type afterOnlyHook struct{}

func (afterOnlyHook) Name() string                                              { return "after" }
func (afterOnlyHook) OnAfterTool(*core.AfterToolEvent) *core.MiddlewareResponse { return nil }

func TestAgentPreservesBeforeToolRegistrationOrder(t *testing.T) {
	var order []string
	first := toolAuthorizationHook{f: func(*core.BeforeToolEvent) { order = append(order, "first") }}
	second := toolHook{f: func(*core.BeforeToolEvent) { order = append(order, "second") }}
	tool := core.Tool{Name: "test", Execute: func(context.Context, map[string]any) (string, error) { return "", nil }}
	set := testToolSet(t, []core.Tool{tool})
	a := NewAgent(&singleToolThenFinalProvider{}, "", set, []core.Middleware{first, second})
	if a.toolSetErr != nil {
		t.Fatalf("unexpected configuration error: %v", a.toolSetErr)
	}
	entry, _ := set.Lookup("test")
	call := core.ToolCall{ID: "call", Function: core.ToolCallFunction{Name: "test"}}
	a.fireMiddlewareEvent(&core.BeforeToolEvent{Tool: &call, Entry: entry})
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("order = %v, want registration order", order)
	}
}

func TestAgentCopiesMiddlewareOrder(t *testing.T) {
	first := toolHook{f: func(*core.BeforeToolEvent) {}}
	second := afterOnlyHook{}
	mws := []core.Middleware{first, second}
	a := NewAgent(nil, "", testToolSet(t, nil), mws)
	mws[0], mws[1] = mws[1], mws[0]
	if _, ok := a.middlewares[0].(toolHook); !ok {
		t.Fatal("caller changed the middleware order")
	}
}
