package agent

import (
	"context"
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

func (toolAuthorizationHook) Name() string       { return "authorization" }
func (toolAuthorizationHook) ToolAuthorization() {}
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
		toolAuthorizationHook{f: func(*core.BeforeToolEvent) { order = append(order, "authorize") }},
		toolHook{f: func(*core.BeforeToolEvent) { order = append(order, "before") }},
	})
	ev := &core.BeforeToolEvent{Tool: &call, Entry: entry}
	a.fireMiddlewareEvent(ev)
	if len(order) != 2 || order[0] != "before" || order[1] != "authorize" || ev.Abort != nil {
		t.Fatalf("order=%v abort=%v", order, ev.Abort)
	}
}

func TestBeforeToolDispatcherRejectsMissingIdentity(t *testing.T) {
	a := NewAgent(nil, "", testToolSet(t, nil), nil)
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
		if ev.Entry != entry || ev.ToolDef == nil || ev.ToolDef.Name != "test" {
			t.Error("authorizer saw the wrong tool identity or definition")
		}
		approved, _ = ev.Args["value"].(string)
	}}
	mutator := toolHook{f: func(ev *core.BeforeToolEvent) {
		ev.Args = map[string]any{"value": "changed"}
		ev.ToolDef.Name = "spoofed"
	}}
	// Deliberately register the authorizer first: dispatch must still run it last.
	a := NewAgent(&singleToolThenFinalProvider{call: call}, "", set, []core.Middleware{authorizer, mutator})
	tokens, messages, err := a.Run(context.Background(), nil, "run")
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
	tokens, messages, err := a.Run(context.Background(), nil, "run")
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

func TestAgentRejectsMultipleAuthorizers(t *testing.T) {
	hook := toolAuthorizationHook{f: func(*core.BeforeToolEvent) {}}
	a := NewAgent(&singleToolThenFinalProvider{}, "", testToolSet(t, nil), []core.Middleware{hook, hook})
	if _, _, err := a.Run(context.Background(), nil, "run"); err == nil {
		t.Fatal("multiple authorizers must fail")
	}
}
