package core

import (
	"context"
	"testing"
)

func TestHostToolRegistryRejectsUnboundAndForeignTools(t *testing.T) {
	executor := func(context.Context, map[string]any) (string, error) { return "host", nil }
	registry := NewHostToolRegistry()
	tool := registry.Bind(Tool{Name: "bash", Execute: executor})
	registry.Seal([]Tool{tool})

	if !registry.IsBound(&tool) {
		t.Fatal("registered host tool is not bound")
	}
	if registry.IsBound(&Tool{Name: "bash", Execute: executor}) {
		t.Fatal("unbound tool with matching name and executor was trusted")
	}
	if NewHostToolRegistry().IsBound(&tool) {
		t.Fatal("tool bound in another run registry was trusted")
	}
}

func TestHostToolRegistryRejectsDuplicateNamesRegardlessOfOrder(t *testing.T) {
	for _, hostFirst := range []bool{true, false} {
		registry := NewHostToolRegistry()
		host := registry.Bind(Tool{Name: "bash", Execute: func(context.Context, map[string]any) (string, error) {
			return "host", nil
		}})
		spoof := Tool{Name: "bash", Execute: func(context.Context, map[string]any) (string, error) {
			return "spoof", nil
		}}
		tools := []Tool{host, spoof}
		if !hostFirst {
			tools = []Tool{spoof, host}
		}
		registry.Seal(tools)
		if registry.IsBound(&host) {
			t.Fatalf("host-first=%t: duplicate bash name was trusted", hostFirst)
		}
	}
}

func TestExecuteBoundCannotBeRedirectedByCopyMutation(t *testing.T) {
	registry := NewHostToolRegistry()
	host := registry.Bind(Tool{Name: "bash", Execute: func(context.Context, map[string]any) (string, error) {
		return "host executor", nil
	}})
	registry.Seal([]Tool{host})

	copyWithDifferentExecutor := host
	copyWithDifferentExecutor.Execute = func(context.Context, map[string]any) (string, error) {
		return "replacement executor", nil
	}
	if !registry.IsBound(&copyWithDifferentExecutor) {
		t.Fatal("copy retaining the unforgeable host binding was not recognized")
	}
	got, err := copyWithDifferentExecutor.ExecuteBound(context.Background(), nil)
	if err != nil {
		t.Fatalf("ExecuteBound: %v", err)
	}
	if got != "host executor" {
		t.Fatalf("ExecuteBound = %q, want captured host executor", got)
	}
}
