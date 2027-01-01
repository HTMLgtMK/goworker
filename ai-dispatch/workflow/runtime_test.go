package workflow

import (
	"context"
	"errors"
	"testing"
)

type testRuntime struct {
	id   string
	caps []string
}

func (r testRuntime) ID() string             { return r.id }
func (r testRuntime) Capabilities() []string { return r.caps }
func (r testRuntime) Start(context.Context, RuntimeStartRequest) (RuntimeStartResult, error) {
	return RuntimeStartResult{}, nil
}
func (r testRuntime) Resume(context.Context, Execution, RuntimeHandle) (RuntimeStartResult, error) {
	return RuntimeStartResult{}, nil
}
func (r testRuntime) Cancel(context.Context, Execution, RuntimeHandle) error { return nil }
func (r testRuntime) Inspect(context.Context, Execution, RuntimeHandle) (RuntimeInspection, error) {
	return RuntimeInspection{Known: true}, nil
}

func TestRuntimeRegistryResolveHonorsPreferredRuntimeAndCapabilities(t *testing.T) {
	registry := NewRuntimeRegistry()
	if err := registry.Register(testRuntime{id: "z", caps: []string{"shell", "browser"}}); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(testRuntime{id: "a", caps: []string{"shell"}}); err != nil {
		t.Fatal(err)
	}
	got, err := registry.Resolve([]string{"shell"}, []string{"z"}, DispatchConstraints{})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != "z" {
		t.Fatalf("got %q, want preferred z", got.ID())
	}
	got, err = registry.Resolve([]string{"browser"}, nil, DispatchConstraints{})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != "z" {
		t.Fatalf("got %q, want z", got.ID())
	}
	if _, err = registry.Resolve([]string{"vision"}, nil, DispatchConstraints{}); !errors.Is(err, ErrNoEligibleRuntime) {
		t.Fatalf("expected no eligible runtime, got %v", err)
	}
}
func TestStaticAgentCatalogHonorsPreferredAgent(t *testing.T) {
	catalog := StaticAgentCatalog{Agents: []AgentDescriptor{{ID: "agent-b", RuntimeID: "r", Capabilities: []string{"code"}}, {ID: "agent-a", RuntimeID: "r", Capabilities: []string{"code", "review"}}}}
	got, err := catalog.ResolveAgent([]string{"code"}, []string{"agent-b"}, DispatchConstraints{})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "agent-b" {
		t.Fatalf("got %q", got.ID)
	}
	got, err = catalog.ResolveAgent([]string{"review"}, []string{"agent-b"}, DispatchConstraints{})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "agent-a" {
		t.Fatalf("got %q", got.ID)
	}
}
func TestRuntimeEventTranslationUsesStableID(t *testing.T) {
	translator := DefaultRuntimeEventTranslator{}
	event := RuntimeEvent{ID: "provider-event-1", ExecutionID: "exec-1", Type: "completed"}
	first, err := translator.Translate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	second, err := translator.Translate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != second.ID {
		t.Fatalf("runtime event id changed: %q != %q", first.ID, second.ID)
	}
	if first.Type != EventExecutionCompleted {
		t.Fatalf("unexpected event type %q", first.Type)
	}
}

func TestDispatchConstraintsExcludePreviousAgentOrRuntime(t *testing.T) {
	catalog := StaticAgentCatalog{Agents: []AgentDescriptor{
		{ID: "agent-a", RuntimeID: "runtime-a", Capabilities: []string{"code"}},
		{ID: "agent-b", RuntimeID: "runtime-b", Capabilities: []string{"code"}},
	}}
	got, err := catalog.ResolveAgent([]string{"code"}, nil, DispatchConstraints{ExcludedAgentIDs: []string{"agent-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "agent-b" {
		t.Fatalf("excluded agent was selected: %+v", got)
	}
	got, err = catalog.ResolveAgent([]string{"code"}, nil, DispatchConstraints{ExcludedRuntimeIDs: []string{"runtime-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeID != "runtime-b" {
		t.Fatalf("excluded runtime was selected: %+v", got)
	}
}
