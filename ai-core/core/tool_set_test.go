package core

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestToolSetRejectsDuplicateNames(t *testing.T) {
	exec := func(context.Context, map[string]any) (string, error) { return "ok", nil }
	_, err := NewToolSet([]Tool{{Name: "bash", Execute: exec}}, []Tool{{Name: "bash", Execute: exec}})
	if err == nil || !strings.Contains(err.Error(), "bash") {
		t.Fatalf("duplicate name: %v", err)
	}
}

func TestToolSetRejectsInvalidDefinitions(t *testing.T) {
	exec := func(context.Context, map[string]any) (string, error) { return "", nil }
	for _, tc := range []struct {
		name string
		tool Tool
	}{
		{"empty name", Tool{Name: "", Execute: exec}},
		{"whitespace name", Tool{Name: " bash ", Execute: exec}},
		{"missing executor", Tool{Name: "bash"}},
		{"non-json schema", Tool{Name: "bash", Execute: exec, Parameters: map[string]any{"bad": make(chan int)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewToolSet(nil, []Tool{tc.tool}); err == nil {
				t.Fatal("invalid definition was accepted")
			}
		})
	}
}

func TestToolSetPreservesSchemaNumbers(t *testing.T) {
	tool := Tool{
		Name: "numbers",
		Parameters: map[string]any{
			"maximum": int64(9007199254740993),
			"enum":    []any{json.Number("0.1234567890123456789"), int64(-9007199254740993)},
		},
		Execute: func(context.Context, map[string]any) (string, error) { return "", nil },
	}
	want, err := json.Marshal(tool.Parameters)
	if err != nil {
		t.Fatal(err)
	}
	set, err := NewToolSet(nil, []Tool{tool})
	if err != nil {
		t.Fatal(err)
	}
	entry, _ := set.Lookup(tool.Name)
	for name, definition := range map[string]Tool{"entry": entry.Definition(), "provider": set.Definitions()[0]} {
		got, err := json.Marshal(definition.Parameters)
		if err != nil || string(got) != string(want) {
			t.Errorf("%s schema = %s, %v; want %s", name, got, err, want)
		}
	}
}

func TestToolSetFreezesDefinitionAndExecutor(t *testing.T) {
	tool := Tool{Name: "bash", Metadata: map[string]string{"risk": "high"}, Parameters: map[string]any{"properties": map[string]any{"command": map[string]any{"type": "string"}}}, Execute: func(context.Context, map[string]any) (string, error) { return "host", nil }}
	set, err := NewToolSet([]Tool{tool}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tool.Name = "other"
	tool.Metadata["risk"] = "low"
	tool.Parameters["properties"].(map[string]any)["command"].(map[string]any)["type"] = "integer"
	tool.Execute = func(context.Context, map[string]any) (string, error) { return "other", nil }
	entry, ok := set.Lookup("bash")
	if !ok || !entry.IsHost() || entry.Definition().Metadata["risk"] != "high" {
		t.Fatalf("unexpected entry: %#v", entry)
	}
	def := entry.Definition()
	property := def.Parameters["properties"].(map[string]any)["command"].(map[string]any)
	if property["type"] != "string" {
		t.Fatal("original schema mutation changed the entry")
	}
	property["type"] = "boolean"
	def.Metadata["risk"] = "changed"
	if entry.Definition().Metadata["risk"] != "high" || entry.Definition().Parameters["properties"].(map[string]any)["command"].(map[string]any)["type"] != "string" {
		t.Fatal("definition mutation changed the tool set")
	}
	got, err := entry.Execute(context.Background(), nil)
	if err != nil || got != "host" {
		t.Fatalf("Execute = %q, %v", got, err)
	}
}
