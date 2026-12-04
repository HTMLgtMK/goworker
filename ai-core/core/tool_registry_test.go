package core

import (
	"context"
	"testing"
)

func TestToolSetRejectsForeignEntries(t *testing.T) {
	tool := Tool{Name: "bash", Execute: func(context.Context, map[string]any) (string, error) { return "host", nil }}
	first, err := NewToolSet([]Tool{tool}, nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewToolSet([]Tool{tool}, nil)
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := first.Lookup("bash")
	if !ok || !first.Contains(entry) || second.Contains(entry) {
		t.Fatal("entry must belong only to its own tool set")
	}
}

func TestToolSetRejectsDuplicatesRegardlessOfOrder(t *testing.T) {
	exec := func(context.Context, map[string]any) (string, error) { return "ok", nil }
	host := Tool{Name: "bash", Execute: exec}
	spoof := Tool{Name: "bash", Execute: exec}
	for _, tools := range [][]Tool{{host, spoof}, {spoof, host}} {
		if _, err := NewToolSet(nil, tools); err == nil {
			t.Fatal("duplicate names must fail assembly")
		}
	}
	if _, err := NewToolSet([]Tool{host}, []Tool{spoof}); err == nil {
		t.Fatal("host/external name collision must fail assembly")
	}
}
