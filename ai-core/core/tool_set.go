package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
)

// ToolSet is the immutable set of tool identities and executors for one run.
type ToolSet struct {
	entries map[string]*ToolEntry
	ordered []*ToolEntry
}

// ToolEntry keeps the policy definition and the executor behind one identity.
type ToolEntry struct {
	definition Tool
	execute    func(context.Context, map[string]any) (string, error)
	host       bool
}

// NewToolSet combines host-owned and external tools, rejecting ambiguous names.
func NewToolSet(host, external []Tool) (*ToolSet, error) {
	set := &ToolSet{entries: make(map[string]*ToolEntry, len(host)+len(external))}
	for _, group := range []struct {
		tools []Tool
		host  bool
	}{{host, true}, {external, false}} {
		for _, tool := range group.tools {
			if strings.TrimSpace(tool.Name) == "" || tool.Name != strings.TrimSpace(tool.Name) {
				return nil, fmt.Errorf("tool set: invalid tool name %q", tool.Name)
			}
			if _, exists := set.entries[tool.Name]; exists {
				return nil, fmt.Errorf("tool set: duplicate tool name %q", tool.Name)
			}
			if tool.Execute == nil {
				return nil, fmt.Errorf("tool set: tool %q has no executor", tool.Name)
			}
			definition, err := cloneToolDefinition(tool)
			if err != nil {
				return nil, fmt.Errorf("tool set: tool %q: %w", tool.Name, err)
			}
			entry := &ToolEntry{definition: definition, execute: tool.Execute, host: group.host}
			set.entries[tool.Name] = entry
			set.ordered = append(set.ordered, entry)
		}
	}
	return set, nil
}

func cloneToolDefinition(tool Tool) (Tool, error) {
	var parameters map[string]any
	if tool.Parameters != nil {
		data, err := json.Marshal(tool.Parameters)
		if err != nil {
			return Tool{}, fmt.Errorf("invalid parameter schema: %w", err)
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		if err := decoder.Decode(&parameters); err != nil {
			return Tool{}, fmt.Errorf("copy parameter schema: %w", err)
		}
	}
	return Tool{Name: tool.Name, Description: tool.Description, Parameters: parameters, Metadata: maps.Clone(tool.Metadata)}, nil
}

// Lookup returns the single entry associated with a model-visible name.
func (set *ToolSet) Lookup(name string) (*ToolEntry, bool) {
	if set == nil {
		return nil, false
	}
	entry, ok := set.entries[name]
	return entry, ok
}

// Contains confirms that an entry is the exact identity owned by this set.
func (set *ToolSet) Contains(entry *ToolEntry) bool {
	if set == nil || entry == nil {
		return false
	}
	return set.entries[entry.definition.Name] == entry
}

// Definitions returns independent provider-facing copies, without executors.
func (set *ToolSet) Definitions() []Tool {
	definitions := make([]Tool, 0, len(set.ordered))
	for _, entry := range set.ordered {
		definitions = append(definitions, entry.Definition())
	}
	return definitions
}

// Definition returns a copy of the policy and provider-visible definition.
func (entry *ToolEntry) Definition() Tool {
	definition, _ := cloneToolDefinition(entry.definition)
	return definition
}

func (entry *ToolEntry) IsHost() bool { return entry != nil && entry.host }

func (entry *ToolEntry) Execute(ctx context.Context, args map[string]any) (string, error) {
	if entry == nil || entry.execute == nil {
		return "", fmt.Errorf("tool set: missing executor")
	}
	return entry.execute(ctx, args)
}
