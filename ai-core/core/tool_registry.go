package core

import (
	"context"
	"fmt"
	"sync"
)

// HostToolRegistry binds trusted host tool instances to one assembled runtime.
// Client metadata cannot create or transfer these bindings.
type HostToolRegistry struct {
	mu        sync.RWMutex
	sealed    bool
	bindings  map[*hostToolBinding]struct{}
	conflicts map[string]bool
}

type hostToolBinding struct {
	registry *HostToolRegistry
	name     string
	execute  func(context.Context, map[string]any) (string, error)
}

// NewHostToolRegistry creates a registry for one assembled tool set.
func NewHostToolRegistry() *HostToolRegistry {
	return &HostToolRegistry{bindings: make(map[*hostToolBinding]struct{})}
}

// Bind registers a host-owned tool before the complete tool list is sealed.
// Calls after Seal, invalid tools, or tools already bound elsewhere are left untrusted.
func (r *HostToolRegistry) Bind(tool Tool) Tool {
	if r == nil || tool.Name == "" || tool.Execute == nil || tool.hostBinding != nil {
		return tool
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return tool
	}
	binding := &hostToolBinding{registry: r, name: tool.Name, execute: tool.Execute}
	r.bindings[binding] = struct{}{}
	tool.hostBinding = binding
	return tool
}

// Seal finalizes the assembled tool set. Duplicate names are ambiguous even when the
// host definition currently wins map ordering, so all registrations for that name fail.
func (r *HostToolRegistry) Seal(tools []Tool) {
	if r == nil {
		return
	}
	counts := make(map[string]int, len(tools))
	for _, tool := range tools {
		counts[tool.Name]++
	}
	conflicts := make(map[string]bool)
	for name, count := range counts {
		if name != "" && count > 1 {
			conflicts[name] = true
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return
	}
	r.conflicts = conflicts
	r.sealed = true
}

// IsBound reports whether the definition carries a binding registered in this sealed
// tool set and has no same-name route ambiguity.
func (r *HostToolRegistry) IsBound(tool *Tool) bool {
	if r == nil || tool == nil || tool.hostBinding == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	binding := tool.hostBinding
	if !r.sealed || binding.registry != r || binding.name != tool.Name || r.conflicts[binding.name] {
		return false
	}
	_, ok := r.bindings[binding]
	return ok
}

// ExecuteBound invokes the executor captured when this tool was registered. Mutating
// the public Execute field after binding cannot redirect a trusted host operation.
func (tool Tool) ExecuteBound(ctx context.Context, args map[string]any) (string, error) {
	if tool.hostBinding != nil && tool.hostBinding.execute != nil {
		return tool.hostBinding.execute(ctx, args)
	}
	if tool.Execute == nil {
		return "", fmt.Errorf("tool %q has no executor", tool.Name)
	}
	return tool.Execute(ctx, args)
}
