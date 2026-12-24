package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	sandbox "github.com/tinguo/goworker/ai-sandbox"
)

func TestSessionRejectsDuplicateToolsBeforeProviderOrExecution(t *testing.T) {
	var providerCalls, executions int
	exec := func(context.Context, map[string]any) (string, error) { executions++; return "ran", nil }
	s := NewSession(SessionDeps{
		Config: runtimeconfig.Default(),
		CollectTools: func(_ *sandbox.Config, options ToolCollectionOptions) []core.Tool {
			options.HostTools.Add(core.Tool{Name: "bash", Execute: exec})
			return nil
		},
		NewProvider: func(*runtimeconfig.Config) (core.Provider, error) { providerCalls++; return nil, nil },
	})
	result, err := s.Run(context.Background(), RunRequest{Input: core.TextInput("run"), ToolSource: func(context.Context) []core.Tool {
		return []core.Tool{{Name: "bash", Execute: exec}}
	}}, RunCallbacks{})
	if err != nil || result.State != RunFailed || result.Err == nil || !strings.Contains(result.Err.Error(), "duplicate tool name") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if providerCalls != 0 || executions != 0 {
		t.Fatalf("provider calls=%d executions=%d", providerCalls, executions)
	}
}
