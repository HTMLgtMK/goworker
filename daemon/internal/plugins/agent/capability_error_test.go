package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
)

func TestDeviceToolCallErrorBindingClassification(t *testing.T) {
	for _, tc := range []struct {
		name        string
		callErr     error
		wantBinding bool
	}{
		{name: "business error", callErr: errors.New("device permission denied"), wantBinding: true},
		{name: "deadline", callErr: context.DeadlineExceeded, wantBinding: true},
		{name: "closed connection", callErr: fmt.Errorf("transport: %w", protocol.ErrClosed)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newDeviceToolPlugin(t, 1, &scriptedToolProvider{msgs: []core.Message{
				deviceToolCallRound("call-1"),
				{Role: "assistant", Content: "done"},
			}})
			sid := p.currentSession().ID
			caller := &scriptedDeviceCaller{toolsJSON: deviceToolsPayload, callErr: tc.callErr}
			tools := p.ClientToolSource("conn-A", caller)(context.Background())
			if len(tools) != 1 {
				t.Fatalf("got %d tools, want 1", len(tools))
			}
			h, err := p.manager.StartRun(sid, runtimeagent.RunRequest{
				Input: core.TextInput("use device"), ToolSource: func(context.Context) []core.Tool { return tools },
			}, runtimeagent.RunCallbacks{Decide: approveTestTool})
			if err != nil {
				t.Fatalf("StartRun: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := h.Wait(ctx); err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if got := caller.callCount(); got != 1 {
				t.Fatalf("device calls = %d, want 1 (no retry)", got)
			}
			if _, ok := p.manager.Capabilities().Lookup(sid, deviceToolName); ok != tc.wantBinding {
				t.Fatalf("binding exists = %t, want %t", ok, tc.wantBinding)
			}
		})
	}
}
