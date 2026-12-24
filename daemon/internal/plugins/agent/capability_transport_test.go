package service

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/daemon/internal/core/acpworker"
)

type transportDeviceCaller struct {
	conn    *protocol.Conn
	calls   atomic.Int32
	timeout time.Duration
}

func (c *transportDeviceCaller) Call(ctx context.Context, method string, params, result any) error {
	if method == acpworker.MethodDeviceTools {
		return json.Unmarshal([]byte(deviceToolsPayload), result)
	}
	c.calls.Add(1)
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	return c.conn.Call(ctx, method, params, result)
}

func TestDeviceToolTransportFailures(t *testing.T) {
	for _, tc := range []struct {
		name        string
		setup       func(*testing.T, net.Conn, *protocol.Conn)
		wantBinding bool
		timeout     time.Duration
	}{
		{
			name: "write to closed peer",
			setup: func(t *testing.T, peer net.Conn, _ *protocol.Conn) {
				if err := peer.Close(); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "disconnect while awaiting response",
			setup: func(t *testing.T, peer net.Conn, conn *protocol.Conn) {
				go func() { _, _ = io.CopyN(io.Discard, peer, 1); _ = peer.Close() }()
				go conn.Serve()
			},
		},
		{
			name:        "device deadline",
			wantBinding: true,
			timeout:     25 * time.Millisecond,
			setup: func(t *testing.T, peer net.Conn, conn *protocol.Conn) {
				client := protocol.NewConn(peer)
				client.Handle(acpworker.MethodDeviceCall, func(ctx context.Context, _ json.RawMessage) (any, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				})
				go client.Serve()
				go conn.Serve()
				t.Cleanup(func() { _ = client.Close() })
			},
		},
		{
			name:        "device business error",
			wantBinding: true,
			setup: func(t *testing.T, peer net.Conn, conn *protocol.Conn) {
				client := protocol.NewConn(peer)
				client.Handle(acpworker.MethodDeviceCall, func(context.Context, json.RawMessage) (any, error) {
					return nil, &protocol.RPCError{Code: -32000, Message: "device permission denied"}
				})
				go client.Serve()
				go conn.Serve()
				t.Cleanup(func() { _ = client.Close() })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, peer := net.Pipe()
			conn := protocol.NewConn(server)
			t.Cleanup(func() { _ = conn.Close(); _ = peer.Close() })
			tc.setup(t, peer, conn)
			p := newDeviceToolPlugin(t, 1, &scriptedToolProvider{msgs: []core.Message{
				deviceToolCallRound("call-1"), {Role: "assistant", Content: "done"},
			}})
			sid := p.currentSession().ID
			caller := &transportDeviceCaller{conn: conn, timeout: tc.timeout}
			tools := p.ClientToolSource("conn-A", caller)(context.Background())
			if len(tools) != 1 {
				t.Fatalf("got %d tools", len(tools))
			}
			h, err := p.manager.StartRun(sid, runtimeagent.RunRequest{
				Input: core.TextInput("use device"), ToolSource: func(context.Context) []core.Tool { return tools },
			}, runtimeagent.RunCallbacks{Decide: approveTestTool})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := h.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if got := caller.calls.Load(); got != 1 {
				t.Fatalf("device calls = %d, want 1", got)
			}
			if _, ok := p.manager.Capabilities().Lookup(sid, deviceToolName); ok != tc.wantBinding {
				t.Fatalf("binding exists = %t, want %t", ok, tc.wantBinding)
			}
		})
	}
}
