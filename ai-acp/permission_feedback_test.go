package aiacp

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
)

func TestPermissionFeedbackOverWire(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	server := ServeConn(serverEnd, &initializeReadyHandler{ready: make(chan struct{})})
	t.Cleanup(func() { _ = server.Close() })
	client := protocol.NewConn(clientEnd)
	client.Handle(protocol.MethodSessionRequestPermission, func(_ context.Context, _ json.RawMessage) (any, error) {
		return json.RawMessage(`{"outcome":{"outcome":"selected","optionId":"reject_once","content":"不要运行，先解释"}}`), nil
	})
	t.Cleanup(func() { _ = client.Close() })
	go func() { _ = client.Serve() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	response, err := server.RequestPermissionResponse(ctx, "session", protocol.PermissionRequest{})
	if err != nil || response.Outcome.Content == nil || *response.Outcome.Content != "不要运行，先解释" {
		t.Fatalf("response = %+v, err = %v", response, err)
	}
	option, err := server.RequestPermission(ctx, "session", protocol.PermissionRequest{})
	if err != nil || option != "" {
		t.Fatalf("legacy option = %q, err = %v; feedback must not become approval", option, err)
	}
}
