package acp

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/tinguo/goworker/ai-acp/protocol"
	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type memoryGrantRunCapture struct {
	model.RunControlSource
	grant memory.ACPTransportGrant
}

func (c *memoryGrantRunCapture) StartRun(_ string, _ string, _, _ string, options model.RunToolOptions) (string, string, error) {
	c.grant = options.TransportGrant
	return "run-1", "queued", nil
}

func TestMemoryTransportGrantParityAndDefaultDeny(t *testing.T) {
	trusted := memory.NewLocalUnixACPTransportGrant()
	for _, tc := range []struct {
		name   string
		issuer MemoryTransportGrantIssuer
		want   bool
	}{
		{name: "trusted connection", issuer: func(string) memory.ACPTransportGrant { return trusted }, want: true},
		{name: "unknown transport", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var syncGrant memory.ACPTransportGrant
			factory := NewFrontendHandlerFactoryWithMemoryGrantIssuer(
				func(ctx *model.Context, _ string) error {
					syncGrant = agentcontrol.ACPMemoryTransportGrantFromCtx(ctx.Ctx)
					return nil
				}, nil, nil, NewSessionGate(), nil, tc.issuer,
			)
			handler := factory().(*FrontendHandler)
			handler.remember("session-shared")
			if _, err := handler.Prompt(context.Background(), "session-shared", []protocol.ContentBlock{{Type: "text", Text: "hello"}}, nil); err != nil {
				t.Fatalf("Prompt(): %v", err)
			}

			asyncCapture := &memoryGrantRunCapture{}
			handler.runs = asyncCapture
			params, err := json.Marshal(XRunStartParams{SessionID: "session-shared", RequestID: "request-1", Input: "hello"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handler.xgwRunStart(context.Background(), params); err != nil {
				t.Fatalf("xgwRunStart(): %v", err)
			}
			if syncGrant.AllowsMemoryRead() != tc.want || syncGrant.AllowsEvidence() != tc.want {
				t.Fatalf("sync grant = %+v, want allowed=%t", syncGrant, tc.want)
			}
			if asyncCapture.grant.AllowsMemoryRead() != tc.want || asyncCapture.grant.AllowsEvidence() != tc.want {
				t.Fatalf("async grant = %+v, want allowed=%t", asyncCapture.grant, tc.want)
			}
		})
	}
}

func TestMemoryTransportGrantDoesNotFollowSessionAcrossReconnect(t *testing.T) {
	trusted := memory.NewLocalUnixACPTransportGrant()
	factory := func(issuer MemoryTransportGrantIssuer) *FrontendHandler {
		h := NewFrontendHandlerFactoryWithMemoryGrantIssuer(func(*model.Context, string) error { return nil }, nil, nil, NewSessionGate(), nil, issuer)().(*FrontendHandler)
		h.remember("session-reused")
		return h
	}
	trustedHandler := factory(func(string) memory.ACPTransportGrant { return trusted })
	unknownHandler := factory(nil)
	if !trustedHandler.memoryTransportGrant.AllowsMemoryRead() {
		t.Fatal("trusted connection did not receive the host grant")
	}
	if unknownHandler.memoryTransportGrant.AllowsMemoryRead() || unknownHandler.memoryTransportGrant.AllowsEvidence() {
		t.Fatal("reconnected unknown transport inherited the previous connection grant")
	}
}
