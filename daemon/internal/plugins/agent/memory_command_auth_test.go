package service

import (
	"context"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestMemoryManagementAuthorizationRequiresTrustedACPGrant(t *testing.T) {
	if err := authorizeMemoryCommand(&model.Context{Ctx: context.Background()}); err != nil {
		t.Fatalf("local management command denied: %v", err)
	}
	untrusted := agentcontrol.WithACPMemoryTransportGrant(context.Background(), memory.ACPTransportGrant{})
	if err := authorizeMemoryCommand(&model.Context{Ctx: untrusted}); err == nil {
		t.Fatal("untrusted ACP management command was authorized")
	}
	trusted := agentcontrol.WithACPMemoryTransportGrant(context.Background(), memory.NewLocalUnixACPTransportGrant())
	if err := authorizeMemoryCommand(&model.Context{Ctx: trusted}); err != nil {
		t.Fatalf("trusted ACP management command denied: %v", err)
	}
}
