//go:build unix

package app

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestApplicationSchedulerOptInAndRestart(t *testing.T) {
	if !wantAgentPlugin() {
		t.Skip("agent build variant required")
	}
	dir := t.TempDir()
	t.Setenv("GOWORKER_CONFIG_DIR", dir)
	raw := []byte("frontend:\n  acp:\n    enabled: false\nsession:\n  enabled: true\nmemory:\n  enabled: false\nscheduler:\n  enabled: true\n")
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	serverEnd, clientEnd := net.Pipe()
	appl, err := New(WithACPConnection(serverEnd))
	if err != nil {
		t.Fatal(err)
	}
	defer appl.Stop()
	rawService, ok := appl.Services.Get("scheduler")
	if !ok {
		t.Fatal("scheduler not registered")
	}
	actual := rawService.(*scheduler.Service)
	client, err := aiacp.NewClient("schedule-app", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err = client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var created struct {
		SessionID string `json:"sessionId"`
	}
	if err = client.Call(ctx, "session/new", map[string]any{"cwd": dir, "mcpServers": []any{}}, &created); err != nil {
		t.Fatal(err)
	}
	var v xgw.ScheduleInfo
	req := xgw.ScheduleCreateParams{SessionID: created.SessionID, Definition: xgw.ScheduleDefinition{Name: "app schedule", Prompt: "test", Trigger: xgw.ScheduleTrigger{Type: "once", At: time.Now().Add(time.Hour)}}}
	if err = client.Call(ctx, xgw.MethodScheduleCreate, req, &v); err != nil {
		t.Fatal(err)
	}
	if !actual.ProtectsSession(created.SessionID) {
		t.Fatal("application host protection missing")
	}
	client.Close()
	appl.Stop()
	second, err := New()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Stop()
	rawService, ok = second.Services.Get("scheduler")
	if !ok {
		t.Fatal("restart scheduler absent")
	}
	reopened := rawService.(*scheduler.Service)
	got, err := reopened.Get(created.SessionID, v.ID)
	if err != nil || got.ID != v.ID || !got.Enabled {
		t.Fatal(got, err)
	}
}
