//go:build unix

package app

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestApplicationSchedulerDefaultAndRestart(t *testing.T) {
	if !wantAgentPlugin() {
		t.Skip("agent build variant required")
	}
	dir := t.TempDir()
	t.Setenv("GOWORKER_CONFIG_DIR", dir)
	raw := []byte("frontend:\n  acp:\n    enabled: false\nmemory:\n  enabled: false\n")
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
	actual := rawService.(*isolatedSchedulerService).Service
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
	if err = client.Call(ctx, xgw.MethodCronCreate, req, &v); err != nil {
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
	reopened := rawService.(*isolatedSchedulerService).Service
	got, err := reopened.Get(created.SessionID, v.ID)
	if err != nil || got.ID != v.ID || !got.Enabled {
		t.Fatal(got, err)
	}
}

func TestApplicationSchedulerCapabilityFollowsPersistence(t *testing.T) {
	for _, tt := range []struct {
		name             string
		config           string
		brokenRepository bool
		want             bool
	}{
		{"default", "", false, wantAgentPlugin()},
		{"memory_only", "session:\n  enabled: false\n", false, false},
		{"repository_unavailable", "", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("GOWORKER_CONFIG_DIR", dir)
			if tt.brokenRepository {
				if err := os.WriteFile(filepath.Join(dir, "sessions"), []byte("not a directory"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			raw := []byte("frontend:\n  acp:\n    enabled: false\nmemory:\n  enabled: false\n" + tt.config)
			if err := os.WriteFile(filepath.Join(dir, "config.yaml"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			serverEnd, clientEnd := net.Pipe()
			defer clientEnd.Close()
			appl, err := New(WithACPConnection(serverEnd))
			if err != nil {
				t.Fatal(err)
			}
			defer appl.Stop()
			if _, ok := appl.Services.Get("scheduler"); ok != tt.want {
				t.Fatalf("scheduler registered = %t, want %t", ok, tt.want)
			}
			client, err := aiacp.NewClient("cron-default", clientEnd, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err = client.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			var caps xgw.CapabilitiesResult
			if err = client.Call(ctx, xgw.MethodCapabilities, nil, &caps); err != nil {
				t.Fatal(err)
			}
			if got := slices.Contains(caps.Methods, xgw.MethodCronList); got != tt.want {
				t.Fatalf("Cron capability advertised = %t, want %t", got, tt.want)
			}
		})
	}
}

// A bad cron store must not block application startup, ACP session operations
// or other Agent capabilities. The original store is never silently replaced.
func TestApplicationSchedulerStartupIsolation(t *testing.T) {
	if !wantAgentPlugin() {
		t.Skip("agent build variant required")
	}
	for _, tc := range []struct {
		name   string
		state  string
		locked bool
	}{
		{name: "corrupt", state: "{invalid"},
		{name: "invalid_schema", state: `{"version":99,"schedules":{},"executions":{}}`},
		{name: "locked", state: `{"version":1,"schedules":{},"executions":{}}`, locked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("GOWORKER_CONFIG_DIR", dir)
			raw := []byte("frontend:\n  acp:\n    enabled: false\nmemory:\n  enabled: false\n")
			if err := os.WriteFile(filepath.Join(dir, "config.yaml"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			cronDir := filepath.Join(dir, "scheduler")
			if err := os.Mkdir(cronDir, 0700); err != nil {
				t.Fatal(err)
			}
			statePath := filepath.Join(cronDir, "state.json")
			if err := os.WriteFile(statePath, []byte(tc.state), 0600); err != nil {
				t.Fatal(err)
			}
			if tc.locked {
				lock, err := os.OpenFile(filepath.Join(cronDir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
				if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
					t.Fatal(err)
				}
			}

			serverEnd, clientEnd := net.Pipe()
			defer clientEnd.Close()
			appl, err := New(WithACPConnection(serverEnd))
			if err != nil {
				t.Fatalf("Cron failure blocked host startup: %v", err)
			}
			defer appl.Stop()
			rawService, ok := appl.Services.Get("scheduler")
			if !ok {
				t.Fatal("missing scheduler lifecycle reference")
			}
			s := rawService.(*isolatedSchedulerService).Service
			if s.Available() || !s.ProtectsSession("potential-target") {
				t.Fatal("scheduler availability/GC protection did not fail closed")
			}
			if _, err = s.List("potential-target"); !errors.Is(err, scheduler.ErrUnavailable) {
				t.Fatalf("List: %v", err)
			}
			client, err := aiacp.NewClient("scheduler-degraded", clientEnd, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err = client.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			var caps xgw.CapabilitiesResult
			if err = client.Call(ctx, xgw.MethodCapabilities, nil, &caps); err != nil {
				t.Fatal(err)
			}
			for _, method := range caps.Methods {
				if strings.HasPrefix(method, "x-goworker/cron/") {
					t.Fatalf("Cron incorrectly advertised: %s", method)
				}
			}
			var created struct {
				SessionID string `json:"sessionId"`
			}
			if err = client.Call(ctx, "session/new", map[string]any{"cwd": dir, "mcpServers": []any{}}, &created); err != nil || created.SessionID == "" {
				t.Fatalf("normal session/new unavailable: %+v, %v", created, err)
			}
			var out xgw.ScheduleListResult
			if err = client.Call(ctx, xgw.MethodCronList, xgw.ScheduleListParams{SessionID: created.SessionID}, &out); err == nil {
				t.Fatal("Cron methods still accessible")
			}
			client.Close()
			appl.Stop()
			got, err := os.ReadFile(statePath)
			if err != nil || string(got) != tc.state {
				t.Fatalf("corrupt or locked state was changed: %q, %v", got, err)
			}
			if !tc.locked {
				// Repair is an operator action; after restart the scheduler
				// may load the now-valid store and restore normal admission.
				if err := os.WriteFile(statePath, []byte(`{"version":1,"schedules":{},"executions":{}}`), 0600); err != nil {
					t.Fatal(err)
				}
				restarted, err := New()
				if err != nil {
					t.Fatal(err)
				}
				defer restarted.Stop()
				rawService, ok := restarted.Services.Get("scheduler")
				if !ok || !rawService.(*isolatedSchedulerService).Available() {
					t.Fatal("scheduler unavailable after repair and restart")
				}
			}
		})
	}
}
