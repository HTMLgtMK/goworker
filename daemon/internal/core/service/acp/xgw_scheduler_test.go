//go:build unix

package acp

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
	xgw "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

type scheduleWireExecutor struct{}

func (scheduleWireExecutor) ValidateSession(context.Context, string) error { return nil }
func (scheduleWireExecutor) Submit(context.Context, scheduler.Execution) (scheduler.RunHandle, error) {
	return nil, scheduler.ErrBusy
}
func (scheduleWireExecutor) Recover(context.Context, scheduler.Execution) (string, scheduler.RunResult, error) {
	return "", scheduler.RunResult{}, errors.New("not found")
}

type scheduleWireSource struct {
	*fakeRunControl
	s *scheduler.Service
}

func (s *scheduleWireSource) Scheduler() *scheduler.Service { return s.s }

func TestScheduleACPWireLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := scheduler.New(t.TempDir(), scheduleWireExecutor{}, nil)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	src := &scheduleWireSource{fakeRunControl: newFakeRunControl(), s: s}
	serverEnd, clientEnd := net.Pipe()
	h := NewFrontendHandlerFactory(func(*model.Context, string) error { return nil }, nil, src, NewSessionGate())().(*FrontendHandler)
	server, err := aiacp.NewServer(serverEnd, h, append(frontendSessionLifecycleOptions(h), aiacp.WithAgentCapability(xgw.XGWorkerCapability{}))...)
	if err != nil {
		t.Fatal(err)
	}
	registerXGWMethods(server, h)
	server.Start()
	defer server.Close()
	client, err := aiacp.NewClient("schedule-wire", clientEnd, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err = client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var caps xgw.CapabilitiesResult
	if err = client.Call(ctx, xgw.MethodCapabilities, nil, &caps); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"create", "list", "get", "update", "pause", "resume", "delete", "run-now", "executions"} {
		if m := "x-goworker/cron/" + action; !slices.Contains(caps.Methods, m) {
			t.Fatalf("missing %s", m)
		}
		if m := "x-goworker/schedule/" + action; slices.Contains(caps.Methods, m) {
			t.Fatalf("obsolete method still advertised: %s", m)
		}
	}
	var created struct {
		SessionID string `json:"sessionId"`
	}
	if err = client.Call(ctx, "session/new", map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}, &created); err != nil {
		t.Fatal(err)
	}
	sid := created.SessionID
	if sid == "" {
		t.Fatal("missing session")
	}
	def := xgw.ScheduleDefinition{Name: "test", Prompt: "check weather", Trigger: xgw.ScheduleTrigger{Type: "once", At: time.Now().Add(time.Hour).UTC(), Timezone: "Asia/Shanghai"}}
	var v xgw.ScheduleInfo
	if err = client.Call(ctx, xgw.MethodCronCreate, xgw.ScheduleCreateParams{SessionID: "other", Definition: def}, &v); err == nil {
		t.Fatal("unauthorized target accepted")
	}
	if err = client.Call(ctx, xgw.MethodCronCreate, xgw.ScheduleCreateParams{SessionID: sid, Definition: def}, &v); err != nil {
		t.Fatal(err)
	}
	if v.ID == "" || v.SessionID != sid || v.Revision != 1 || v.Trigger.Timezone != "" {
		t.Fatal(v)
	}
	var list xgw.ScheduleListResult
	if err = client.Call(ctx, xgw.MethodCronList, xgw.ScheduleListParams{SessionID: sid}, &list); err != nil || len(list.Schedules) != 1 {
		t.Fatal(list, err)
	}
	ref := xgw.ScheduleRefParams{SessionID: sid, ScheduleID: v.ID}
	if err = client.Call(ctx, xgw.MethodCronPause, xgw.ScheduleMutationParams{ScheduleRefParams: ref, ExpectedRevision: 99}, &v); err == nil {
		t.Fatal("stale revision accepted")
	}
	if err = client.Call(ctx, xgw.MethodCronPause, xgw.ScheduleMutationParams{ScheduleRefParams: ref, ExpectedRevision: 1}, &v); err != nil || v.Enabled || v.Revision != 2 {
		t.Fatal(v, err)
	}
	if err = client.Call(ctx, xgw.MethodCronResume, xgw.ScheduleMutationParams{ScheduleRefParams: ref, ExpectedRevision: 2}, &v); err != nil || !v.Enabled {
		t.Fatal(v, err)
	}
	var e xgw.ScheduleExecutionInfo
	if err = client.Call(ctx, xgw.MethodCronRunNow, xgw.ScheduleRunNowParams{ScheduleRefParams: ref, RequestID: "now"}, &e); err != nil || e.ID == "" {
		t.Fatal(e, err)
	}
	var repeat xgw.ScheduleExecutionInfo
	if err = client.Call(ctx, xgw.MethodCronRunNow, xgw.ScheduleRunNowParams{ScheduleRefParams: ref, RequestID: "now"}, &repeat); err != nil || repeat.ID != e.ID {
		t.Fatal(repeat, err)
	}
	var es xgw.ScheduleExecutionsResult
	if err = client.Call(ctx, xgw.MethodCronExecutions, ref, &es); err != nil || len(es.Executions) != 1 {
		t.Fatal(es, err)
	}
}
