//go:build unix

package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

func TestCronCommandLifecycle(t *testing.T) {
	cfg := config.Default()
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	p := NewPlugin(cfg.ToRuntime(), runtimeconfig.Paths{})
	if err := eng.Register(p); err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) {
		return fixedProvider{content: "cron command reply"}, nil
	}
	p.deps.TitleStore = nil
	s := scheduler.New(t.TempDir(), p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()

	binding := &agentcontrol.SessionBinding{}
	ctx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(context.Background(), binding), "cli")
	var output strings.Builder
	call := func(line string) (string, error) {
		output.Reset()
		err := eng.Eval(model.NewContext(ctx, func(v string) { output.WriteString(v) }, nil, nil), line)
		return output.String(), err
	}
	if out, err := call("/cron"); err != nil || !strings.Contains(out, "No active session") {
		t.Fatal(out, err)
	}
	sid, err := p.CreateBoundSessionForConnection("", "cli")
	if err != nil {
		t.Fatal(err)
	}
	binding.Set(sid)
	v, err := s.Create(ctx, scheduler.Definition{Name: "probe", SessionID: sid, Prompt: "probe", Trigger: scheduler.Trigger{Type: "cron", Expression: "0 3 1 1 *", Timezone: "Asia/Shanghai"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"/cron", "/cron list", "/cron show " + v.ID} {
		if out, err := call(line); err != nil || !strings.Contains(out, v.ID) || !strings.Contains(out, "probe") {
			t.Fatal(line, out, err)
		}
	}
	if _, err := call("/cron pause " + v.ID + " 99"); !errors.Is(err, scheduler.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := call("/cron pause " + v.ID); err != nil {
		t.Fatal(err)
	}
	if paused, err := s.Get(sid, v.ID); err != nil || paused.Enabled {
		t.Fatal(paused, err)
	}
	if _, err := call("/cron resume " + v.ID + " 2"); err != nil {
		t.Fatal(err)
	}
	if out, err := call("/cron run " + v.ID); err != nil || !strings.Contains(out, "\"state\": \"pending\"") {
		t.Fatal(out, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		history, err := s.Executions(sid, v.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(history) == 1 && history[0].State.Terminal() {
			if history[0].State != scheduler.Completed {
				t.Fatal(history)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("run-now did not complete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if out, err := call("/cron history " + v.ID); err != nil || !strings.Contains(out, "completed") {
		t.Fatal(out, err)
	}
	other, err := p.CreateBoundSessionForConnection("", "other")
	if err != nil {
		t.Fatal(err)
	}
	binding.Set(other)
	if _, err := call("/cron delete " + v.ID); !errors.Is(err, scheduler.ErrNotFound) {
		t.Fatal(err)
	}
	binding.Set(sid)
	if _, err := call("/cron delete " + v.ID); err != nil {
		t.Fatal(err)
	}
	if out, err := call("/cron history " + v.ID); err != nil || !strings.Contains(out, "completed") {
		t.Fatal(out, err)
	}
	if out, err := call("/cron list"); err != nil || !strings.Contains(out, "No scheduled tasks") {
		t.Fatal(out, err)
	}
	if err := eng.Eval(model.NewContext(agentcontrol.WithBinding(context.Background(), binding), func(string) {}, nil, nil), "/cron list"); err == nil {
		t.Fatal("untrusted caller accepted")
	}
}
