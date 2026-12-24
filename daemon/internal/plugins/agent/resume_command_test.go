//go:build unix

package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestResumeCommandListSelectAndRelease(t *testing.T) {
	cfg := config.Default()
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	eng := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	p := NewPlugin(cfg.ToRuntime(), runtimeconfig.Paths{})
	if err := eng.Register(p); err != nil {
		t.Fatal(err)
	}
	defer p.Stop()
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return fixedProvider{content: "saved reply"}, nil }
	p.deps.TitleStore = nil
	ctx := context.Background()
	seed := func(label string) string {
		t.Helper()
		id, err := p.CreateBoundSessionForConnection("", "setup")
		if err != nil {
			t.Fatal(err)
		}
		h, err := p.SubmitRun(id, runtimeagent.RunRequest{Input: core.TextInput(label)}, runtimeagent.RunCallbacks{})
		if err != nil {
			t.Fatal(err)
		}
		if res, err := h.Wait(ctx); err != nil || res.State != runtimeagent.RunCompleted {
			t.Fatal(res, err)
		}
		p.UnbindConnectionSession("setup", id)
		return id
	}
	a, b, c := seed("history-a"), seed("history-b"), seed("history-c")
	if err := p.ArchiveSession(c, "setup"); err != nil {
		t.Fatal(err)
	}
	binding := &agentcontrol.SessionBinding{}
	binding.SetDraftApprovalMode("auto")
	cliCtx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(ctx, binding), "cli")
	call := func(command string) (string, error) {
		var out strings.Builder
		err := eng.Eval(model.NewContext(cliCtx, func(s string) { out.WriteString(s) }, nil, nil), command)
		return out.String(), err
	}
	for _, cmd := range []string{"/resume", "/resume list"} {
		out, err := call(cmd)
		if err != nil || !strings.Contains(out, a) || !strings.Contains(out, b) || !strings.Contains(out, c) || strings.Contains(out, "archived; read-only") || !strings.Contains(out, "SESSION ID") || !strings.Contains(out, "UPDATED") {
			t.Fatal(out, err)
		}
		if binding.Get() != "" || binding.Draft().ApprovalMode != "auto" || len(p.control.SessionBindings(a)) != 0 || len(p.ListSessions()) != 3 {
			t.Fatal("list changed draft or selected a session")
		}
	}
	if _, err := call("/resume " + a); err != nil {
		t.Fatal(err)
	}
	if binding.Get() != a || len(p.control.SessionBindings(a)) != 1 || binding.Draft().ApprovalMode != "" {
		t.Fatal("first resume did not bind existing session")
	}
	if out, err := call("/history"); err != nil || !strings.Contains(out, "history-a") {
		t.Fatal(out, err)
	}
	if _, err := call("/resume"); err != nil || binding.Get() != a {
		t.Fatal(err, "list changed bound session")
	}
	for _, cmd := range []string{"/resume unknown-session", "/resume " + c, "/resume " + a + " " + b} {
		if _, err := call(cmd); err == nil {
			t.Fatal("unexpected success", cmd)
		}
		if binding.Get() != a || len(p.control.SessionBindings(a)) != 1 || len(p.control.SessionBindings(c)) != 0 {
			t.Fatal("failed selection changed references", cmd)
		}
	}
	if _, err := call("/resume " + b); err != nil {
		t.Fatal(err)
	}
	if binding.Get() != b || len(p.control.SessionBindings(a)) != 0 || len(p.control.SessionBindings(b)) != 1 {
		t.Fatal("switch leaked previous reference")
	}
	if out, err := call("/history"); err != nil || !strings.Contains(out, "history-b") || strings.Contains(out, "history-a") {
		t.Fatal(out, err)
	}
	if _, err := call("/resume " + a); err != nil {
		t.Fatal(err)
	}
	if out, err := call("/history"); err != nil || !strings.Contains(out, "history-a") {
		t.Fatal(out, err)
	}
	if out, err := call("/resume " + a); err != nil || !strings.Contains(out, "already selected") {
		t.Fatal(out, err)
	}
	cancelCtx, cancel := context.WithCancel(cliCtx)
	cancel()
	if err := eng.Eval(model.NewContext(cancelCtx, func(string) {}, nil, nil), "/resume "+b); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled resume", err)
	}
	if binding.Get() != a || len(p.control.SessionBindings(b)) != 0 {
		t.Fatal("cancelled switch changed reference")
	}
	if err := eng.Eval(model.NewContext(agentcontrol.WithBinding(ctx, binding), func(string) {}, nil, nil), "/resume "+b); err == nil {
		t.Fatal("non CLI selection accepted")
	}
	p.ReleaseConnection("cli")
}

func TestResumeUpdatedAt(t *testing.T) {
	year := time.Now().In(time.FixedZone("CST", 8*3600)).Year()
	for _, tc := range []struct{ input, want string }{
		{time.Date(year, 11, 23, 19, 5, 13, 0, time.FixedZone("CST", 8*3600)).Format(time.RFC3339), "11-23 19:05"},
		{"2000-01-02T03:04:05+08:00", "00-01-02 03:04"},
		{"bad", "-"},
	} {
		if got := resumeUpdatedAt(tc.input); got != tc.want {
			t.Errorf("%q: got %q want %q", tc.input, got, tc.want)
		}
	}
}
