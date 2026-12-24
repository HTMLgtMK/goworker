//go:build unix

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	"github.com/tinguo/goworker/daemon/internal/scheduler"
)

func TestUnavailableSchedulerPreservesSessionTargetsAndOrdinaryRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	provider := fixedProvider{content: "ordinary reply"}
	p := newPersistedPlugin(t, provider)
	emptyTarget := newPersistedSession(t, p, provider)
	current := newPersistedSession(t, p, provider)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "state.json"), []byte("{invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	s := scheduler.New(dir, p, p.SchedulerUpdated)
	p.SetScheduler(s)
	if err := s.Start(); err == nil {
		t.Fatal("corrupt scheduler unexpectedly started")
	}
	defer s.Stop()

	p.cleanupEmptySession(ctx, emptyTarget)
	assertSessionDirectory(t, p, emptyTarget, true)
	for _, tool := range p.collectTools(nil, runtimeagent.ToolCollectionOptions{DisableDefaultTools: true}) {
		if strings.HasPrefix(tool.Name, "cron_") {
			t.Fatalf("unavailable tool advertised: %s", tool.Name)
		}
	}
	binding := &agentcontrol.SessionBinding{}
	cliCtx := agentcontrol.WithCLISecurityClientID(agentcontrol.WithBinding(ctx, binding), "cli")
	if err := p.handleCron(model.NewContext(cliCtx, func(string) {}, nil, nil)); !errors.Is(err, scheduler.ErrUnavailable) {
		t.Fatalf("/cron did not surface unavailable state: %v", err)
	}

	h, err := p.SubmitRun(current, runtimeagent.RunRequest{Input: core.TextInput("ordinary prompt")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Wait(ctx); err != nil || got.State != runtimeagent.RunCompleted {
		t.Fatal(got, err)
	}
}
