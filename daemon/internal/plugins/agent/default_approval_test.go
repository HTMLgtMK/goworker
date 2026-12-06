package service

import (
	"os"
	"path/filepath"
	"testing"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	appconfig "github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestEffectiveDefaultApprovalMode(t *testing.T) {
	for _, tc := range []struct {
		configured string
		want       session.ApprovalMode
		wantErr    bool
	}{
		{"", session.ApprovalModeManual, false},
		{"manual", session.ApprovalModeManual, false},
		{"auto", session.ApprovalModeAuto, false},
		{"invalid", "", true},
	} {
		t.Run(tc.configured, func(t *testing.T) {
			p := NewPlugin(&runtimeconfig.Config{Session: runtimeconfig.SessionConfig{DefaultApprovalMode: tc.configured}}, runtimeconfig.Paths{})
			got, err := p.DefaultApprovalMode()
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("mode = %q, error = %v; want %q, error = %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestNewSessionApprovalDefaultAndDraftOverride(t *testing.T) {
	cfg := &runtimeconfig.Config{Session: runtimeconfig.SessionConfig{Enabled: true, Dir: t.TempDir(), DefaultApprovalMode: "auto"}}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	t.Cleanup(func() { _ = p.Stop() })

	if got, err := p.DefaultApprovalMode(); err != nil || got != session.ApprovalModeAuto {
		t.Fatalf("default mode = %q, error = %v", got, err)
	}
	id, err := p.CreateBoundSession("")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("default mode = %q", got)
	}
	manualID, err := p.CreateBoundSessionFromDraft("", "manual-cli", agentcontrol.SessionDraft{ApprovalMode: session.ApprovalModeManual})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(manualID).Session().SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("manual draft override = %q", got)
	}
	cfg.Session.DefaultApprovalMode = "manual"
	if got, err := p.DefaultApprovalMode(); err != nil || got != session.ApprovalModeManual {
		t.Fatalf("updated default mode = %q, error = %v", got, err)
	}
	if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("existing mode changed: %q", got)
	}
	id2, err := p.CreateBoundSessionFromDraft("", "cli", agentcontrol.SessionDraft{ApprovalMode: session.ApprovalModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id2).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("draft override = %q", got)
	}
	id3, err := p.CreateBoundSessionFromDraft("", "cli-2", agentcontrol.SessionDraft{})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id3).Session().SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("draft default = %q", got)
	}
}

func TestTransactionalDraftModePersistenceAndRollback(t *testing.T) {
	cfg := &runtimeconfig.Config{Session: runtimeconfig.SessionConfig{Enabled: true, Dir: t.TempDir(), DefaultApprovalMode: "manual"}}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	id, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "creator", agentcontrol.SessionDraft{ApprovalMode: session.ApprovalModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("initial mode = %q", got)
	}
	rolledID, rollback, err := p.CreateBoundSessionWithRollbackFromDraft("", "creator", agentcontrol.SessionDraft{ApprovalMode: session.ApprovalModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if err := rollback(); err != nil {
		t.Fatal(err)
	}
	if p.RouteSession(rolledID) != nil {
		t.Fatal("rolled-back session still routable")
	}
	if _, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "creator", agentcontrol.SessionDraft{ApprovalMode: "invalid"}); err == nil {
		t.Fatal("invalid draft accepted")
	}
	if _, _, err := p.CreateBoundSessionWithRollbackFromDraft("", "", agentcontrol.SessionDraft{}); err == nil {
		t.Fatal("missing connection accepted")
	}
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	restored := NewPlugin(cfg, runtimeconfig.Paths{})
	restored.startSession()
	t.Cleanup(func() { _ = restored.Stop() })
	if err := restored.LoadBoundSession(id, ""); err != nil {
		t.Fatal(err)
	}
	if got := restored.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("restored mode = %q", got)
	}
	if err := restored.LoadBoundSession(rolledID, ""); err == nil {
		t.Fatal("rolled-back session persisted")
	}
}

func TestDefaultApprovalPersistsAcrossReload(t *testing.T) {
	cfg := &runtimeconfig.Config{Session: runtimeconfig.SessionConfig{Enabled: true, Dir: t.TempDir(), DefaultApprovalMode: "auto"}}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	id, err := p.CreateBoundSession("")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(); err != nil {
		t.Fatal(err)
	}
	cfg.Session.DefaultApprovalMode = "manual"
	restored := NewPlugin(cfg, runtimeconfig.Paths{})
	restored.startSession()
	t.Cleanup(func() { _ = restored.Stop() })
	if err := restored.LoadBoundSession(id, ""); err != nil {
		t.Fatal(err)
	}
	if got := restored.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("restored mode = %q", got)
	}
}

func TestSetDefaultApprovalPersistsAndOnlyAffectsNewSessions(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("GOWORKER_CONFIG_DIR", dir)
	cfg := appconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	e := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	p := NewPlugin(e.ConfigSnapshot(), runtimeconfig.Paths{})
	p.hub = &model.Hub{ConfigSnapshot: e.ConfigSnapshot, UpdateConfig: e.UpdateConfig}
	p.startSession()
	t.Cleanup(func() { _ = p.Stop() })
	old, err := p.CreateBoundSession("")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.SetDefaultApprovalMode(session.ApprovalModeAuto); err != nil || got != session.ApprovalModeAuto {
		t.Fatalf("set = %q, %v", got, err)
	}
	loaded := appconfig.Load(appconfig.DefaultPath())
	if loaded == nil || loaded.Session.DefaultApprovalMode != "auto" {
		t.Fatalf("persisted config = %#v", loaded)
	}
	id, err := p.CreateBoundSession("")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAuto {
		t.Fatalf("new session = %q", got)
	}
	if got := p.RouteSession(old).Session().SecurityState().ApprovalMode; got != session.ApprovalModeManual {
		t.Fatalf("old session = %q", got)
	}
	if got, err := p.SetDefaultApprovalMode(session.ApprovalModeAcceptEdits); err != nil || got != session.ApprovalModeAcceptEdits {
		t.Fatalf("set accept_edits default = %q, %v", got, err)
	}
	id, err = p.CreateBoundSession("")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != session.ApprovalModeAcceptEdits {
		t.Fatalf("new session with accept_edits default = %q", got)
	}
	loaded = appconfig.Load(appconfig.DefaultPath())
	if loaded == nil || loaded.Session.DefaultApprovalMode != "accept_edits" {
		t.Fatalf("accept_edits default not persisted: %#v", loaded)
	}
	if _, err := p.SetDefaultApprovalMode("invalid"); err == nil {
		t.Fatal("accepted invalid mode")
	}
	// Force the next atomic rename to fail without relying on OS permission behavior.
	if err := os.Remove(appconfig.DefaultPath()); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "config.yaml"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SetDefaultApprovalMode(session.ApprovalModeManual); err == nil {
		t.Fatal("write failure accepted")
	}
	if got, err := p.DefaultApprovalMode(); err != nil || got != session.ApprovalModeAcceptEdits {
		t.Fatalf("mode after failed write = %q, %v", got, err)
	}
}

func TestSetDefaultApprovalUnavailable(t *testing.T) {
	p := NewPlugin(&runtimeconfig.Config{}, runtimeconfig.Paths{})
	if p.DefaultApprovalModeWriteAvailable() {
		t.Fatal("write unexpectedly available")
	}
	if _, err := p.SetDefaultApprovalMode(session.ApprovalModeAuto); err == nil {
		t.Fatal("write unexpectedly succeeded")
	}
}

func TestInMemoryDraftApprovalDefaultAndOverride(t *testing.T) {
	cfg := &runtimeconfig.Config{Session: runtimeconfig.SessionConfig{DefaultApprovalMode: "auto"}}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	t.Cleanup(func() { _ = p.Stop() })
	for _, tc := range []struct {
		draft agentcontrol.SessionDraft
		want  session.ApprovalMode
	}{
		{agentcontrol.SessionDraft{}, session.ApprovalModeAuto},
		{agentcontrol.SessionDraft{ApprovalMode: session.ApprovalModeManual}, session.ApprovalModeManual},
	} {
		id, err := p.CreateBoundSessionFromDraft("", "cli", tc.draft)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.RouteSession(id).Session().SecurityState().ApprovalMode; got != tc.want {
			t.Fatalf("mode = %q, want %q", got, tc.want)
		}
	}
	if _, err := p.CreateBoundSessionFromDraft("", "cli", agentcontrol.SessionDraft{ApprovalMode: "bogus"}); err == nil {
		t.Fatal("invalid draft accepted")
	}
}
