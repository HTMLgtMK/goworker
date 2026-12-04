package stdin

import (
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

type draftCreator struct {
	model.BoundSessionSource
	fail bool
	got  agentcontrol.SessionDraft
}

func (d *draftCreator) CreateBoundSessionFromDraft(_, _ string, draft agentcontrol.SessionDraft) (string, error) {
	d.got = draft
	if d.fail {
		return "", errors.New("cannot initialize")
	}
	return "one", nil
}

func TestDraftCreationPreservesOptionsOnFailure(t *testing.T) {
	cfg := config.Default()
	e := engine.NewEngine(cfg, cfg.ToRuntime(), nil)
	creator := &draftCreator{fail: true}
	if err := e.RegisterCapability(model.SessionSourceCapability, creator); err != nil {
		t.Fatal(err)
	}
	f := NewStdinFrontend(e, &cfg.Frontend.Stdin)
	f.binding.SetDraftApprovalMode(session.ApprovalModeAuto)
	if err := f.createDraftSession(); err == nil {
		t.Fatal("creation should fail")
	}
	if f.binding.Get() != "" || f.binding.Draft().ApprovalMode != session.ApprovalModeAuto {
		t.Fatal("failure lost draft")
	}
	creator.fail = false
	if err := f.createDraftSession(); err != nil {
		t.Fatal(err)
	}
	if creator.got.ApprovalMode != session.ApprovalModeAuto || f.binding.Get() != "one" || f.binding.Draft().ApprovalMode != "" {
		t.Fatal("draft was not applied and cleared")
	}
}
