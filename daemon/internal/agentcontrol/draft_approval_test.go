package agentcontrol

import (
	"testing"

	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestDraftApprovalModeFollowsOnlyCreatedSession(t *testing.T) {
	var b SessionBinding
	if !b.SetDraftApprovalMode(session.ApprovalModeAuto) {
		t.Fatal("cannot set draft")
	}
	b.Set("created")
	if b.Draft().ApprovalMode != "" {
		t.Fatal("creation did not clear draft")
	}
	b.Set("other")
	if b.Draft().ApprovalMode != "" {
		t.Fatal("preference leaked across sessions")
	}
	b.Set("")
	b.SetDraftApprovalMode(session.ApprovalModeManual)
	b.Set("")
	if b.Draft().ApprovalMode != "" {
		t.Fatal("new draft did not reset preference")
	}
}
