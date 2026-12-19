package memory_test

import (
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

func TestAuthorityIssuesSeparatedImmutableRunAndManagementGrants(t *testing.T) {
	var unknown memory.ACPTransportGrant
	if unknown.AllowsMemoryRead() || unknown.AllowsManagement() || unknown.AllowsEvidence() {
		t.Fatal("unknown transport grant must deny every memory permission")
	}
	local := memory.NewLocalUnixACPTransportGrant()
	pipe := memory.NewOwnedPipeACPTransportGrant()
	if !local.AllowsMemoryRead() || !local.AllowsManagement() || !local.AllowsEvidence() ||
		!pipe.AllowsMemoryRead() || !pipe.AllowsManagement() || !pipe.AllowsEvidence() {
		t.Fatal("host-owned trusted transports should receive explicit memory permissions")
	}
	authority, err := memory.NewAuthority("owner-test")
	if err != nil {
		t.Fatal(err)
	}
	run := authority.IssueRunGrant("session-canonical", "incarnation-a", memory.EvidenceSourceACP, true)
	if !authority.AllowsRecall(run, "session-canonical") || !authority.AllowsEvidence(run, "session-canonical") {
		t.Fatal("enabled admitted run grant should allow recall and evidence")
	}
	if authority.AllowsRecall(run, "another-session") {
		t.Fatal("run grant must not allow cross-session recall")
	}

	paused := authority.IssueRunGrant("session-canonical", "incarnation-a", memory.EvidenceSourceACP, false)
	if authority.AllowsRecall(paused, "session-canonical") || authority.AllowsEvidence(paused, "session-canonical") {
		t.Fatal("paused admission must not receive recall or evidence rights")
	}
	if !authority.AllowsEvidence(run, "session-canonical") {
		t.Fatal("later paused admission must not revoke an earlier immutable grant")
	}

	management := authority.IssueManagementGrant()
	if !authority.AllowsManagement(management) || authority.AllowsRecall(paused, "session-canonical") {
		t.Fatal("management grant must remain distinct from run grants")
	}
	other, err := memory.NewAuthority("owner-test")
	if err != nil {
		t.Fatal(err)
	}
	if other.AllowsManagement(management) || other.AllowsEvidence(run, "session-canonical") {
		t.Fatal("grants must be bound to their issuing authority")
	}
}
