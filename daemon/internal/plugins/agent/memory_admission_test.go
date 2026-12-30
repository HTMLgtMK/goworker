package service

import (
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestMemoryRunGrantAdmissionSnapshotsModeAndAuthority(t *testing.T) {
	repo, err := session.OpenRepository(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	store, err := repo.Create(t.Context(), session.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := store.SessionID()
	manager := runtimeagent.NewSessionManager()
	runtime := runtimeagent.NewSessionRuntime(store.SessionID(), runtimeagent.NewSession(runtimeagent.SessionDeps{Store: store}))
	if err := manager.Register(runtime); err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	plugin := &AgentPlugin{manager: manager, repo: repo}
	authority, err := memory.NewAuthority("owner-bound-fixture")
	if err != nil {
		t.Fatal(err)
	}
	enabled := true
	if err := plugin.BindMemoryAuthority(authority, func() bool { return enabled }, nil); err != nil {
		t.Fatal(err)
	}
	trusted := memory.NewLocalUnixACPTransportGrant()
	queued := plugin.admitMemoryRunGrant(sessionID, trusted)
	if !authority.AllowsEvidence(queued, sessionID) {
		t.Fatal("enabled admission did not receive owner-bound run grant")
	}
	enabled = false
	paused := plugin.admitMemoryRunGrant(sessionID, trusted)
	if authority.AllowsRecall(paused, sessionID) || authority.AllowsEvidence(paused, sessionID) {
		t.Fatal("paused admission received run memory rights")
	}
	if !authority.AllowsEvidence(queued, sessionID) {
		t.Fatal("pause revoked a grant captured by an earlier pending run")
	}
	enabled = true
	reenabled := plugin.admitMemoryRunGrant(sessionID, trusted)
	if !authority.AllowsEvidence(reenabled, sessionID) {
		t.Fatal("re-enabled admission did not receive a new run grant")
	}
	unknown := plugin.admitMemoryRunGrant(sessionID, memory.ACPTransportGrant{})
	if authority.AllowsRecall(unknown, sessionID) || authority.AllowsEvidence(unknown, sessionID) {
		t.Fatal("unknown transport received a memory grant")
	}
}
