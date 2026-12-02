package agentcontrol

import (
	"fmt"
	"sync"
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

func TestAcquireIfFreeConcurrent(t *testing.T) {
	var registry LeaseRegistry
	var wg sync.WaitGroup
	wins := make(chan string, 32)
	for i := 0; i < cap(wins); i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if registry.AcquireIfFree("session", id) {
				wins <- id
			}
		}(fmt.Sprint(i))
	}
	wg.Wait()
	close(wins)
	var winners []string
	for id := range wins {
		winners = append(winners, id)
	}
	if len(winners) != 1 || !registry.Hold("session", winners[0]) {
		t.Fatalf("winners: %v", winners)
	}
	if !registry.AcquireIfFree("session", winners[0]) {
		t.Fatal("holder cannot reacquire")
	}
	if registry.AcquireIfFree("session", "") {
		t.Fatal("empty client acquired lease")
	}
}
