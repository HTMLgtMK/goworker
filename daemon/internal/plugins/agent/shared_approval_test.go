package service

import (
	"context"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

func TestSharedControllersRunAdmissionAndIdempotency(t *testing.T) {
	provider := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, provider)
	sid := p.CurrentSessionID()
	type result struct {
		id  string
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, client := range []string{"a", "b"} {
		go func() {
			<-start
			id, _, err := p.StartRun(sid, client, "same input", "same-request", model.RunToolOptions{})
			results <- result{id: id, err: err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.id == "" || first.id != second.id {
		t.Fatalf("idempotent starts = %+v, %+v", first, second)
	}
	select {
	case <-provider.started:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not start")
	}
	if _, _, err := p.StartRun(sid, "b", "different input", "different-request", model.RunToolOptions{}); err == nil {
		t.Fatal("second active run accepted")
	}
	if _, _, err := p.StartRun(sid, "b", "different input", "same-request", model.RunToolOptions{}); err == nil {
		t.Fatal("conflicting request ID accepted")
	}
	close(provider.release)
}

func TestSharedControllersResolveApprovalOnlyOnce(t *testing.T) {
	p := newPersistedPlugin(t, &gatedProvider{started: make(chan struct{}), release: make(chan struct{})})
	sid := p.CurrentSessionID()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan hitl.Decision, 1)
	go func() {
		result <- p.manager.Approvals().Wait(ctx, sid, "run", &hitl.InterruptRequest{
			ID: "shared-approval", ToolName: "bash", CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Minute),
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := p.manager.ApprovalOwner("shared-approval"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("approval was not registered")
		}
		time.Sleep(time.Millisecond)
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, client := range []string{"a", "b"} {
		go func() {
			<-start
			errs <- p.ResolveApproval(sid, client, "shared-approval", hitl.Decision{Type: hitl.DecisionApprove})
		}()
	}
	close(start)
	successes := 0
	for range 2 {
		if <-errs == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("accepted %d approval responses, want one", successes)
	}
	select {
	case decision := <-result:
		if decision.Type != hitl.DecisionApprove || decision.InterruptID != "shared-approval" {
			t.Fatalf("decision = %+v", decision)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("approval not delivered")
	}
}
