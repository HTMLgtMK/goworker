//go:build unix

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
)

func TestSubscribeSessionHistoryAtRunBoundary(t *testing.T) {
	pv := &gatedProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := newPersistedPlugin(t, pv)
	id := p.CurrentSessionID()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := p.SubmitRun(id, runtimeagent.RunRequest{Input: core.TextInput("history boundary")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-pv.started:
	case <-ctx.Done():
		t.Fatal("run did not start")
	}
	// A canceled history load must not wait indefinitely for the active run.
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	_, res, err := p.SubscribeSessionHistory(short, id)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || res.Subscription != nil {
		t.Fatal("busy replay cancellation", res, err)
	}
	type result struct {
		history []core.Message
		attach  agentcontrol.AttachResult
		err     error
	}
	done := make(chan result, 1)
	go func() {
		history, attach, err := p.SubscribeSessionHistory(ctx, id)
		done <- result{history, attach, err}
	}()
	close(pv.release)
	if r, err := first.Wait(ctx); err != nil || r.State != runtimeagent.RunCompleted {
		t.Fatal(r, err)
	}
	var snap result
	select {
	case snap = <-done:
	case <-ctx.Done():
		t.Fatal("history snapshot stuck")
	}
	if snap.err != nil {
		t.Fatal(snap.err)
	}
	defer snap.attach.Subscription.Close()
	var user, answer bool
	for _, m := range snap.history {
		user = user || m.Role == "user" && m.Content == "history boundary"
		answer = answer || m.Role == "assistant" && m.Content == "bg-gated"
	}
	if !user || !answer || snap.attach.StartSeq == 0 {
		t.Fatalf("snapshot missing run: %+v", snap.history)
	}
	second, err := p.SubmitRun(id, runtimeagent.RunRequest{Input: core.TextInput("after snapshot")}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case ev, ok := <-snap.attach.Subscription.Events():
			if !ok {
				t.Fatal("subscription closed")
			}
			if ev.Seq == 0 {
				continue
			}
			if ev.Seq <= snap.attach.StartSeq || ev.RunID != second.RunID {
				t.Fatalf("historical run replayed or cursor gap: %+v", ev)
			}
			if ev.Type == session.EventRunFinished {
				if r, err := second.Wait(ctx); err != nil || r.State != runtimeagent.RunCompleted {
					t.Fatal(r, err)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("live run not delivered")
		}
	}
}
