package core

import (
	"context"
	"reflect"
	"testing"
)

type lifecycleTestHook struct {
	name  string
	start func(context.Context, LifecycleEvent) (context.Context, func(LifecycleResult))
}

func (h lifecycleTestHook) Name() string { return h.name }
func (h lifecycleTestHook) OnLifecycleStart(c context.Context, e LifecycleEvent) (context.Context, func(LifecycleResult)) {
	return h.start(c, e)
}

type fixtureKey string

func TestLifecyclePreservesParentAndClosesReverseOrderOnce(t *testing.T) {
	parent, cancel := context.WithCancel(context.WithValue(t.Context(), fixtureKey("authority"), "trusted"))
	defer cancel()
	var order []string
	mws := []Middleware{
		lifecycleTestHook{"one", func(ctx context.Context, _ LifecycleEvent) (context.Context, func(LifecycleResult)) {
			order = append(order, "start-one")
			// Even an accidentally unrelated returned context cannot discard
			// the manager's cancellation or private context values.
			return context.WithValue(context.Background(), fixtureKey("one"), "value"), func(LifecycleResult) { order = append(order, "end-one") }
		}},
		lifecycleTestHook{"two", func(ctx context.Context, _ LifecycleEvent) (context.Context, func(LifecycleResult)) {
			if ctx.Value(fixtureKey("one")) != "value" || ctx.Value(fixtureKey("authority")) != "trusted" {
				t.Fatal("missing context values")
			}
			order = append(order, "start-two")
			return ctx, func(LifecycleResult) { order = append(order, "end-two"); panic("optional hook failed") }
		}},
	}
	ctx, end := BeginLifecycle(parent, mws, LifecycleEvent{Phase: LifecycleToolCall})
	cancel()
	if ctx.Err() != context.Canceled || ctx.Value(fixtureKey("authority")) != "trusted" {
		t.Fatal("scope changed cancellation/authority")
	}
	end(LifecycleResult{Outcome: OutcomeCancelled})
	end(LifecycleResult{Outcome: OutcomeSuccess})
	want := []string{"start-one", "start-two", "end-two", "end-one"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
}

func TestLifecycleNoMiddlewareIsIdentity(t *testing.T) {
	ctx := t.Context()
	child, end := BeginLifecycle(ctx, nil, LifecycleEvent{Phase: LifecycleModelInput})
	if child != ctx {
		t.Fatal("no middleware changed context")
	}
	end(LifecycleResult{Outcome: OutcomeSuccess})
}
