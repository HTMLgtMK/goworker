package dispatch

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

func TestInteractionManager_RequestDefaultsAndQueries(t *testing.T) {
	store := task.NewMemoryInteractionStore()
	manager := NewInteractionManager(store)
	if manager.Store() != store {
		t.Fatal("Store() must expose the underlying repository")
	}
	blank := task.Interaction{TaskID: "task_1", ExecutionID: "exec_1", Type: task.InteractionUserInput}
	created, err := manager.Request(&blank)
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if created.ID == "" || created.Status != task.InteractionPending || created.Version != 1 || created.CreatedAt.IsZero() {
		t.Fatalf("Request defaults = %+v", created)
	}
	if dup, err := manager.Request(&task.Interaction{TaskID: "task_1", ExecutionID: "exec_1", Type: task.InteractionReview}); !errors.Is(err, task.ErrTooManyPendingInteractions) {
		t.Fatalf("second pending for same execution = %+v err=%v", dup, err)
	}
	if got, ok := manager.Get(created.ID); !ok || got.ID != created.ID {
		t.Fatalf("Get = %+v ok=%v", got, ok)
	}
	if pending := manager.PendingByTask("task_1"); len(pending) != 1 || pending[0].ID != created.ID {
		t.Fatalf("PendingByTask = %+v", pending)
	}
	if pending := manager.PendingByExecution("exec_1"); len(pending) != 1 || pending[0].ID != created.ID {
		t.Fatalf("PendingByExecution = %+v", pending)
	}
	if list := manager.List(); len(list) != 1 {
		t.Fatalf("List = %+v", list)
	}
	if byTask := manager.ListByTask("task_1"); len(byTask) != 1 {
		t.Fatalf("ListByTask = %+v", byTask)
	}
	single, err := manager.SinglePendingByTask("task_1", task.InteractionUserInput)
	if err != nil || single.ID != created.ID {
		t.Fatalf("SinglePendingByTask = %+v err=%v", single, err)
	}
	if _, err := manager.SinglePendingByTask("task_1", task.InteractionApproval); err == nil {
		t.Fatal("SinglePendingByTask must fail when no matching pending interaction")
	}
}

func TestInteractionManager_SettleHookFiresOnceAndSettledVariants(t *testing.T) {
	store := task.NewMemoryInteractionStore()
	manager := NewInteractionManager(store)
	var settledCalls []string
	manager.SetOnSettled(func(item task.Interaction, settled bool) {
		settledCalls = append(settledCalls, item.ID+":"+string(item.Status))
	})

	item, err := manager.Request(&task.Interaction{TaskID: "task_1", ExecutionID: "exec_1", Type: task.InteractionReview})
	if err != nil {
		t.Fatal(err)
	}
	resolved, settled, err := manager.Resolve(item.ID, json.RawMessage(`{"ok":true}`), "req-1")
	if err != nil || !settled || resolved.Status != task.InteractionResolved {
		t.Fatalf("Resolve = %+v settled=%v err=%v", resolved, settled, err)
	}
	// 幂等重放不再次触发 hook
	if _, replaySettled, err := manager.Resolve(item.ID, nil, "req-1"); err != nil || replaySettled {
		t.Fatalf("idempotent replay = settled %v err=%v", replaySettled, err)
	}
	if len(settledCalls) != 1 || settledCalls[0] != item.ID+":resolved" {
		t.Fatalf("settled hook calls = %v, want once", settledCalls)
	}

	rejected, err := manager.Request(&task.Interaction{TaskID: "task_2", ExecutionID: "exec_2", Type: task.InteractionApproval})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := manager.Reject(rejected.ID, nil, "req-2"); err != nil {
		t.Fatal(err)
	}
	cancelled, err := manager.Request(&task.Interaction{TaskID: "task_3", ExecutionID: "exec_3", Type: task.InteractionUserInput})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := manager.Cancel(cancelled.ID, nil, "req-3"); err != nil {
		t.Fatal(err)
	}
	expired, err := manager.Request(&task.Interaction{TaskID: "task_4", ExecutionID: "exec_4", Type: task.InteractionSelection})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := manager.Expire(expired.ID, nil, "req-4"); err != nil {
		t.Fatal(err)
	}
	if len(settledCalls) != 4 {
		t.Fatalf("settled calls = %v, want 4", settledCalls)
	}
}
