package task

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestInteractionStore_PersistReplayAndQueries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "interactions.jsonl")
	store, err := OpenInteractions(path)
	if err != nil {
		t.Fatal(err)
	}
	first := NewInteraction("task_a", "exec_a", InteractionReview)
	first.RequestedBy = "orchestrator"
	if err := store.Create(&first); err != nil {
		t.Fatal(err)
	}
	second := NewInteraction("task_b", "exec_b", InteractionApproval)
	second.RequestedBy = "worker"
	if err := store.Create(&second); err != nil {
		t.Fatal(err)
	}
	if items := store.FindPendingByTask("task_a"); len(items) != 1 || items[0].ID != first.ID {
		t.Fatalf("FindPendingByTask = %+v", items)
	}
	if items := store.FindPendingByExecution("exec_b"); len(items) != 1 || items[0].ID != second.ID {
		t.Fatalf("FindPendingByExecution = %+v", items)
	}
	_ = store.Close()

	// 半行残留跳过，重启后 PENDING 交互可恢复
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"id":"int_half","status":"pen`)
	_ = f.Close()

	reopened, err := OpenInteractions(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, ok := reopened.Get(first.ID)
	if !ok || got.Status != InteractionPending || got.TaskID != "task_a" || got.ExecutionID != "exec_a" {
		t.Fatalf("replayed interaction = %+v ok=%v", got, ok)
	}
	if items := reopened.FindPendingByTask("task_a"); len(items) != 1 {
		t.Fatalf("pending after reopen = %+v", items)
	}
	// 半行之后继续追加不丢新记录
	third := NewInteraction("task_c", "exec_c", InteractionUserInput)
	if err := reopened.Create(&third); err != nil {
		t.Fatal(err)
	}
	if _, ok := reopened.Get(third.ID); !ok {
		t.Fatal("append after recovery failed")
	}
}

func TestInteractionStore_RejectsSecondPendingForSameExecution(t *testing.T) {
	store := NewMemoryInteractionStore()
	first := NewInteraction("task_a", "exec_shared", InteractionReview)
	if err := store.Create(&first); err != nil {
		t.Fatal(err)
	}
	second := NewInteraction("task_a", "exec_shared", InteractionApproval)
	err := store.Create(&second)
	if !errors.Is(err, ErrTooManyPendingInteractions) {
		t.Fatalf("second pending = %v, want ErrTooManyPendingInteractions", err)
	}
}

func TestInteractionStore_SettleIsIdempotentAndSingleWinner(t *testing.T) {
	store := NewMemoryInteractionStore()
	item := NewInteraction("task_a", "exec_a", InteractionReview)
	if err := store.Create(&item); err != nil {
		t.Fatal(err)
	}
	settled, ok, err := store.Settle(item.ID, InteractionResolved, []byte(`{"approved":true}`), "req-1")
	if err != nil || !ok || settled.Status != InteractionResolved {
		t.Fatalf("Settle = %+v ok=%v err=%v", settled, ok, err)
	}
	replay, ok, err := store.Settle(item.ID, InteractionResolved, []byte(`{"approved":true}`), "req-1")
	if err != nil || ok || replay.Status != InteractionResolved {
		t.Fatalf("idempotent replay = %+v ok=%v err=%v", replay, ok, err)
	}
	if _, _, err := store.Settle(item.ID, InteractionRejected, nil, "req-2"); !errors.Is(err, ErrInteractionTerminal) {
		t.Fatalf("conflicting settle = %v, want ErrInteractionTerminal", err)
	}
}

func TestInteractionStore_ConcurrentSettleOnlyOneWins(t *testing.T) {
	store := NewMemoryInteractionStore()
	for round := 0; round < 30; round++ {
		item := NewInteraction("task_a", "exec_a", InteractionReview)
		if err := store.Create(&item); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		wins, replays := 0, 0
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				req := []string{"req-a", "req-b"}[idx]
				_, settled, err := store.Settle(item.ID, InteractionResolved, []byte(req), req)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					return
				}
				if settled {
					wins++
				} else {
					replays++
				}
			}(i)
		}
		wg.Wait()
		if wins != 1 {
			t.Fatalf("round %d: wins=%d replays=%d, want exactly one success", round, wins, replays)
		}
	}
}

func TestInteractionStore_VersionConflictProtectsConcurrentOverwrite(t *testing.T) {
	store := NewMemoryInteractionStore()
	item := NewInteraction("task_a", "exec_a", InteractionReview)
	if err := store.Create(&item); err != nil {
		t.Fatal(err)
	}
	first, _ := store.Get(item.ID)
	second, _ := store.Get(item.ID)
	if _, err := first.Settle(InteractionResolved, nil, "req-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Settle(InteractionResolved, nil, "req-b"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&first); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if err := store.Save(&second); !errors.Is(err, ErrInteractionVersionConflict) {
		t.Fatalf("stale save = %v, want ErrInteractionVersionConflict", err)
	}
}

func TestInteractionStore_CancelPendingForExecution(t *testing.T) {
	store := NewMemoryInteractionStore()
	item := NewInteraction("task_a", "exec_a", InteractionReview)
	if err := store.Create(&item); err != nil {
		t.Fatal(err)
	}
	other := NewInteraction("task_b", "exec_b", InteractionReview)
	if err := store.Create(&other); err != nil {
		t.Fatal(err)
	}
	cancelled, err := store.CancelPendingForExecution("exec_a", "")
	if err != nil || len(cancelled) != 1 || cancelled[0].Status != InteractionCancelled {
		t.Fatalf("CancelPendingForExecution = %+v err=%v", cancelled, err)
	}
	stored, _ := store.Get(item.ID)
	if stored.Status != InteractionCancelled {
		t.Fatalf("cancelled status = %s", stored.Status)
	}
	untouched, _ := store.Get(other.ID)
	if untouched.Status != InteractionPending {
		t.Fatalf("other execution interaction mutated: %s", untouched.Status)
	}
}

func TestInteractionStore_ListAndFindByTask(t *testing.T) {
	store := NewMemoryInteractionStore()
	first := NewInteraction("task_a", "exec_a", InteractionReview)
	second := NewInteraction("task_b", "exec_b", InteractionApproval)
	if err := store.Create(&first); err != nil {
		t.Fatal(err)
	}
	if err := store.Create(&second); err != nil {
		t.Fatal(err)
	}
	if list := store.List(); len(list) != 2 || list[0].ID != first.ID || list[1].ID != second.ID {
		t.Fatalf("List = %+v", list)
	}
	if items := store.FindByTask("task_a"); len(items) != 1 || items[0].ID != first.ID {
		t.Fatalf("FindByTask = %+v", items)
	}
}
