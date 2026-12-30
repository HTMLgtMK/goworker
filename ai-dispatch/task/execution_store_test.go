package task

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestExecutionStore_PersistReplayAndQueries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "executions.jsonl")
	store, err := OpenExecutions(path)
	if err != nil {
		t.Fatal(err)
	}
	emptyTask := NewExecution("", 1, "acp")
	if err := store.Add(&emptyTask); err == nil {
		t.Fatal("execution without task id must fail")
	}
	first := NewExecution("task_1", 1, "acp")
	if err := store.Add(&first); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := store.Add(&first); err == nil {
		t.Fatal("duplicate execution id must fail")
	}
	if err := first.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&first); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// stale snapshot version conflict
	stale := first
	stale.Version = first.Version - 1
	if err := store.Save(&stale); !errors.Is(err, ErrExecutionVersionConflict) {
		t.Fatalf("stale save = %v, want ErrExecutionVersionConflict", err)
	}
	second := NewExecution("task_1", 2, "acp")
	if err := store.Add(&second); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&second); err == nil {
		t.Fatal("Save without a version bump must fail")
	}
	other := NewExecution("task_2", 1, "acp")
	if err := store.Add(&other); err != nil {
		t.Fatal(err)
	}
	if got, ok := store.Get(first.ID); !ok || got.Status != ExecutionRunning {
		t.Fatalf("Get = %+v ok=%v", got, ok)
	}
	unknown := NewExecution("task_9", 1, "acp")
	if err := store.Save(&unknown); err == nil {
		t.Fatal("Save unknown execution must fail")
	}
	_ = store.Close()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"id":"exec_half","status":"run`)
	_ = f.Close()

	reopened, err := OpenExecutions(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, ok := reopened.Get(first.ID)
	if !ok || got.Status != ExecutionRunning || got.RuntimeType != "acp" {
		t.Fatalf("replayed execution = %+v ok=%v", got, ok)
	}
	byTask := reopened.FindByTask("task_1")
	if len(byTask) != 2 || byTask[0].Sequence != 1 || byTask[1].Sequence != 2 {
		t.Fatalf("FindByTask = %+v, want sequence ordered", byTask)
	}
	if list := reopened.List(); len(list) != 3 {
		t.Fatalf("List len = %d, want 2 task_1 + 1 task_2", len(list))
	}
}

func TestExecutionStore_MemoryModeAndSetRuntimeSession(t *testing.T) {
	store := NewMemoryExecutionStore()
	exec := NewExecution("task_mem", 1, "acp")
	if err := store.Add(&exec); err != nil {
		t.Fatal(err)
	}
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&exec); err != nil {
		t.Fatalf("Save running: %v", err)
	}
	if err := exec.SetRuntimeSession("sess_1"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&exec); err != nil {
		t.Fatalf("Save after SetRuntimeSession: %v", err)
	}
	if err := exec.FailWithCode("EXECUTION_FAILED", "boom"); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(&exec); err != nil {
		t.Fatalf("Save after FailWithCode: %v", err)
	}
	got, _ := store.Get(exec.ID)
	if got.RuntimeSessionID != "sess_1" || got.Status != ExecutionFailed || got.ErrorCode != "EXECUTION_FAILED" || got.Error != "boom" {
		t.Fatalf("execution = %+v", got)
	}
	if err := got.SetRuntimeSession("sess_2"); !errors.Is(err, ErrExecutionTerminal) {
		t.Fatalf("SetRuntimeSession on terminal = %v, want ErrExecutionTerminal", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("memory store close: %v", err)
	}
}
