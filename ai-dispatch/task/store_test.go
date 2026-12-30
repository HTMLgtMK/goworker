package task

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newTask(prompt string) *Task {
	now := time.Now()
	return &Task{
		ID:        NewID(),
		Source:    "repl",
		Kind:      KindCode,
		Prompt:    prompt,
		Repo:      "/repo",
		Worker:    "claude",
		Status:    StatusQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

func TestTask_TransitionHappyPath(t *testing.T) {
	tk := newTask("fix the bug")
	path := []Status{StatusRunning, StatusCompleted}
	for _, to := range path {
		if err := tk.Transition(to); err != nil {
			t.Fatalf("transition %s -> %s: %v", tk.Status, to, err)
		}
	}
	if !tk.Status.Terminal() {
		t.Errorf("final status %q should be terminal", tk.Status)
	}
}

func TestTask_RejectPath(t *testing.T) {
	tk := newTask("x")
	if err := tk.Transition(StatusCompleted); err == nil {
		t.Fatal("queued -> completed should be invalid")
	}
	if !errors.Is(tk.Transition(StatusCompleted), ErrInvalidTransition) {
		t.Fatal("want ErrInvalidTransition")
	}
}

func TestTask_TerminalIsFrozen(t *testing.T) {
	tk := newTask("x")
	if err := tk.FailInto("boom"); err != nil {
		t.Fatalf("FailInto: %v", err)
	}
	if err := tk.Transition(StatusQueued); err == nil {
		t.Fatal("failed task must not transition")
	}
	if tk.Error != "boom" {
		t.Errorf("error = %q", tk.Error)
	}
}

func TestStore_AddUpdateList(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "dispatch", "tasks.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	a := newTask("task a")
	if err := store.Add(a); err != nil {
		t.Fatalf("Add: %v", err)
	}
	b := newTask("task b")
	if err := store.Add(b); err != nil {
		t.Fatalf("Add: %v", err)
	}

	if err := a.Transition(StatusRunning); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(a); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got, ok := store.Get(a.ID)
	if !ok || got.Status != StatusRunning {
		t.Fatalf("Get = %+v ok=%v", got, ok)
	}
	list := store.List()
	if len(list) != 2 || list[0].ID != a.ID || list[1].ID != b.ID {
		t.Errorf("List order = %v", list)
	}
}

func TestStore_ReplayAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")

	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	a := newTask("survive restart")
	if err := store.Add(a); err != nil {
		t.Fatal(err)
	}
	if err := a.Transition(StatusRunning); err != nil {
		t.Fatal(err)
	}
	a.Worktree = "/repo/.goworker/dispatch/x"
	if err := store.Update(a); err != nil {
		t.Fatal(err)
	}
	store.Close()

	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	got, ok := reopened.Get(a.ID)
	if !ok {
		t.Fatal("task lost after reopen")
	}
	if got.Status != StatusRunning || got.Worktree != a.Worktree {
		t.Errorf("replayed = %+v", got)
	}
}

func TestStore_ReplaySkipsCorruptLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")

	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	a := newTask("good one")
	if err := store.Add(a); err != nil {
		t.Fatal(err)
	}
	store.Close()

	// 模拟崩溃残留：追加半行 JSON
	f, err := osOpenAppend(path)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"id":"task_half","status":"que`)
	_ = f.Close()

	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen with corrupt tail: %v", err)
	}
	defer reopened.Close()
	list := reopened.List()
	if len(list) != 1 || list[0].ID != a.ID {
		t.Errorf("list = %+v, want only the good task", list)
	}
}

func TestStore_DuplicateAndUnknown(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	a := newTask("dup")
	if err := store.Add(a); err != nil {
		t.Fatal(err)
	}
	if err := store.Add(a); err == nil {
		t.Fatal("duplicate id should fail")
	}

	ghost := newTask("ghost")
	ghost.ID = "task_missing"
	if err := store.Update(ghost); err == nil {
		t.Fatal("update unknown id should fail")
	}
}

func osOpenAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
}

func TestStore_ReadsLegacyStatusesWithoutRewritingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")
	legacy := "" +
		`{"id":"task_legacy_working","source":"repl","kind":"code","prompt":"old","repo":"/repo","worker":"claude","status":"working","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}` + "\n" +
		`{"id":"task_legacy_awaiting","source":"repl","kind":"code","prompt":"old","repo":"/repo","worker":"claude","status":"awaiting_review","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}` + "\n" +
		`{"id":"task_legacy_done","source":"repl","kind":"code","prompt":"old","repo":"/repo","worker":"claude","status":"done","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}` + "\n" +
		`{"id":"task_legacy_rejected","source":"repl","kind":"code","prompt":"old","repo":"/repo","worker":"claude","status":"rejected","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}` + "\n"
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	expect := map[string]Status{
		"task_legacy_working":  StatusRunning,
		"task_legacy_awaiting": StatusRunning,
		"task_legacy_done":     StatusCompleted,
		"task_legacy_rejected": StatusFailed,
	}
	for id, want := range expect {
		got, ok := store.Get(id)
		if !ok || got.Status != want {
			t.Fatalf("legacy %s = %+v ok=%v, want %s", id, got, ok, want)
		}
		if id == "task_legacy_rejected" && got.ErrorCode != ErrorCodeReviewRejected {
			t.Fatalf("legacy rejected error code = %q", got.ErrorCode)
		}
	}
	_ = store.Close()
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatal("reading legacy snapshots must not rewrite the store file")
	}
}
