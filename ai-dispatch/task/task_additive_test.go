package task

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTask_AdditiveFeatureFieldsRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	tk := newTask("feature child")
	tk.FeatureID = "feat_abc"
	tk.Key = "T003"
	tk.DependsOn = []string{"T001", "T002"}
	tk.BlockedReason = "等待 T001"
	tk.DiffStat = "3 files changed, 10 insertions(+), 2 deletions(-)"
	if err := store.Add(tk); err != nil {
		t.Fatalf("Add: %v", err)
	}
	_ = store.Close()

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, ok := reopened.Get(tk.ID)
	if !ok {
		t.Fatal("task missing after reopen")
	}
	if got.FeatureID != "feat_abc" || got.Key != "T003" || len(got.DependsOn) != 2 || got.BlockedReason != "等待 T001" || got.DiffStat == "" {
		t.Fatalf("additive fields lost: %+v", got)
	}
}

func TestStore_TrimsPartialLineBeforeAppendingAfterRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	first := newTask("first")
	if err := store.Add(first); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.WriteString(`{"id":"task_partial"`)
	_ = file.Close()

	recovered, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	second := newTask("second")
	if err := recovered.Add(second); err != nil {
		t.Fatal(err)
	}
	_ = recovered.Close()
	final, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer final.Close()
	if len(final.List()) != 2 {
		t.Fatalf("expected both valid records after recovered append, got %+v", final.List())
	}
}

func TestStore_CloneIsolatesFeatureFields(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tk := newTask("feature child")
	tk.FeatureID = "feat_abc"
	tk.Key = "T003"
	tk.DependsOn = []string{"T001"}
	tk.Commits = []string{"abc123 commit"}
	if err := store.Add(tk); err != nil {
		t.Fatal(err)
	}
	tk.DependsOn[0] = "mutated input"
	tk.Commits[0] = "mutated input"
	got, ok := store.Get(tk.ID)
	if !ok || got.DependsOn[0] != "T001" || got.Commits[0] != "abc123 commit" {
		t.Fatalf("input mutation leaked into store: %+v", got)
	}
	got.DependsOn[0] = "mutated result"
	got.Commits[0] = "mutated result"
	again, _ := store.Get(tk.ID)
	if again.DependsOn[0] != "T001" || again.Commits[0] != "abc123 commit" {
		t.Fatalf("result mutation leaked into store: %+v", again)
	}
}

func TestStore_ReadsLegacySnapshotWithoutFeatureFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.jsonl")
	legacy := `{"id":"task_legacy","source":"repl","kind":"code","prompt":"old","repo":"/repo","worker":"claude","status":"queued","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}` + "\n"
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	got, ok := store.Get("task_legacy")
	if !ok {
		t.Fatal("legacy task missing")
	}
	if got.FeatureID != "" || got.Key != "" || got.DependsOn != nil || got.BlockedReason != "" || got.DiffStat != "" {
		t.Fatalf("legacy task should have zero additive fields: %+v", got)
	}
	if got.UpdatedAt.IsZero() || got.UpdatedAt.Year() != 2026 {
		t.Fatalf("legacy timestamps mangled: %+v", got.UpdatedAt)
	}
	// 散任务 story 不变：仍可正常迁移。
	if err := got.Transition(StatusDispatching); err != nil {
		t.Fatal(err)
	}
	got.UpdatedAt = time.Now()
	if err := store.Update(&got); err != nil {
		t.Fatalf("Update legacy task: %v", err)
	}
}
