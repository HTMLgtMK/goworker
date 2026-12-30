package task

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newFeature(id, title string) *Feature {
	now := time.Now()
	return &Feature{
		ID:          id,
		Title:       title,
		Fingerprint: "fp-" + id,
		Keys:        []string{"T001", "T002"},
		Tasks:       map[string]string{"T001": "task_a", "T002": "task_b"},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func newFeatureStore(t *testing.T) (*FeatureStore, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dispatch", "features.jsonl")
	fs, err := OpenFeatures(path)
	if err != nil {
		t.Fatalf("OpenFeatures: %v", err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	return fs, path
}

func TestFeatureStore_AddGetListReopen(t *testing.T) {
	fs, path := newFeatureStore(t)
	a := newFeature(NewFeatureID(), "feature a")
	b := newFeature(NewFeatureID(), "feature b")
	if err := fs.Add(a); err != nil {
		t.Fatalf("Add a: %v", err)
	}
	if err := fs.Add(b); err != nil {
		t.Fatalf("Add b: %v", err)
	}
	got, ok := fs.Get(a.ID)
	if !ok || got.Title != "feature a" || len(got.Tasks) != 2 {
		t.Fatalf("Get = %+v ok=%v", got, ok)
	}
	list := fs.List()
	if len(list) != 2 || list[0].ID != a.ID || list[1].ID != b.ID {
		t.Fatalf("List order = %+v", list)
	}
	_ = fs.Close()

	reopened, err := OpenFeatures(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	got, ok = reopened.Get(b.ID)
	if !ok || got.Title != "feature b" || got.Tasks["T002"] != "task_b" {
		t.Fatalf("replayed = %+v ok=%v", got, ok)
	}
}

func TestFeatureStore_ReplaySkipsHalfLine(t *testing.T) {
	fs, path := newFeatureStore(t)
	a := newFeature(NewFeatureID(), "survivor")
	if err := fs.Add(a); err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"id":"feat_broken","title":"half`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, err := OpenFeatures(path)
	if err != nil {
		t.Fatalf("reopen with half line: %v", err)
	}
	defer reopened.Close()
	if _, ok := reopened.Get(a.ID); !ok {
		t.Fatal("valid feature lost after half-line replay")
	}
	if len(reopened.List()) != 1 {
		t.Fatalf("List = %+v", reopened.List())
	}
	added := newFeature(NewFeatureID(), "after recovery")
	if err := reopened.Add(added); err != nil {
		t.Fatalf("append after half-line recovery: %v", err)
	}
	_ = reopened.Close()
	final, err := OpenFeatures(path)
	if err != nil {
		t.Fatalf("reopen after recovered append: %v", err)
	}
	defer final.Close()
	if len(final.List()) != 2 {
		t.Fatalf("append after recovery was lost: %+v", final.List())
	}
}

func TestFeatureStore_UpdateOverwritesSnapshot(t *testing.T) {
	fs, _ := newFeatureStore(t)
	a := newFeature(NewFeatureID(), "before")
	if err := fs.Add(a); err != nil {
		t.Fatal(err)
	}
	a.Title = "after"
	a.Finalize = &FeatureFinalize{Status: "done", Cleaned: true, At: time.Now()}
	if err := fs.Update(a); err != nil {
		t.Fatalf("Update: %v", err)
	}
	got, _ := fs.Get(a.ID)
	if got.Title != "after" || got.Finalize == nil || got.Finalize.Status != "done" {
		t.Fatalf("Get after update = %+v", got)
	}
	if len(fs.List()) != 1 {
		t.Fatalf("Update must not duplicate rows: %d", len(fs.List()))
	}
}

func TestFeatureStore_FindByFingerprintAndRequestKey(t *testing.T) {
	fs, _ := newFeatureStore(t)
	a := newFeature(NewFeatureID(), "a")
	a.Fingerprint = "fp-shared"
	a.RequestKey = "req-1"
	if err := fs.Add(a); err != nil {
		t.Fatal(err)
	}
	if got, ok := fs.FindByFingerprint("fp-shared"); !ok || got.ID != a.ID {
		t.Fatalf("FindByFingerprint = %+v ok=%v", got, ok)
	}
	if got, ok := fs.FindByRequestKey("req-1"); !ok || got.ID != a.ID {
		t.Fatalf("FindByRequestKey = %+v ok=%v", got, ok)
	}
	if _, ok := fs.FindByFingerprint("fp-missing"); ok {
		t.Fatal("unexpected fingerprint hit")
	}
	if _, ok := fs.FindByRequestKey("req-missing"); ok {
		t.Fatal("unexpected request-key hit")
	}
}

func TestFeatureCloneIsolatesMapsAndFinalize(t *testing.T) {
	a := newFeature("feat_x", "x")
	a.Finalize = &FeatureFinalize{Status: "done", PendingCleanup: []string{"T001"}}
	cloned := a.Clone()
	cloned.Tasks["T003"] = "task_c"
	cloned.Keys[0] = "X"
	cloned.Finalize.PendingCleanup[0] = "X"
	if _, ok := a.Tasks["T003"]; ok || a.Keys[0] != "T001" || a.Finalize.PendingCleanup[0] != "T001" {
		t.Fatalf("clone mutates original: %+v", a)
	}
}

func TestFeatureStore_SaveImplementsFeatureRepository(t *testing.T) {
	fs, _ := newFeatureStore(t)
	var repo FeatureRepository = fs
	f := newFeature(NewFeatureID(), "repo save")
	if err := repo.Save(f); err != nil {
		t.Fatalf("Save new: %v", err)
	}
	if got, ok := repo.Get(f.ID); !ok || got.Title != "repo save" {
		t.Fatalf("Get after Save = %+v ok=%v", got, ok)
	}
	f.Title = "repo updated"
	if err := repo.Save(f); err != nil {
		t.Fatalf("Save existing: %v", err)
	}
	if got, _ := repo.Get(f.ID); got.Title != "repo updated" {
		t.Fatalf("updated feature = %+v", got)
	}
	if len(repo.List()) != 1 {
		t.Fatalf("Save must not duplicate rows: %d", len(repo.List()))
	}
	if got, ok := repo.FindByFingerprint(f.Fingerprint); !ok || got.ID != f.ID {
		t.Fatalf("FindByFingerprint = %+v ok=%v", got, ok)
	}
}
