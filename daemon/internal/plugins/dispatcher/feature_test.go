package dispatcher

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

func writeManifestFixture(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "ai-dispatch", "testdata", "feature", name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", path, err)
	}
	out := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(out, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestFeatureImportPreviewsAndConfirmsAtomically(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_valid.json")

	preview := runCmd(t, p, hub, "/feature", "import", path)
	for _, want := range []string{"预览", "7 tasks", "7 dependencies", "ready", "blocked"} {
		if !strings.Contains(preview, want) {
			t.Errorf("preview missing %q: %s", want, preview)
		}
	}
	if len(p.store.List()) != 0 || len(p.featureStore.List()) != 0 {
		t.Fatalf("preview must not persist anything: tasks=%d features=%d", len(p.store.List()), len(p.featureStore.List()))
	}

	created := runCmd(t, p, hub, "/feature", "import", path, "--confirm", "--request-key", "import-1")
	if !strings.Contains(created, "已创建") {
		t.Fatalf("create output = %q", created)
	}
	if len(p.store.List()) != 7 || len(p.featureStore.List()) != 1 {
		t.Fatalf("persisted tasks=%d features=%d", len(p.store.List()), len(p.featureStore.List()))
	}
	feature := p.featureStore.List()[0]
	if feature.ImportState != "complete" || len(feature.Tasks) != 7 || feature.RequestKey != "import-1" {
		t.Fatalf("feature = %+v", feature)
	}
	for _, tk := range p.store.List() {
		if tk.FeatureID != feature.ID || tk.Key == "" {
			t.Errorf("task missing feature identity: %+v", tk)
		}
	}

	// 同请求键、同内容重试返回同一 feature，不多建任务。
	retry := runCmd(t, p, hub, "/feature", "import", path, "--confirm", "--request-key", "import-1")
	if !strings.Contains(retry, feature.ID) || len(p.store.List()) != 7 || len(p.featureStore.List()) != 1 {
		t.Fatalf("idempotent retry = %q; tasks=%d features=%d", retry, len(p.store.List()), len(p.featureStore.List()))
	}
}

func TestFeatureImportRejectsInvalidManifestWithoutPartialWrite(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_cycle.json")
	out := runCmd(t, p, hub, "/feature", "import", path, "--confirm")
	if !strings.Contains(out, "cycle") {
		t.Fatalf("error must identify cycle: %q", out)
	}
	if len(p.store.List()) != 0 || len(p.featureStore.List()) != 0 {
		t.Fatalf("invalid import partially persisted: tasks=%d features=%d", len(p.store.List()), len(p.featureStore.List()))
	}
}

func TestFeatureImportIdempotencyConflict(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_valid.json")
	_ = runCmd(t, p, hub, "/feature", "import", path, "--confirm", "--request-key", "same-key")

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest["title"] = "changed content"
	data, _ = json.Marshal(manifest)
	changed := filepath.Join(t.TempDir(), "changed.json")
	if err := os.WriteFile(changed, data, 0o600); err != nil {
		t.Fatal(err)
	}
	out := runCmd(t, p, hub, "/feature", "import", changed, "--confirm", "--request-key", "same-key")
	if !strings.Contains(out, "idempotency_conflict") {
		t.Fatalf("conflict response = %q", out)
	}
	if len(p.featureStore.List()) != 1 || len(p.store.List()) != 7 {
		t.Fatalf("conflict created records: feature=%d task=%d", len(p.featureStore.List()), len(p.store.List()))
	}
}

func TestFeatureImportTasksMarkdownDraftDoesNotGuessDependencies(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "tasks.sample.md")
	out := runCmd(t, p, hub, "/feature", "import", path)
	if !strings.Contains(out, "3 tasks") || !strings.Contains(out, "0 dependencies") {
		t.Fatalf("markdown draft preview = %q", out)
	}
	if len(p.featureStore.List()) != 0 {
		t.Fatal("markdown preview should not persist")
	}
}

func TestFeatureImportWritesAudit(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_valid.json")
	_ = runCmd(t, p, hub, "/feature", "import", path, "--confirm", "--request-key", "audit-test")
	data, err := os.ReadFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"))
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	if !strings.Contains(string(data), `"action":"feature_create"`) || !strings.Contains(string(data), `"detail":"`) {
		t.Fatalf("audit missing feature_create or fingerprint: %s", data)
	}
}

func TestFeatureImportRecoversPartiallyWrittenTaskSet(t *testing.T) {
	p, _ := newTestPlugin(t)
	featureID := task.NewFeatureID()
	now := time.Now().UTC()
	feature := task.Feature{
		ID: featureID, Title: "interrupted import", Fingerprint: "fp-recovery",
		ImportState: "importing", Keys: []string{"T001", "T002"},
		Tasks: map[string]string{
			"T001": featureTaskIDFor(featureID, "T001"),
			"T002": featureTaskIDFor(featureID, "T002"),
		},
		Manifest: []task.FeatureTask{
			{Key: "T001", Title: "first", Prompt: "first", Kind: task.KindCode, Repo: t.TempDir()},
			{Key: "T002", Title: "second", Prompt: "second", Kind: task.KindGeneral, Repo: t.TempDir(), DependsOn: []string{"T001"}},
		},
		CreatedAt: now, UpdatedAt: now,
	}
	first := &task.Task{
		ID: feature.Tasks["T001"], Source: "feature", FeatureID: featureID, Key: "T001",
		Kind: task.KindCode, Prompt: "first", Repo: feature.Manifest[0].Repo,
		Worker: "fake", Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(first); err != nil {
		t.Fatal(err)
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}

	p.resumeFeatureImports()
	got, ok := p.featureStore.Get(featureID)
	if !ok || got.ImportState != "complete" {
		t.Fatalf("recovered feature = %+v ok=%v", got, ok)
	}
	if len(p.store.List()) != 2 {
		t.Fatalf("recovered task count = %d", len(p.store.List()))
	}
	child, ok := p.store.Get(feature.Tasks["T002"])
	if !ok || child.FeatureID != featureID || child.DependsOn[0] != "T001" || child.BlockedReason == "" {
		t.Fatalf("recovered child = %+v ok=%v", child, ok)
	}
}

func TestResumeInterruptedDoesNotLaunchFeatureChildren(t *testing.T) {
	p, _ := newTestPlugin(t)
	tk := &task.Task{
		ID: "task_feature_child", Source: "feature", FeatureID: "feat_existing", Key: "T002",
		DependsOn: []string{"T001"}, Kind: task.KindCode, Prompt: "child", Repo: t.TempDir(),
		Worker: "fake", Status: task.StatusQueued, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := p.store.Add(tk); err != nil {
		t.Fatal(err)
	}
	p.resumeInterrupted()
	p.mu.Lock()
	running := len(p.running)
	p.mu.Unlock()
	if running != 0 {
		t.Fatalf("legacy recovery launched feature child before dependency scheduler: running=%d", running)
	}
}

func TestFeatureListAndShowCommands(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_valid.json")
	out := runCmd(t, p, hub, "/feature", "import", path, "--confirm")
	id := extractFeatureID(t, out)
	list := runCmd(t, p, hub, "/feature", "ls")
	if !strings.Contains(list, id) || !strings.Contains(list, "7") {
		t.Fatalf("list = %q", list)
	}
	show := runCmd(t, p, hub, "/feature", "show", id)
	for _, want := range []string{id, "T001", "T007", "等待"} {
		if !strings.Contains(show, want) {
			t.Errorf("show missing %q: %s", want, show)
		}
	}
	if _, ok := p.store.Get(featureTaskID(p.featureStore.List()[0], "T007")); !ok {
		t.Fatal("feature task mapping does not resolve")
	}
	if _, ok := p.store.Get(task.NewID()); ok {
		t.Fatal("unrelated task unexpectedly exists")
	}
}

func extractFeatureID(t *testing.T, output string) string {
	t.Helper()
	for _, field := range strings.Fields(output) {
		if strings.HasPrefix(field, "feat_") {
			return strings.TrimRight(field, ",.;")
		}
	}
	t.Fatalf("feature id not found in %q", output)
	return ""
}

func featureTaskID(f task.Feature, key string) string { return f.Tasks[key] }
