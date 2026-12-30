package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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

	preview := runCmd(t, p, hub, "/orchestration", "import", path)
	for _, want := range []string{"预览", "7 tasks", "7 dependencies", "ready", "blocked"} {
		if !strings.Contains(preview, want) {
			t.Errorf("preview missing %q: %s", want, preview)
		}
	}
	if len(p.store.List()) != 0 || len(p.featureStore.List()) != 0 {
		t.Fatalf("preview must not persist anything: tasks=%d features=%d", len(p.store.List()), len(p.featureStore.List()))
	}

	created := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm", "--request-key", "import-1")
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
	retry := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm", "--request-key", "import-1")
	if !strings.Contains(retry, feature.ID) || len(p.store.List()) != 7 || len(p.featureStore.List()) != 1 {
		t.Fatalf("idempotent retry = %q; tasks=%d features=%d", retry, len(p.store.List()), len(p.featureStore.List()))
	}
}

func TestFeatureImportRejectsInvalidManifestWithoutPartialWrite(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_cycle.json")
	out := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm")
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
	_ = runCmd(t, p, hub, "/orchestration", "import", path, "--confirm", "--request-key", "same-key")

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
	out := runCmd(t, p, hub, "/orchestration", "import", changed, "--confirm", "--request-key", "same-key")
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
	out := runCmd(t, p, hub, "/orchestration", "import", path)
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
	_ = runCmd(t, p, hub, "/orchestration", "import", path, "--confirm", "--request-key", "audit-test")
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

func TestFeatureSchedulerIgnoresTasksMissingFromFeatureSnapshot(t *testing.T) {
	p, _ := newTestPlugin(t)
	tk := &task.Task{
		ID: "task_orphan_feature_child", Source: "feature", FeatureID: "feat_missing", Key: "T002",
		Kind: task.KindGeneral, Prompt: "child", Worker: "fake", Status: task.StatusQueued,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := p.store.Add(tk); err != nil {
		t.Fatal(err)
	}
	p.runFeatureTick()
	p.mu.Lock()
	running := len(p.running)
	p.mu.Unlock()
	if running != 0 {
		t.Fatalf("task without a feature snapshot was launched: running=%d", running)
	}
}

func TestFeatureListAndShowCommands(t *testing.T) {
	p, hub := newTestPlugin(t)
	path := writeManifestFixture(t, "manifest_valid.json")
	out := runCmd(t, p, hub, "/orchestration", "import", path, "--confirm")
	id := extractFeatureID(t, out)
	list := runCmd(t, p, hub, "/orchestration", "ls")
	if !strings.Contains(list, id) || !strings.Contains(list, "7") {
		t.Fatalf("list = %q", list)
	}
	show := runCmd(t, p, hub, "/orchestration", "show", id)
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

func TestFeatureFinalizeRejectsIncompleteTaskSet(t *testing.T) {
	p, hub := newTestPlugin(t)
	feature := task.Feature{
		ID: "feat_finalize_incomplete", Title: "Incomplete feature", ImportState: "complete",
		Keys: []string{"T001", "T002"}, Tasks: map[string]string{"T001": "task_finalize_present", "T002": "task_finalize_missing"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	present := &task.Task{ID: feature.Tasks["T001"], FeatureID: feature.ID, Key: "T001", Kind: task.KindGeneral, Status: task.StatusQueued}
	if err := p.store.Add(present); err != nil {
		t.Fatal(err)
	}
	present.Status = task.StatusCompleted
	if err := p.store.Update(present); err != nil {
		t.Fatal(err)
	}
	out := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(out, "未完整") {
		t.Fatalf("incomplete task set response = %q", out)
	}
	stored, _ := p.featureStore.Get(feature.ID)
	if stored.Finalize != nil {
		t.Fatalf("incomplete feature was finalized: %+v", stored.Finalize)
	}
	reporter := &featureConsoleReporter{}
	if _, err := (&acpIngress{plugin: p}).consoleFeatureDiff("session", feature.ID, reporter); err == nil {
		t.Fatal("incomplete feature diff should fail")
	}
}

func TestFeatureFinalizeWaitsForEveryTaskToReachTerminalState(t *testing.T) {
	p, hub := newTestPlugin(t)
	feature := task.Feature{
		ID: "feat_finalize_gate", Title: "Finalize gate", ImportState: "complete",
		Keys: []string{"T001", "T002"}, Tasks: map[string]string{"T001": "task_finalize_done", "T002": "task_finalize_active"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	for key, status := range map[string]task.Status{
		"T001": task.StatusCompleted,
		"T002": task.StatusRunning,
	} {
		child := &task.Task{ID: feature.Tasks[key], FeatureID: feature.ID, Key: key, Kind: task.KindGeneral, Status: task.StatusQueued}
		if err := p.store.Add(child); err != nil {
			t.Fatal(err)
		}
		child.Status = status
		if err := p.store.Update(child); err != nil {
			t.Fatal(err)
		}
	}

	preview := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID)
	if !strings.Contains(preview, "pending") && !strings.Contains(preview, "终态") {
		t.Fatalf("nonterminal finalize should explain the gate: %q", preview)
	}
	if got, _ := p.featureStore.Get(feature.ID); got.Finalize != nil {
		t.Fatalf("nonterminal finalize persisted state: %+v", got.Finalize)
	}

	reporter := &featureConsoleReporter{}
	h := &acpIngress{plugin: p}
	if _, err := h.consoleFeatureDiff("session", feature.ID, reporter); err != nil {
		t.Fatal(err)
	}
	var payload featureDiffUpdate
	if err := json.Unmarshal(reporter.updates[0].Raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.State != "pending" {
		t.Fatalf("nonterminal feature diff state = %q", payload.State)
	}
	active, _ := p.store.Get(feature.Tasks["T002"])
	active.Status = task.StatusCompleted
	if err := p.store.Update(&active); err != nil {
		t.Fatal(err)
	}
	confirmed := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(confirmed, "done") {
		t.Fatalf("all-done finalize output = %q", confirmed)
	}
	finalized, _ := p.featureStore.Get(feature.ID)
	if finalized.Finalize == nil || finalized.Finalize.Status != "done" || !finalized.Finalize.Cleaned {
		t.Fatalf("all-done finalize record = %+v", finalized.Finalize)
	}
}

func TestFeatureFinalizeAggregatesFromEarliestCodeBaseAndMarksPartial(t *testing.T) {
	p, hub := newTestPlugin(t)
	repo := initGitRepo(t)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	base := git("rev-parse", "HEAD")
	writeAndCommit := func(name string) {
		t.Helper()
		path := filepath.Join(repo, name)
		if err := os.WriteFile(path, []byte(name+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		git("add", name)
		git("commit", "-q", "-m", name)
	}
	writeAndCommit("first.go")
	secondBase := git("rev-parse", "HEAD")
	writeAndCommit("second.go")

	feature := task.Feature{
		ID: "feat_finalize_partial", Title: "Partial feature", ImportState: "complete",
		Keys:  []string{"T001", "T002", "T003"},
		Tasks: map[string]string{"T001": "task_finalize_code_1", "T002": "task_finalize_code_2", "T003": "task_finalize_general"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	children := []task.Task{
		{ID: feature.Tasks["T001"], FeatureID: feature.ID, Key: "T001", Kind: task.KindCode, Status: task.StatusCompleted, Repo: repo, BaseCommit: secondBase},
		{ID: feature.Tasks["T002"], FeatureID: feature.ID, Key: "T002", Kind: task.KindCode, Status: task.StatusCompleted, Repo: repo, BaseCommit: base},
		{ID: feature.Tasks["T003"], FeatureID: feature.ID, Key: "T003", Kind: task.KindGeneral, Status: task.StatusFailed, ErrorCode: task.ErrorCodeReviewRejected},
	}
	for i := range children {
		status := children[i].Status
		children[i].Status = task.StatusQueued
		if err := p.store.Add(&children[i]); err != nil {
			t.Fatal(err)
		}
		children[i].Status = status
		if err := p.store.Update(&children[i]); err != nil {
			t.Fatal(err)
		}
	}

	preview := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID)
	if !strings.Contains(preview, "first.go") || !strings.Contains(preview, "second.go") {
		t.Fatalf("aggregate preview must start at earliest code BaseCommit: %q", preview)
	}
	confirmed := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(confirmed, "closed_partial") {
		t.Fatalf("partial finalize output = %q", confirmed)
	}
	got, ok := p.featureStore.Get(feature.ID)
	if !ok || got.Finalize == nil || got.Finalize.Status != "closed_partial" || !strings.Contains(got.Finalize.AggregateStat, "first.go") {
		t.Fatalf("partial finalize record = %+v ok=%v", got.Finalize, ok)
	}
	reporter := &featureConsoleReporter{}
	if _, err := (&acpIngress{plugin: p}).consoleFeatureDiff("session", feature.ID, reporter); err != nil {
		t.Fatal(err)
	}
	var diff map[string]any
	if err := json.Unmarshal(reporter.updates[0].Raw, &diff); err != nil {
		t.Fatal(err)
	}
	if diff["state"] != "ready" || !strings.Contains(string(reporter.updates[0].Raw), "first.go") {
		t.Fatalf("feature diff payload = %s", reporter.updates[0].Raw)
	}
}

func TestFeatureFinalizeCleanupRetryKeepsAggregateAndAudits(t *testing.T) {
	p, hub := newTestPlugin(t)
	repo := initGitRepo(t)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	base := git("rev-parse", "HEAD")
	writeAndCommit := func(name string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(name+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		git("add", name)
		git("commit", "-q", "-m", name)
	}
	writeAndCommit("initial.go")
	branch := "dispatch/finalize-retry"
	git("branch", branch)
	worktree := filepath.Join(t.TempDir(), "retry-worktree")
	if err := os.WriteFile(worktree, []byte("not a worktree"), 0o600); err != nil {
		t.Fatal(err)
	}
	feature := task.Feature{
		ID: "feat_finalize_retry", Title: "Retry cleanup", ImportState: "complete",
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_finalize_retry"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{
		ID: feature.Tasks["T001"], FeatureID: feature.ID, Key: "T001", Kind: task.KindCode,
		Status: task.StatusQueued, Repo: repo, BaseCommit: base, Worktree: worktree, Branch: branch,
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	child.Status = task.StatusCompleted
	if err := p.store.Update(child); err != nil {
		t.Fatal(err)
	}

	first := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(first, "cleanup") && !strings.Contains(first, "清理") {
		t.Fatalf("failed cleanup should be reported: %q", first)
	}
	stored, _ := p.featureStore.Get(feature.ID)
	if stored.Finalize == nil || stored.Finalize.Cleaned || len(stored.Finalize.PendingCleanup) == 0 {
		t.Fatalf("failed cleanup state = %+v", stored.Finalize)
	}
	initialAggregate := stored.Finalize.AggregateStat
	if initialAggregate == "" || !strings.Contains(initialAggregate, "initial.go") {
		t.Fatalf("initial aggregate = %q", initialAggregate)
	}

	writeAndCommit("after-finalize.go")
	if err := os.Remove(worktree); err != nil {
		t.Fatal(err)
	}
	git("worktree", "add", "-q", worktree, branch)
	second := runCmd(t, p, hub, "/orchestration", "finalize", feature.ID, "--confirm")
	if !strings.Contains(second, "clean") && !strings.Contains(second, "清理") {
		t.Fatalf("cleanup retry output = %q", second)
	}
	stored, _ = p.featureStore.Get(feature.ID)
	if stored.Finalize == nil || !stored.Finalize.Cleaned || stored.Finalize.AggregateStat != initialAggregate {
		t.Fatalf("retry recomputed or failed cleanup: %+v", stored.Finalize)
	}
	if strings.Contains(stored.Finalize.AggregateStat, "after-finalize.go") {
		t.Fatalf("cleanup retry recomputed aggregate: %q", stored.Finalize.AggregateStat)
	}
	reporter := &featureConsoleReporter{}
	if _, err := (&acpIngress{plugin: p}).consoleFeatureDiff("session", feature.ID, reporter); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(reporter.updates[0].Raw), "after-finalize.go") || !strings.Contains(string(reporter.updates[0].Raw), "initial.go") {
		t.Fatalf("finalized console diff changed after retry: %s", reporter.updates[0].Raw)
	}
	data, err := os.ReadFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"action":"feature_finalize"`) || !strings.Contains(string(data), feature.ID) {
		t.Fatalf("finalize audit missing: %s", data)
	}
}

func TestCleanupFeatureTaskRemovesWorktreeAndBranch(t *testing.T) {
	repo := initGitRepo(t)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	branch := "dispatch/cleanup-feature-task"
	git("branch", branch)
	worktree := filepath.Join(t.TempDir(), "feature-worktree")
	git("worktree", "add", "-q", worktree, branch)

	if err := cleanupFeatureTask(context.Background(), task.Task{Repo: repo, Worktree: worktree, Branch: branch}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(worktree); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worktree still exists: %v", err)
	}
	checkBranch := exec.Command("git", "-C", repo, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	err := checkBranch.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("branch %s absence check = %v, want git exit code 1", branch, err)
	}
}

func TestCleanupFeatureTaskHandlesMissingBranchAndInvalidRepo(t *testing.T) {
	repo := initGitRepo(t)
	if err := cleanupFeatureTask(context.Background(), task.Task{Repo: repo, Branch: "dispatch/not-present"}); err != nil {
		t.Fatalf("missing branch cleanup: %v", err)
	}
	if err := cleanupFeatureTask(context.Background(), task.Task{Repo: filepath.Join(t.TempDir(), "missing-repo"), Branch: "dispatch/missing"}); err == nil {
		t.Fatal("invalid repository cleanup should fail")
	}
}

func TestConsoleFeatureDiffAggregatesCompletedUnfinalizedFeature(t *testing.T) {
	p, _ := newTestPlugin(t)
	repo := initGitRepo(t)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	base := git("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "console-diff.go"), []byte("package console\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git("add", "console-diff.go")
	git("commit", "-q", "-m", "console diff change")

	feature := task.Feature{
		ID: "feat_console_diff_ready", Title: "Ready diff", ImportState: "complete",
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_console_diff_ready"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{
		ID: feature.Tasks["T001"], FeatureID: feature.ID, Key: "T001", Kind: task.KindCode,
		Status: task.StatusQueued, Repo: repo, BaseCommit: base,
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	child.Status = task.StatusCompleted
	if err := p.store.Update(child); err != nil {
		t.Fatal(err)
	}

	reporter := &featureConsoleReporter{}
	if _, err := (&acpIngress{plugin: p}).consoleFeatureDiff("session", feature.ID, reporter); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		State   string              `json:"state"`
		Modules []featureDiffModule `json:"modules"`
	}
	if err := json.Unmarshal(reporter.updates[0].Raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.State != "ready" || len(payload.Modules) != 1 || payload.Modules[0].Name != filepath.Base(repo) || !strings.Contains(payload.Modules[0].DiffStat, "console-diff.go") {
		t.Fatalf("completed unfinalized feature diff = %+v", payload)
	}
}

func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git -C %s %v: %v: %s", dir, args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestAutoDeliveryFailureHandsToReviewAndManualRetryCompletes(t *testing.T) {
	p, _ := newTestPlugin(t)
	repo := initGitRepo(t)
	base := gitIn(t, repo, "rev-parse", "HEAD")
	branch := "dispatch/task_auto_conflict"
	gitIn(t, repo, "branch", branch)
	worktree := filepath.Join(t.TempDir(), "auto-conflict-wt")
	gitIn(t, repo, "worktree", "add", "-q", worktree, branch)
	if err := os.WriteFile(filepath.Join(worktree, "worker.go"), []byte("package worker\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitIn(t, worktree, "add", "worker.go")
	gitIn(t, worktree, "commit", "-q", "-m", "worker change")
	// 主分支前进 → worker 分支无法 fast-forward
	if err := os.WriteFile(filepath.Join(repo, "main-change.go"), []byte("package main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitIn(t, repo, "add", "main-change.go")
	gitIn(t, repo, "commit", "-q", "-m", "main change")

	off := false
	now := time.Now()
	feature := task.Feature{
		ID: "feat_auto_conflict", Title: "auto conflict", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_auto_conflict"},
		Manifest:  []task.FeatureTask{{Key: "T001", Title: "conflict", Prompt: "conflict", Kind: task.KindCode, Repo: repo, Worker: "fake", Review: &off}},
		CreatedAt: now, UpdatedAt: now,
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{
		ID: "task_auto_conflict", Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindCode, Prompt: "conflict", Repo: repo, Worker: "fake",
		BaseCommit: base, Worktree: worktree, Branch: branch,
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	exec, err := p.orch.Executions().BeginNew(child.ID, "acp")
	if err != nil {
		t.Fatal(err)
	}
	if exec, err = p.orch.Executions().Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	stored, _ := p.store.Get(child.ID)
	stored.Status = task.StatusRunning
	stored.CurrentExecutionID = exec.ID
	if err := p.store.Update(&stored); err != nil {
		t.Fatal(err)
	}

	p.finishAutoDelivery(context.Background(), &stored)

	afterFail, _ := p.store.Get(child.ID)
	if afterFail.Status != task.StatusRunning {
		t.Fatalf("task after delivery failure = %s, want running (not lost)", afterFail.Status)
	}
	execAfter, _ := p.orch.Executions().Get(exec.ID)
	if execAfter.Status != task.ExecutionSuspended {
		t.Fatalf("execution after delivery failure = %s, want suspended", execAfter.Status)
	}
	pending := p.interactionsM.PendingByTask(child.ID)
	if len(pending) != 1 || pending[0].Type != task.InteractionReview {
		t.Fatalf("pending interactions = %+v, want one REVIEW", pending)
	}
	if !strings.Contains(string(pending[0].Payload), "auto_delivery_failed") {
		t.Fatalf("review payload = %s, want failure reason", pending[0].Payload)
	}
	if _, err := os.Stat(filepath.Join(worktree, "worker.go")); err != nil {
		t.Fatalf("worker artifact lost after auto delivery failure: %v", err)
	}

	// 人工修复分叉（只动测试夹具的 main），resolve 走同一交付节点成功完成
	gitIn(t, repo, "reset", "--hard", base)
	p.doResolve(context.Background(), child.ID, "req-auto-retry", func(string) {})

	done, _ := p.store.Get(child.ID)
	if done.Status != task.StatusCompleted {
		t.Fatalf("task after manual resolve = %s, want completed", done.Status)
	}
	execDone, _ := p.orch.Executions().Get(exec.ID)
	if execDone.Status != task.ExecutionCompleted {
		t.Fatalf("execution after delivery = %s, want completed", execDone.Status)
	}
	if _, err := os.Stat(worktree); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worktree not cleaned after delivery: %v", err)
	}
	audit, err := os.ReadFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"action":"review_resolve"`, `"action":"deliver"`, "req-auto-retry"} {
		if !strings.Contains(string(audit), want) {
			t.Errorf("audit missing %s: %s", want, audit)
		}
	}
}

func TestDeliverTaskSerializesConcurrentMerges(t *testing.T) {
	p, _ := newTestPlugin(t)
	repo := initGitRepo(t)
	base := gitIn(t, repo, "rev-parse", "HEAD")
	type fixture struct{ id, branch string }
	fixtures := []fixture{{"task_par_a", "dispatch/parallel-a"}, {"task_par_b", "dispatch/parallel-b"}}
	for _, fx := range fixtures {
		gitIn(t, repo, "branch", fx.branch)
		wt := filepath.Join(t.TempDir(), fx.id)
		gitIn(t, repo, "worktree", "add", "-q", wt, fx.branch)
		if err := os.WriteFile(filepath.Join(wt, fx.id+".txt"), []byte(fx.id+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		gitIn(t, wt, "add", fx.id+".txt")
		gitIn(t, wt, "commit", "-q", "-m", fx.id)
		now := time.Now()
		tk := &task.Task{
			ID: fx.id, Kind: task.KindCode, Repo: repo, Worker: "fake",
			BaseCommit: base, Worktree: wt, Branch: fx.branch,
			Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
		}
		if err := p.store.Add(tk); err != nil {
			t.Fatal(err)
		}
		stored, _ := p.store.Get(tk.ID)
		stored.Status = task.StatusRunning
		if err := p.store.Update(&stored); err != nil {
			t.Fatal(err)
		}
	}

	errs := make([]error, len(fixtures))
	var wg sync.WaitGroup
	for i, fx := range fixtures {
		wg.Add(1)
		go func(idx int, id string) {
			defer wg.Done()
			errs[idx] = p.deliverTask(context.Background(), id, "auto")
		}(i, fx.id)
	}
	wg.Wait()
	succeeded := 0
	for _, err := range errs {
		if err == nil {
			succeeded++
		}
	}
	if succeeded != 1 {
		t.Fatalf("concurrent deliveries succeeded=%d, want exactly 1 (merges must serialize)", succeeded)
	}
	head := gitIn(t, repo, "rev-parse", "HEAD")
	if head == base {
		t.Fatal("main branch did not advance after delivery")
	}
	completed := 0
	for _, fx := range fixtures {
		tk, _ := p.store.Get(fx.id)
		if tk.Status == task.StatusCompleted {
			completed++
		}
	}
	if completed != 1 {
		t.Fatalf("completed tasks = %d, want 1", completed)
	}
}
