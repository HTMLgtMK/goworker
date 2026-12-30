package dispatcher

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

func seedFeature(t *testing.T, p *DispatcherPlugin, id string, definitions ...task.Task) {
	t.Helper()
	feature := task.Feature{
		ID: id, Title: "scheduler test", ImportState: "complete",
		Tasks:     make(map[string]string, len(definitions)),
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	for _, definition := range definitions {
		feature.Keys = append(feature.Keys, definition.Key)
		feature.Tasks[definition.Key] = definition.ID
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatalf("add feature: %v", err)
	}
	for i := range definitions {
		definition := definitions[i]
		definition.FeatureID = id
		definition.Source = "feature"
		definition.Kind = task.KindGeneral
		definition.Worker = "fake"
		definition.Status = task.StatusQueued
		definition.CreatedAt = feature.CreatedAt
		definition.UpdatedAt = feature.CreatedAt
		if err := p.store.Add(&definition); err != nil {
			t.Fatalf("add feature task %s: %v", definition.Key, err)
		}
	}
}

func newFeatureTask(id, key, prompt string, deps ...string) task.Task {
	return task.Task{
		ID: id, Key: key, Prompt: prompt, DependsOn: deps,
		Repo: os.TempDir(),
	}
}

func startFeatureScheduler(t *testing.T, p *DispatcherPlugin) {
	t.Helper()
	p.wg.Add(1)
	go p.featureSchedulerLoop()
	p.requestFeatureTick()
}

func TestFeatureSchedulerLaunchesAfterApproval(t *testing.T) {
	p, _ := newTestPlugin(t)
	p.cfg.Orchestration.MaxParallel = 1
	seedFeature(t, p, "feat_approval",
		newFeatureTask("task_parent", "T001", "parent"),
		newFeatureTask("task_child", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)

	waitForReview(t, p, "task_parent")
	child, ok := p.store.Get("task_child")
	if !ok || child.Status != task.StatusQueued {
		t.Fatalf("dependent task launched before approval: %+v", child)
	}
	p.doResolve(context.Background(), "task_parent", "", func(string) {})
	waitForReview(t, p, "task_child")
}

func TestFeatureSchedulerUsesSharedRunningSlots(t *testing.T) {
	p, _ := newTestPlugin(t)
	p.cfg.Orchestration.MaxParallel = 1
	seedFeature(t, p, "feat_capacity", newFeatureTask("task_feature", "T001", "feature task"))

	p.mu.Lock()
	p.running["task_standalone"] = func() {}
	p.mu.Unlock()
	startFeatureScheduler(t, p)
	if got, _ := p.store.Get("task_feature"); got.Status != task.StatusQueued {
		t.Fatalf("feature task ignored standalone running slot: %s", got.Status)
	}

	p.mu.Lock()
	delete(p.running, "task_standalone")
	p.mu.Unlock()
	p.requestFeatureTick()
	waitForReview(t, p, "task_feature")
}

func TestFeatureSchedulerCancelRacesWithDependencyUnlock(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_cancel_race",
		newFeatureTask("task_parent_race", "T001", "parent"),
		newFeatureTask("task_child_race", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)
	waitForReview(t, p, "task_parent_race")

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		p.doResolve(context.Background(), "task_parent_race", "", func(string) {})
	}()
	go func() {
		defer wg.Done()
		p.doCancel(context.Background(), "task_child_race", func(string) {})
	}()
	wg.Wait()

	var child task.Task
	deadline := time.After(5 * time.Second)
	for {
		var ok bool
		child, ok = p.store.Get("task_child_race")
		_, reviewPending := p.pendingReview("task_child_race")
		if ok && (child.Status == task.StatusCancelled || reviewPending) {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("raced child ended in unexpected state: %+v", child)
		case <-time.After(20 * time.Millisecond):
		}
	}
	parent, _ := p.store.Get("task_parent_race")
	if parent.Status != task.StatusCompleted {
		t.Fatalf("parent status = %s, want completed", parent.Status)
	}
}

func TestFeatureSchedulerRecoversQueuedTasksOnStart(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_recovery",
		newFeatureTask("task_recover_root", "T001", "root"),
		newFeatureTask("task_recover_child", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)
	waitForReview(t, p, "task_recover_root")
	if got, _ := p.store.Get("task_recover_child"); got.Status != task.StatusQueued {
		t.Fatalf("startup recovery bypassed dependency: %s", got.Status)
	}
}

func TestFeatureSchedulerRecoversInterruptedFeatureTask(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_interrupted", newFeatureTask("task_interrupted", "T001", "resume"))
	interrupted, _ := p.store.Get("task_interrupted")
	exec, err := p.orch.Executions().BeginNew("task_interrupted", "acp")
	if err != nil {
		t.Fatal(err)
	}
	interrupted.Status = task.StatusRunning
	interrupted.CurrentExecutionID = exec.ID
	if err := p.store.Update(&interrupted); err != nil {
		t.Fatal(err)
	}

	startFeatureScheduler(t, p)
	waitForReview(t, p, "task_interrupted")
}

func TestFeatureCascadeCancelsOnlyQueuedDeadEndClosure(t *testing.T) {
	p, hub := newTestPlugin(t)
	seedFeature(t, p, "feat_cascade",
		newFeatureTask("task_failed", "T001", "failed"),
		newFeatureTask("task_downstream", "T002", "downstream", "T001"),
		newFeatureTask("task_leaf", "T003", "leaf", "T002"),
		newFeatureTask("task_independent", "T004", "independent"),
		newFeatureTask("task_started", "T005", "already started", "T001"),
	)
	failed, _ := p.store.Get("task_failed")
	failed.Status = task.StatusFailed
	if err := p.store.Update(&failed); err != nil {
		t.Fatal(err)
	}
	started, _ := p.store.Get("task_started")
	started.Status = task.StatusRunning
	if err := p.store.Update(&started); err != nil {
		t.Fatal(err)
	}

	preview := runCmd(t, p, hub, "/orchestration", "cascade", "feat_cascade", "T001")
	if !strings.Contains(preview, "T002") || !strings.Contains(preview, "T003") || strings.Contains(preview, "T004") || strings.Contains(preview, "T005") {
		t.Fatalf("cascade preview included wrong closure: %q", preview)
	}
	if got, _ := p.store.Get("task_downstream"); got.Status != task.StatusQueued {
		t.Fatalf("preview mutated downstream task: %s", got.Status)
	}

	confirmed := runCmd(t, p, hub, "/orchestration", "cascade", "feat_cascade", "T001", "--confirm")
	if !strings.Contains(confirmed, "T002") || !strings.Contains(confirmed, "T003") {
		t.Fatalf("cascade result = %q", confirmed)
	}
	for _, id := range []string{"task_downstream", "task_leaf"} {
		if got, _ := p.store.Get(id); got.Status != task.StatusCancelled {
			t.Errorf("%s status = %s, want cancelled", id, got.Status)
		}
	}
	for _, id := range []string{"task_independent", "task_started"} {
		if got, _ := p.store.Get(id); got.Status == task.StatusCancelled {
			t.Errorf("cascade cancelled protected task %s", id)
		}
	}
	assertFeatureAudit(t, p, "feature_cascade")
}

func TestFeatureDetachRemovesOnlyQueuedDependency(t *testing.T) {
	p, hub := newTestPlugin(t)
	seedFeature(t, p, "feat_detach",
		newFeatureTask("task_upstream", "T001", "upstream"),
		newFeatureTask("task_waiting", "T002", "waiting", "T001"),
		newFeatureTask("task_started_detach", "T003", "started", "T001"),
	)
	started, _ := p.store.Get("task_started_detach")
	started.Status = task.StatusRunning
	if err := p.store.Update(&started); err != nil {
		t.Fatal(err)
	}

	preview := runCmd(t, p, hub, "/orchestration", "detach", "feat_detach", "T002", "T001")
	if !strings.Contains(preview, "T001") {
		t.Fatalf("detach preview = %q", preview)
	}
	confirmed := runCmd(t, p, hub, "/orchestration", "detach", "feat_detach", "T002", "T001", "--confirm")
	if !strings.Contains(confirmed, "已移除") {
		t.Fatalf("detach result = %q", confirmed)
	}
	waiting, _ := p.store.Get("task_waiting")
	if len(waiting.DependsOn) != 0 || waiting.Status != task.StatusQueued {
		t.Fatalf("detached task = %+v", waiting)
	}

	blocked := runCmd(t, p, hub, "/orchestration", "detach", "feat_detach", "T003", "T001", "--confirm")
	if !strings.Contains(blocked, "未开始") {
		t.Fatalf("running task detach should fail: %q", blocked)
	}
	assertFeatureAudit(t, p, "feature_detach_dep")
}

func assertFeatureAudit(t *testing.T, p *DispatcherPlugin, action string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"))
	if err != nil {
		t.Fatalf("read audit: %v", err)
	}
	if !strings.Contains(string(data), `"action":"`+action+`"`) {
		t.Fatalf("audit missing %s: %s", action, data)
	}
}

func waitForBlockedReason(t *testing.T, p *DispatcherPlugin, taskID, want string) task.Task {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		tk, ok := p.store.Get(taskID)
		if ok && strings.Contains(tk.BlockedReason, want) {
			return tk
		}
		select {
		case <-deadline:
			t.Fatalf("task %s blocked reason = %q, want %q", taskID, tk.BlockedReason, want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func seedFeatureWithManifest(t *testing.T, p *DispatcherPlugin, feature task.Feature, tasks []task.Task) {
	t.Helper()
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	for i := range tasks {
		tk := tasks[i]
		tk.FeatureID = feature.ID
		tk.Source = "feature"
		tk.CreatedAt = feature.CreatedAt
		tk.UpdatedAt = feature.CreatedAt
		if err := p.store.Add(&tk); err != nil {
			t.Fatalf("add feature task %s: %v", tk.Key, err)
		}
	}
}

func TestFeatureTaskWithoutReviewNodeAutoDeliversAndUnlocksDownstream(t *testing.T) {
	p, _ := newTestPlugin(t)
	p.cfg.Orchestration.MaxParallel = 1
	off := false
	now := time.Now().UTC()
	feature := task.Feature{
		ID: "feat_auto_deliver", Title: "auto deliver", ImportState: task.ImportComplete,
		Keys: []string{"T001", "T002"}, Tasks: map[string]string{"T001": "task_auto_parent", "T002": "task_auto_child"},
		Manifest: []task.FeatureTask{
			{Key: "T001", Title: "parent", Prompt: "parent", Kind: task.KindGeneral, Repo: t.TempDir(), Worker: "fake", Review: &off},
			{Key: "T002", Title: "child", Prompt: "child", Kind: task.KindGeneral, Repo: t.TempDir(), Worker: "fake", Review: &off, DependsOn: []string{"T001"}},
		},
		CreatedAt: now, UpdatedAt: now,
	}
	seedFeatureWithManifest(t, p, feature, []task.Task{
		{ID: "task_auto_parent", Key: "T001", Prompt: "parent", Repo: t.TempDir(), Worker: "fake", Kind: task.KindGeneral, Status: task.StatusQueued},
		{ID: "task_auto_child", Key: "T002", Prompt: "child", Repo: t.TempDir(), Worker: "fake", Kind: task.KindGeneral, DependsOn: []string{"T001"}, Status: task.StatusQueued},
	})
	startFeatureScheduler(t, p)

	waitForStatus(t, p, "task_auto_parent", task.StatusCompleted)
	waitForStatus(t, p, "task_auto_child", task.StatusCompleted)
	for _, item := range p.interactionsM.List() {
		if item.Type == task.InteractionReview {
			t.Fatalf("review-less flow must not create REVIEW interaction: %+v", item)
		}
	}
	for _, exec := range p.executions.List() {
		if exec.Status != task.ExecutionCompleted {
			t.Errorf("execution %s status = %s, want completed", exec.ID, exec.Status)
		}
	}
	counts := p.featureCounts(feature)
	if counts.Done != 2 || counts.Review != 0 {
		t.Fatalf("counts = %+v, want done=2 review=0", counts)
	}
	if status := dispatch.FeatureStatus(feature, counts); status != "awaiting_finalize" {
		t.Fatalf("feature status = %q, want awaiting_finalize", status)
	}
}

func TestFeatureReviewRejectFailsTaskAndBlocksDownstream(t *testing.T) {
	p, _ := newTestPlugin(t)
	p.cfg.Orchestration.MaxParallel = 2
	seedFeature(t, p, "feat_review_reject",
		newFeatureTask("task_rej_parent", "T001", "parent"),
		newFeatureTask("task_rej_child", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)
	review := waitForReview(t, p, "task_rej_parent")
	if review.Type != task.InteractionReview {
		t.Fatalf("pending interaction type = %s", review.Type)
	}
	parent, _ := p.store.Get("task_rej_parent")
	if parent.CurrentExecutionID == "" {
		t.Fatal("review task must reference its execution")
	}
	exec, ok := p.orch.Executions().Get(parent.CurrentExecutionID)
	if !ok || exec.Status != task.ExecutionSuspended {
		t.Fatalf("execution while awaiting review = %+v ok=%v, want suspended", exec, ok)
	}

	p.doReject(context.Background(), "task_rej_parent", "req-reject-1", func(string) {})
	failed, _ := p.store.Get("task_rej_parent")
	if failed.Status != task.StatusFailed || failed.ErrorCode != task.ErrorCodeReviewRejected {
		t.Fatalf("rejected task = %+v, want failed with REVIEW_REJECTED", failed)
	}
	exec, _ = p.orch.Executions().Get(parent.CurrentExecutionID)
	if exec.Status != task.ExecutionCompleted {
		t.Fatalf("execution after reject = %s, want completed", exec.Status)
	}
	storedReview, _ := p.interactionsM.Get(review.ID)
	if storedReview.Status != task.InteractionRejected {
		t.Fatalf("review interaction after reject = %s", storedReview.Status)
	}
	child := waitForBlockedReason(t, p, "task_rej_child", "上游 T001 已拒绝")
	if child.Status != task.StatusQueued {
		t.Fatalf("downstream task status = %s, want queued (blocked)", child.Status)
	}
	data, err := os.ReadFile(filepath.Join(p.paths.AuditDir, "dispatch.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"action":"reject"`) || !strings.Contains(string(data), "req-reject-1") {
		t.Fatalf("reject audit missing: %s", data)
	}
}

func TestFeatureSchedulerDoesNotRelaunchLegacyRunningTaskWithoutExecution(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_legacy_running", newFeatureTask("task_legacy_running", "T001", "legacy awaiting review"))
	legacy, _ := p.store.Get("task_legacy_running")
	legacy.Status = task.StatusRunning
	legacy.WorkerSession = "sess_legacy"
	if err := p.store.Update(&legacy); err != nil {
		t.Fatal(err)
	}
	startFeatureScheduler(t, p)
	// 旧模型只读映射来的 RUNNING（原 awaiting_review/working）没有 Execution，
	// 不能被当成崩溃残留重派。
	deadline := time.After(200 * time.Millisecond)
	for {
		select {
		case <-deadline:
			got, _ := p.store.Get("task_legacy_running")
			p.mu.Lock()
			running := len(p.running)
			p.mu.Unlock()
			if running != 0 || got.Status != task.StatusRunning {
				t.Fatalf("legacy task was relaunched: status=%s running=%d", got.Status, running)
			}
			if _, pending := p.pendingReview("task_legacy_running"); pending {
				t.Fatal("legacy task unexpectedly created a review interaction")
			}
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}
