package dispatcher

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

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
	p, hub := newTestPlugin(t)
	p.cfg.Dispatch.MaxParallel = 1
	seedFeature(t, p, "feat_approval",
		newFeatureTask("task_parent", "T001", "parent"),
		newFeatureTask("task_child", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)

	waitForStatus(t, p, "task_parent", task.StatusAwaitingReview)
	child, ok := p.store.Get("task_child")
	if !ok || child.Status != task.StatusQueued {
		t.Fatalf("dependent task launched before approval: %+v", child)
	}
	if out := runCmd(t, p, hub, "/dispatch", "approve", "task_parent"); !strings.Contains(out, "已完成") {
		t.Fatalf("approve parent: %q", out)
	}
	waitForStatus(t, p, "task_child", task.StatusAwaitingReview)
}

func TestFeatureSchedulerUsesSharedRunningSlots(t *testing.T) {
	p, _ := newTestPlugin(t)
	p.cfg.Dispatch.MaxParallel = 1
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
	waitForStatus(t, p, "task_feature", task.StatusAwaitingReview)
}

func TestFeatureSchedulerCancelRacesWithDependencyUnlock(t *testing.T) {
	p, hub := newTestPlugin(t)
	seedFeature(t, p, "feat_cancel_race",
		newFeatureTask("task_parent_race", "T001", "parent"),
		newFeatureTask("task_child_race", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)
	waitForStatus(t, p, "task_parent_race", task.StatusAwaitingReview)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = runCmd(t, p, hub, "/dispatch", "approve", "task_parent_race")
	}()
	go func() {
		defer wg.Done()
		_ = runCmd(t, p, hub, "/dispatch", "cancel", "task_child_race")
	}()
	wg.Wait()

	var child task.Task
	deadline := time.After(5 * time.Second)
	for {
		var ok bool
		child, ok = p.store.Get("task_child_race")
		if ok && (child.Status == task.StatusCancelled || child.Status == task.StatusAwaitingReview) {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("raced child ended in unexpected state: %+v", child)
		case <-time.After(20 * time.Millisecond):
		}
	}
	parent, _ := p.store.Get("task_parent_race")
	if parent.Status != task.StatusDone {
		t.Fatalf("parent status = %s, want done", parent.Status)
	}
}

func TestFeatureSchedulerRecoversQueuedTasksOnStart(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_recovery",
		newFeatureTask("task_recover_root", "T001", "root"),
		newFeatureTask("task_recover_child", "T002", "child", "T001"),
	)
	startFeatureScheduler(t, p)
	waitForStatus(t, p, "task_recover_root", task.StatusAwaitingReview)
	if got, _ := p.store.Get("task_recover_child"); got.Status != task.StatusQueued {
		t.Fatalf("startup recovery bypassed dependency: %s", got.Status)
	}
}

func TestFeatureSchedulerRecoversInterruptedFeatureTask(t *testing.T) {
	p, _ := newTestPlugin(t)
	seedFeature(t, p, "feat_interrupted", newFeatureTask("task_interrupted", "T001", "resume"))
	interrupted, _ := p.store.Get("task_interrupted")
	interrupted.Status = task.StatusWorking
	if err := p.store.Update(&interrupted); err != nil {
		t.Fatal(err)
	}

	startFeatureScheduler(t, p)
	waitForStatus(t, p, "task_interrupted", task.StatusAwaitingReview)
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
	started.Status = task.StatusWorking
	if err := p.store.Update(&started); err != nil {
		t.Fatal(err)
	}

	preview := runCmd(t, p, hub, "/feature", "cascade", "feat_cascade", "T001")
	if !strings.Contains(preview, "T002") || !strings.Contains(preview, "T003") || strings.Contains(preview, "T004") || strings.Contains(preview, "T005") {
		t.Fatalf("cascade preview included wrong closure: %q", preview)
	}
	if got, _ := p.store.Get("task_downstream"); got.Status != task.StatusQueued {
		t.Fatalf("preview mutated downstream task: %s", got.Status)
	}

	confirmed := runCmd(t, p, hub, "/feature", "cascade", "feat_cascade", "T001", "--confirm")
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
	started.Status = task.StatusWorking
	if err := p.store.Update(&started); err != nil {
		t.Fatal(err)
	}

	preview := runCmd(t, p, hub, "/feature", "detach", "feat_detach", "T002", "T001")
	if !strings.Contains(preview, "T001") {
		t.Fatalf("detach preview = %q", preview)
	}
	confirmed := runCmd(t, p, hub, "/feature", "detach", "feat_detach", "T002", "T001", "--confirm")
	if !strings.Contains(confirmed, "已移除") {
		t.Fatalf("detach result = %q", confirmed)
	}
	waiting, _ := p.store.Get("task_waiting")
	if len(waiting.DependsOn) != 0 || waiting.Status != task.StatusQueued {
		t.Fatalf("detached task = %+v", waiting)
	}

	blocked := runCmd(t, p, hub, "/feature", "detach", "feat_detach", "T003", "T001", "--confirm")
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
