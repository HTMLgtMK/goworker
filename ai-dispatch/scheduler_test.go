package dispatch

import (
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

func ftask(key string, status task.Status, deps ...string) task.Task {
	return task.Task{
		ID:        "task_" + key,
		FeatureID: "feat_1",
		Key:       key,
		Status:    status,
		DependsOn: deps,
	}
}

func launchIDs(res TickResult) []string {
	out := make([]string, 0, len(res.Launch))
	for _, t := range res.Launch {
		out = append(out, t.Key)
	}
	return out
}

func blockedReason(res TickResult, key string) string {
	for _, b := range res.Blocked {
		if b.Key == key {
			return b.Reason
		}
	}
	return ""
}

func TestPlanTick_RespectsDependenciesAndCapacity(t *testing.T) {
	tasks := []task.Task{
		ftask("T001", task.StatusQueued),
		ftask("T002", task.StatusQueued),
		ftask("T003", task.StatusQueued, "T001"),
		ftask("T004", task.StatusQueued, "T001", "T002"),
	}

	res := PlanTick(tasks, 0, 1)
	if got := launchIDs(res); len(got) != 1 || got[0] != "T001" {
		t.Fatalf("launch = %v, want [T001] under max_parallel=1", got)
	}
	if len(res.Ready) != 2 {
		t.Fatalf("ready = %v, want 2 tasks (capacity must not mark ready as blocked)", res.Ready)
	}
	if r := blockedReason(res, "T003"); r != "等待 T001" {
		t.Errorf("T003 reason = %q", r)
	}
	if r := blockedReason(res, "T004"); r != "等待 T001、T002" {
		t.Errorf("T004 reason = %q", r)
	}

	// 两个上游都完成 → 同一 tick 合并，同时受容量约束。
	tasks[0].Status = task.StatusCompleted
	tasks[1].Status = task.StatusCompleted
	res = PlanTick(tasks, 0, 2)
	if got := launchIDs(res); len(got) != 2 || got[0] != "T003" || got[1] != "T004" {
		t.Fatalf("launch after deps done = %v, want [T003 T004]", got)
	}
	if len(res.Blocked) != 0 {
		t.Fatalf("blocked = %+v, want none", res.Blocked)
	}
	// 槽位已被其他散任务占用时不再派发。
	res = PlanTick(tasks, 1, 2)
	if got := launchIDs(res); len(got) != 1 || got[0] != "T003" {
		t.Fatalf("launch with active=1 max=2 = %v", got)
	}
	res = PlanTick(tasks, 2, 2)
	if len(res.Launch) != 0 {
		t.Fatalf("launch at full capacity = %v, want none", launchIDs(res))
	}
}

func TestPlanTick_BlockedReasonTerminalUpstream(t *testing.T) {
	rejected := ftask("T001", task.StatusFailed)
	rejected.ErrorCode = task.ErrorCodeReviewRejected
	tasks := []task.Task{
		rejected,
		ftask("T002", task.StatusQueued, "T001"),
		ftask("T003", task.StatusQueued, "T001", "T004"),
		ftask("T004", task.StatusRunning),
	}
	res := PlanTick(tasks, 1, 2)
	if len(res.Launch) != 0 {
		t.Fatalf("launch = %v, want none", launchIDs(res))
	}
	if r := blockedReason(res, "T002"); r != "上游 T001 已拒绝" {
		t.Errorf("T002 reason = %q", r)
	}
	if r := blockedReason(res, "T003"); r != "上游 T001 已拒绝；等待 T004" {
		t.Errorf("T003 reason = %q", r)
	}
	// 终态上游不会自动消失：再 tick 结果一致。
	again := PlanTick(tasks, 0, 4)
	if blockedReason(again, "T002") != "上游 T001 已拒绝" {
		t.Errorf("terminal block must persist, got %q", blockedReason(again, "T002"))
	}
}

func TestPlanTick_IgnoresStandaloneAndNonQueued(t *testing.T) {
	standalone := task.Task{ID: "task_loose", Status: task.StatusQueued, Prompt: "no feature"}
	tasks := []task.Task{
		standalone,
		ftask("T001", task.StatusRunning),
		ftask("T002", task.StatusRunning),
		ftask("T003", task.StatusCompleted),
	}
	res := PlanTick(tasks, 0, 4)
	if len(res.Launch) != 0 || len(res.Blocked) != 0 || len(res.Ready) != 0 {
		t.Fatalf("tick touched non-schedulable tasks: %+v", res)
	}
}

func TestPlanTick_UnknownDepEdge(t *testing.T) {
	tasks := []task.Task{ftask("T001", task.StatusQueued, "T999")}
	res := PlanTick(tasks, 0, 2)
	if len(res.Launch) != 0 {
		t.Fatalf("dangling dep must not launch: %v", launchIDs(res))
	}
	if r := blockedReason(res, "T001"); !strings.Contains(r, "T999") {
		t.Fatalf("reason = %q", r)
	}
}

func TestPlanTick_ExactlyOnceSimulation(t *testing.T) {
	// 7 任务 3 层依赖（与 manifest_valid 同构），反复 tick 直到全部完成：
	// 每个任务恰好派发一次、依赖从未被违反、无死锁。
	base := []task.Task{
		ftask("T001", task.StatusQueued),
		ftask("T002", task.StatusQueued),
		ftask("T003", task.StatusQueued, "T002"),
		ftask("T004", task.StatusQueued, "T001"),
		ftask("T005", task.StatusQueued, "T002", "T003"),
		ftask("T006", task.StatusQueued, "T004"),
		ftask("T007", task.StatusQueued, "T003", "T006"),
	}
	status := map[string]task.Status{}
	depends := map[string][]string{}
	for _, tk := range base {
		status[tk.Key] = task.StatusQueued
		depends[tk.Key] = tk.DependsOn
	}
	launches := map[string]int{}
	active := []string{}
	var completed int
	for step := 0; step < 100 && completed < len(base); step++ {
		snap := make([]task.Task, 0, len(base))
		for _, tk := range base {
			t := tk
			t.Status = status[tk.Key]
			snap = append(snap, t)
		}
		res := PlanTick(snap, len(active), 2)
		if len(active)+len(res.Launch) > 2 {
			t.Fatalf("step %d: over capacity: active=%d launch=%d", step, len(active), len(res.Launch))
		}
		for _, launched := range res.Launch {
			if status[launched.Key] != task.StatusQueued {
				t.Fatalf("step %d: double launch %s (status %s)", step, launched.Key, status[launched.Key])
			}
			for _, dep := range depends[launched.Key] {
				if status[dep] != task.StatusCompleted {
					t.Fatalf("step %d: launched %s before dep %s done", step, launched.Key, dep)
				}
			}
			launches[launched.Key]++
			status[launched.Key] = task.StatusRunning
			active = append(active, launched.Key)
		}
		if len(res.Launch) == 0 && len(active) == 0 {
			t.Fatalf("step %d: deadlock with remaining tasks %v", step, status)
		}
		if len(active) > 0 {
			done := active[0]
			active = active[1:]
			status[done] = task.StatusCompleted
			completed++
		}
	}
	if completed != len(base) {
		t.Fatalf("completed = %d, want %d", completed, len(base))
	}
	for _, tk := range base {
		if launches[tk.Key] != 1 {
			t.Errorf("task %s launched %d times, want 1", tk.Key, launches[tk.Key])
		}
	}
}

func TestPlanTick_ConcurrentUpstreamCompletionMerge(t *testing.T) {
	// 双上游同时完成合并为一次事件/tick：下游只派发一次。
	for round := 0; round < 50; round++ {
		tasks := []task.Task{
			ftask("T001", task.StatusCompleted),
			ftask("T002", task.StatusCompleted),
			ftask("T003", task.StatusQueued, "T001", "T002"),
		}
		res := PlanTick(tasks, 0, 4)
		if len(res.Launch) != 1 || res.Launch[0].Key != "T003" {
			t.Fatalf("round %d: launch = %v, want [T003]", round, launchIDs(res))
		}
	}
}

func TestCascadeClosure(t *testing.T) {
	tasks := []task.Task{
		ftask("T001", task.StatusFailed),
		ftask("T002", task.StatusQueued, "T001"),
		ftask("T003", task.StatusQueued, "T002"),
		ftask("T004", task.StatusQueued, "T001", "T005"),
		ftask("T005", task.StatusCompleted),
		ftask("T006", task.StatusQueued),
		{ID: "task_done", FeatureID: "feat_1", Key: "T007", Status: task.StatusCompleted, DependsOn: []string{"T001"}},
	}
	got := CascadeClosure(tasks, "T001")
	want := []string{"T002", "T003", "T004"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("closure = %v, want %v", got, want)
	}
	if got := CascadeClosure(tasks, "T006"); len(got) != 0 {
		t.Fatalf("closure of independent key = %v, want empty", got)
	}
	if got := CascadeClosure(tasks, "T999"); len(got) != 0 {
		t.Fatalf("closure of unknown key = %v, want empty", got)
	}
}

func TestRemoveDependency(t *testing.T) {
	tk := ftask("T003", task.StatusQueued, "T001", "T002")
	if !RemoveDependency(&tk, "T001") {
		t.Fatal("expected removal to report true")
	}
	if len(tk.DependsOn) != 1 || tk.DependsOn[0] != "T002" {
		t.Fatalf("deps = %v", tk.DependsOn)
	}
	if RemoveDependency(&tk, "T001") {
		t.Fatal("second removal must report false")
	}
}

func TestDependencyOrder_StableTopological(t *testing.T) {
	raw := []task.Task{
		ftask("T007", task.StatusQueued, "T003", "T006"),
		ftask("T003", task.StatusQueued, "T002"),
		ftask("T001", task.StatusQueued),
		ftask("T006", task.StatusQueued, "T004"),
		ftask("T002", task.StatusQueued),
		ftask("T005", task.StatusQueued, "T002", "T003"),
		ftask("T004", task.StatusQueued, "T001"),
	}
	ordered := DependencyOrder(raw)
	if len(ordered) != len(raw) {
		t.Fatalf("ordered len = %d", len(ordered))
	}
	pos := map[string]int{}
	for i, tk := range ordered {
		pos[tk.Key] = i
	}
	for _, tk := range raw {
		for _, dep := range tk.DependsOn {
			if pos[dep] >= pos[tk.Key] {
				t.Errorf("dep %s appears after %s", dep, tk.Key)
			}
		}
	}
	// 入度为 0 的 T001 出现在 T002 之前（输入顺序稳定）。
	if pos["T001"] > pos["T002"] {
		t.Errorf("stable order expected T001 before T002: %v", ordered)
	}
}

func TestRollup_CountsAndStatus(t *testing.T) {
	tasks := []task.Task{
		ftask("T001", task.StatusCompleted),
		ftask("T002", task.StatusCompleted),
		ftask("T003", task.StatusRunning),
		ftask("T004", task.StatusRunning),
		ftask("T005", task.StatusQueued),
		func() task.Task {
			tk := ftask("T006", task.StatusFailed)
			tk.ErrorCode = task.ErrorCodeReviewRejected
			return tk
		}(),
		ftask("T007", task.StatusCancelled),
	}
	c := Rollup(tasks, []task.Interaction{{ID: "int_1", TaskID: "task_T003", Type: task.InteractionReview, Status: task.InteractionPending}})
	if c.Done != 2 || c.Review != 1 || c.Running != 1 || c.Pending != 1 || c.Rejected != 1 || c.Cancelled != 1 || c.Total != 7 {
		t.Fatalf("counts = %+v", c)
	}
	f := task.Feature{ID: "feat_x"}
	if got := FeatureStatus(f, c); got != "running" {
		t.Errorf("status = %q, want running", got)
	}
	// 全部 done 未收尾 → awaiting_finalize；收尾后采用 finalize 判定。
	allDone := task.Feature{ID: "feat_y"}
	doneTasks := []task.Task{ftask("T001", task.StatusCompleted), ftask("T002", task.StatusCompleted)}
	if got := FeatureStatus(allDone, Rollup(doneTasks, nil)); got != "awaiting_finalize" {
		t.Errorf("status = %q, want awaiting_finalize", got)
	}
	allDone.Finalize = &task.FeatureFinalize{Status: "done"}
	if got := FeatureStatus(allDone, Rollup(doneTasks, nil)); got != "done" {
		t.Errorf("status = %q, want done", got)
	}
	partial := task.Feature{Finalize: &task.FeatureFinalize{Status: "closed_partial"}}
	if got := FeatureStatus(partial, Rollup(doneTasks, nil)); got != "closed_partial" {
		t.Errorf("status = %q, want closed_partial", got)
	}
}
