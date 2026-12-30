package task

import (
	"testing"
)

func TestFeatureTaskReviewDeclarationDefaultsTrue(t *testing.T) {
	declared := FeatureTask{Key: "T001", Title: "a"}
	if !declared.ReviewEnabled() {
		t.Fatal("review node must default to enabled when not declared")
	}
	off := false
	disabled := FeatureTask{Key: "T002", Title: "b", Review: &off}
	if disabled.ReviewEnabled() {
		t.Fatal("explicit review=false must disable the review node")
	}
	on := true
	enabled := FeatureTask{Key: "T003", Title: "c", Review: &on}
	if !enabled.ReviewEnabled() {
		t.Fatal("explicit review=true must enable the review node")
	}
}

func TestFeatureFinalizeStatuses(t *testing.T) {
	if !ValidFinalizeStatus(FinalizeStatusDone) || !ValidFinalizeStatus(FinalizeStatusClosedPartial) {
		t.Fatal("known finalize statuses must validate")
	}
	if ValidFinalizeStatus("completed") {
		t.Fatal("unknown finalize status accepted")
	}
}

func TestFeatureProjectionOptionalReview(t *testing.T) {
	off := false
	feature := Feature{
		ID: "feat_proj", Title: "projection", ImportState: ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_1"},
		Manifest: []FeatureTask{{Key: "T001", Title: "a", Review: &off}},
	}
	queued := Task{ID: "task_1", FeatureID: feature.ID, Key: "T001", Status: StatusQueued}
	if got := FeatureProjection(feature, RollupFeature([]Task{queued}, nil)); got != "pending" {
		t.Fatalf("queued-only projection = %q, want pending", got)
	}
	running := Task{ID: "task_1", FeatureID: feature.ID, Key: "T001", Status: StatusRunning, CurrentExecutionID: "exec_1"}
	if got := FeatureProjection(feature, RollupFeature([]Task{running}, nil)); got != "running" {
		t.Fatalf("running projection = %q, want running", got)
	}
	// 没有 REVIEW Interaction 的 flow 永远不会投影出 review
	if got := FeatureProjection(feature, RollupFeature([]Task{running}, nil)); got == "review" {
		t.Fatal("feature without review node must not project review")
	}
	review := Interaction{ID: "int_1", TaskID: "task_1", ExecutionID: "exec_1", Type: InteractionReview, Status: InteractionPending}
	counts := RollupFeature([]Task{running}, []Interaction{review})
	if counts.Review != 1 || counts.Running != 0 {
		t.Fatalf("review counts = %+v", counts)
	}
	if got := FeatureProjection(feature, counts); got != "review" {
		t.Fatalf("projection with pending review = %q, want review", got)
	}
	completed := Task{ID: "task_1", FeatureID: feature.ID, Key: "T001", Status: StatusCompleted}
	if got := FeatureProjection(feature, RollupFeature([]Task{completed}, nil)); got != "awaiting_finalize" {
		t.Fatalf("all terminal projection = %q, want awaiting_finalize", got)
	}
	feature.Finalize = &FeatureFinalize{Status: FinalizeStatusDone}
	if got := FeatureProjection(feature, RollupFeature([]Task{completed}, nil)); got != "done" {
		t.Fatalf("finalized projection = %q, want done", got)
	}
}

func TestFeatureProjectionClosedPartialNeverDone(t *testing.T) {
	feature := Feature{ID: "feat_partial", Title: "partial"}
	tasks := []Task{
		{ID: "task_a", FeatureID: feature.ID, Key: "T001", Status: StatusCompleted},
		{ID: "task_b", FeatureID: feature.ID, Key: "T002", Status: StatusFailed, ErrorCode: "REVIEW_REJECTED"},
	}
	counts := RollupFeature(tasks, nil)
	if counts.Done != 1 || counts.Rejected != 1 {
		t.Fatalf("counts = %+v", counts)
	}
	if got := FeatureProjection(feature, counts); got != "awaiting_finalize" {
		t.Fatalf("projection before finalize = %q", got)
	}
	feature.Finalize = &FeatureFinalize{Status: FinalizeStatusClosedPartial}
	if got := FeatureProjection(feature, counts); got != "closed_partial" {
		t.Fatalf("projection after finalize = %q, want closed_partial", got)
	}
}

func TestDownstreamReadinessRequiresCompletedUpstreams(t *testing.T) {
	byKey := map[string]Task{
		"T001": {ID: "task_1", Key: "T001", Status: StatusCompleted},
		"T002": {ID: "task_2", Key: "T002", Status: StatusRunning},
		"T003": {ID: "task_3", Key: "T003", Status: StatusFailed, ErrorCode: "REVIEW_REJECTED"},
		"T004": {ID: "task_4", Key: "T004", Status: StatusQueued},
	}
	ready := Task{ID: "task_5", Key: "T005", Status: StatusQueued, DependsOn: []string{"T001"}}
	if !Ready(ready, byKey) {
		t.Fatal("all upstream COMPLETED should mark downstream ready")
	}
	if reason := BlockedReasonFor(ready, byKey); reason != "" {
		t.Fatalf("ready task blocked reason = %q", reason)
	}
	waiting := Task{ID: "task_6", Key: "T006", Status: StatusQueued, DependsOn: []string{"T001", "T004"}}
	if Ready(waiting, byKey) {
		t.Fatal("non-COMPLETED upstream must block downstream")
	}
	if reason := BlockedReasonFor(waiting, byKey); reason != "等待 T004" {
		t.Fatalf("blocked reason = %q, want 等待 T004", reason)
	}
	dead := Task{ID: "task_7", Key: "T007", Status: StatusQueued, DependsOn: []string{"T003"}}
	if Ready(dead, byKey) {
		t.Fatal("rejected upstream must block downstream")
	}
	if reason := BlockedReasonFor(dead, byKey); reason != "上游 T003 已拒绝" {
		t.Fatalf("dead upstream reason = %q", reason)
	}
	failed := map[string]Task{"T002": byKey["T002"], "T009": {ID: "task_9", Key: "T009", Status: StatusFailed}}
	blocked := Task{ID: "task_8", Key: "T008", Status: StatusQueued, DependsOn: []string{"T002", "T009"}}
	if reason := BlockedReasonFor(blocked, failed); reason != "上游 T009 已失败；等待 T002" {
		t.Fatalf("mixed reason = %q", reason)
	}
}
