package dispatcher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// TestPlugin_EmitsStatusAndProgressEvents 任务生命周期应广播 status 事件，
// worker 进度应广播 progress 事件，review 交互创建/处理广播 interaction 事件。
func TestPlugin_EmitsStatusAndProgressEvents(t *testing.T) {
	p, hub := newTestPlugin(t)
	seedFeature(t, p, "feat_event_flow", newFeatureTask("task_event_flow", "T001", "event flow"))
	startFeatureScheduler(t, p)
	id := "task_event_flow"
	waitForReview(t, p, id)

	// 允许事件 channel 异步排空
	deadline := time.After(2 * time.Second)
	for {
		statuses := hub.eventsOfType(task.EventTaskStatus)
		if len(statuses) >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("status events = %d, want at least 1", len(statuses))
		case <-time.After(10 * time.Millisecond):
		}
	}

	// running 迁移序列完整（queued → running）；review 等待不改 Task 状态
	var froms, tos []task.Status
	for _, payload := range hub.eventsOfType(task.EventTaskStatus) {
		e := payload.(task.StatusEvent)
		if e.TaskID != id {
			continue
		}
		froms, tos = append(froms, e.From), append(tos, e.To)
	}
	if len(tos) != 1 || froms[0] != task.StatusQueued || tos[0] != task.StatusRunning {
		t.Fatalf("transitions = %v -> %v, want [queued] -> [running]", froms, tos)
	}

	// 交互事件：REVIEW Interaction 创建为 PENDING
	pendingSeen := false
	for _, payload := range hub.eventsOfType(task.EventTaskInteraction) {
		e := payload.(task.InteractionEvent)
		if e.TaskID == id && e.Type == task.InteractionReview && e.Status == task.InteractionPending {
			pendingSeen = true
		}
	}
	if !pendingSeen {
		t.Fatal("review interaction pending event missing")
	}

	// progress 事件：fake worker 发出 "committing"
	var progressSummaries []string
	for _, payload := range hub.eventsOfType(task.EventTaskProgress) {
		progressSummaries = append(progressSummaries, payload.(task.ProgressEvent).Summary)
	}
	joined := strings.Join(progressSummaries, "")
	if !strings.Contains(joined, "committing") {
		t.Errorf("progress summaries = %q, want committing", joined)
	}

	// resolve → 交付完成 → completed 状态事件
	p.doResolve(context.Background(), id, "", func(string) {})
	waitForStatus(t, p, id, task.StatusCompleted)
	tos = tos[:0]
	for _, payload := range hub.eventsOfType(task.EventTaskStatus) {
		e := payload.(task.StatusEvent)
		if e.TaskID == id {
			tos = append(tos, e.To)
		}
	}
	if len(tos) < 2 || tos[len(tos)-1] != task.StatusCompleted {
		t.Errorf("status transitions = %v, want final completed", tos)
	}
}
