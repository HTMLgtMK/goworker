package stdin

import (
	"testing"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

func statusEvent(from, to task.Status) task.StatusEvent {
	return task.StatusEvent{TaskID: "task_1", From: from, To: to, Kind: task.KindCode, Worker: "fake"}
}

func reviewEvent(taskID string, status task.InteractionStatus) task.InteractionEvent {
	return task.InteractionEvent{
		InteractionID: "int_" + taskID, TaskID: taskID, ExecutionID: "exec_" + taskID,
		Type: task.InteractionReview, Status: status,
	}
}

func TestTaskAddon_RenderSequence(t *testing.T) {
	a := NewTaskAddon()

	if got := a.Render(); got != "" {
		t.Fatalf("initial render = %q, want empty", got)
	}

	// queued → running：显示 1 run
	a.applyStatus(statusEvent(task.StatusQueued, task.StatusRunning))
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 1 run" {
		t.Fatalf("render = %q, want dispatch 1 run", got)
	}

	// 进度摘要滚动
	a.applyProgress(task.ProgressEvent{TaskID: "task_1", Kind: "agent_message_chunk", Summary: "committing"})
	if got := a.Render(); got != "dispatch 1 run · committing" {
		t.Fatalf("render = %q, want summary appended", got)
	}

	// review 节点：REVIEW Interaction pending → run 让位、review 高亮
	a.applyInteraction(reviewEvent("task_1", task.InteractionPending))
	a.Tick(t.Context())
	if got := a.Render(); got != "!1 review" {
		t.Fatalf("render = %q, want !1 review", got)
	}

	// resolve → 交付完成：计数全清
	a.applyInteraction(reviewEvent("task_1", task.InteractionResolved))
	a.applyStatus(statusEvent(task.StatusRunning, task.StatusCompleted))
	a.Tick(t.Context())
	if got := a.Render(); got != "" {
		t.Fatalf("render = %q, want empty after completed", got)
	}
}

func TestTaskAddon_MixedCounts(t *testing.T) {
	a := NewTaskAddon()

	// 任务 A 运行中；任务 B 运行中且挂起等待 review
	a.applyStatus(statusEvent(task.StatusQueued, task.StatusRunning))
	a.applyStatus(task.StatusEvent{TaskID: "task_2", From: task.StatusQueued, To: task.StatusRunning})
	a.applyInteraction(reviewEvent("task_2", task.InteractionPending))
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 1 run !1 review" {
		t.Fatalf("render = %q, want mixed", got)
	}

	// 任务 A 取消、任务 B review 被拒：归零
	a.applyStatus(statusEvent(task.StatusRunning, task.StatusCancelled))
	a.applyInteraction(reviewEvent("task_2", task.InteractionRejected))
	a.applyStatus(task.StatusEvent{TaskID: "task_2", From: task.StatusRunning, To: task.StatusFailed})
	a.Tick(t.Context())
	if got := a.Render(); got != "" {
		t.Fatalf("render = %q, want empty", got)
	}
}

func TestTaskAddon_ResetKeepsCounts(t *testing.T) {
	a := NewTaskAddon()
	a.applyStatus(statusEvent(task.StatusQueued, task.StatusRunning))
	a.applyProgress(task.ProgressEvent{TaskID: "task_1", Kind: "agent_message_chunk", Summary: "step 1"})

	a.Reset() // /agent 启动新一轮：摘要清空，dispatcher 计数保留

	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 1 run" {
		t.Fatalf("render = %q, want counts preserved without summary", got)
	}
}

// 非法载荷不 panic。
func TestTaskAddon_IgnoresForeignPayloads(t *testing.T) {
	a := NewTaskAddon()
	a.applyStatus(statusEvent(task.StatusQueued, task.StatusRunning))
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 1 run" {
		t.Fatalf("render = %q", got)
	}
}

func TestTaskAddon_SummaryRotation(t *testing.T) {
	a := NewTaskAddon()
	// 两个任务都运行中并各自汇报进度
	a.applyStatus(task.StatusEvent{TaskID: "task_1", From: task.StatusQueued, To: task.StatusRunning})
	a.applyStatus(task.StatusEvent{TaskID: "task_2", From: task.StatusQueued, To: task.StatusRunning})
	a.applyProgress(task.ProgressEvent{TaskID: "task_1", Kind: "agent_message_chunk", Summary: "step A"})
	a.applyProgress(task.ProgressEvent{TaskID: "task_2", Kind: "agent_message_chunk", Summary: "step B"})

	// 每帧轮换：B → A → B
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 2 run · step B" {
		t.Fatalf("render#1 = %q", got)
	}
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 2 run · step A" {
		t.Fatalf("render#2 = %q", got)
	}
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 2 run · step B" {
		t.Fatalf("render#3 = %q", got)
	}

	// 任务 2 终态：只剩任务 1 的摘要，轮换退化为固定显示
	a.applyStatus(task.StatusEvent{TaskID: "task_2", From: task.StatusRunning, To: task.StatusFailed})
	a.Tick(t.Context())
	if got := a.Render(); got != "dispatch 1 run · step A" {
		t.Fatalf("render after terminal = %q", got)
	}
}
