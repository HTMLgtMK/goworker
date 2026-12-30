package task

import (
	"errors"
	"testing"
	"time"
)

func newLifecycleTask() *Task {
	now := time.Now()
	return &Task{
		ID:        NewID(),
		Source:    "feature",
		Kind:      KindCode,
		Prompt:    "do the work",
		Repo:      "/repo",
		Worker:    "claude",
		Status:    StatusCreated,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

func TestTask_LifecycleCreatedToCompleted(t *testing.T) {
	tk := newLifecycleTask()
	if err := tk.Queue(); err != nil {
		t.Fatalf("Queue: %v", err)
	}
	if tk.Status != StatusQueued {
		t.Fatalf("status = %s, want queued", tk.Status)
	}
	if err := tk.StartExecution("exec_1"); err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	if tk.Status != StatusRunning || tk.CurrentExecutionID != "exec_1" {
		t.Fatalf("running task = %+v", tk)
	}
	if err := tk.Complete(); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if tk.Status != StatusCompleted || !tk.Status.Terminal() {
		t.Fatalf("status = %s, terminal = %v", tk.Status, tk.Status.Terminal())
	}
	if tk.CompletedAt.IsZero() {
		t.Fatal("completed task must record completed_at")
	}
}

func TestTask_TerminalFailAndCancelPaths(t *testing.T) {
	failed := newLifecycleTask()
	if err := failed.Queue(); err != nil {
		t.Fatal(err)
	}
	if err := failed.StartExecution("exec_1"); err != nil {
		t.Fatal(err)
	}
	if err := failed.FailWithCode("REVIEW_REJECTED", "reviewer rejected"); err != nil {
		t.Fatalf("FailWithCode: %v", err)
	}
	if failed.Status != StatusFailed || failed.ErrorCode != "REVIEW_REJECTED" || failed.Error != "reviewer rejected" {
		t.Fatalf("failed task = %+v", failed)
	}
	if !failed.Status.Terminal() {
		t.Fatal("failed must be terminal")
	}

	cancelled := newLifecycleTask()
	if err := cancelled.Queue(); err != nil {
		t.Fatal(err)
	}
	if err := cancelled.Cancel(); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if cancelled.Status != StatusCancelled || !cancelled.Status.Terminal() {
		t.Fatalf("cancelled task = %+v", cancelled)
	}
	if cancelled.CompletedAt.IsZero() {
		t.Fatal("cancelled task should stamp completed_at")
	}
}

func TestTask_InvalidTransitionsRejected(t *testing.T) {
	tk := newLifecycleTask()
	if err := tk.StartExecution("exec_1"); err == nil {
		t.Fatal("created -> running must be invalid (must queue first)")
	}
	if err := tk.Complete(); err == nil {
		t.Fatal("created -> completed must be invalid")
	}
	if err := tk.Queue(); err != nil {
		t.Fatal(err)
	}
	if err := tk.Complete(); err == nil {
		t.Fatal("queued -> completed must be invalid")
	}
	if err := tk.SwitchExecution("exec_x"); err == nil {
		t.Fatal("switch execution before running must be invalid")
	}
	if err := tk.Cancel(); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		tk.Transition(StatusRunning),
		tk.Transition(StatusCompleted),
		tk.Queue(),
		tk.StartExecution("exec_2"),
		tk.Complete(),
		tk.Cancel(),
		tk.FailWithCode("X", "y"),
	} {
		if !errors.Is(err, ErrInvalidTransition) && !errors.Is(err, ErrTaskTerminal) {
			t.Errorf("transition on terminal task returned %v, want terminal/invalid transition error", err)
		}
	}
}

func TestTask_TerminalTaskCannotStartExecution(t *testing.T) {
	tk := newLifecycleTask()
	if err := tk.Queue(); err != nil {
		t.Fatal(err)
	}
	if err := tk.StartExecution("exec_1"); err != nil {
		t.Fatal(err)
	}
	if err := tk.Complete(); err != nil {
		t.Fatal(err)
	}
	if err := tk.CanStartExecution(); !errors.Is(err, ErrTaskTerminal) {
		t.Fatalf("CanStartExecution = %v, want ErrTaskTerminal", err)
	}
	if err := tk.StartExecution("exec_2"); !errors.Is(err, ErrTaskTerminal) {
		t.Fatalf("StartExecution = %v, want ErrTaskTerminal", err)
	}
}

func TestTask_ExecutionFailureDoesNotForceTaskTerminal(t *testing.T) {
	tk := newLifecycleTask()
	if err := tk.Queue(); err != nil {
		t.Fatal(err)
	}
	if err := tk.StartExecution("exec_1"); err != nil {
		t.Fatal(err)
	}
	first := newExecution(tk.ID, 1, "acp")
	first.Status = ExecutionRunning
	if err := first.Transition(ExecutionFailed); err != nil {
		t.Fatal(err)
	}
	if tk.Status != StatusRunning {
		t.Fatalf("execution failure must not terminalize the task by itself: %s", tk.Status)
	}
	if err := tk.SwitchExecution("exec_2"); err != nil {
		t.Fatalf("SwitchExecution: %v", err)
	}
	if tk.Status != StatusRunning || tk.CurrentExecutionID != "exec_2" {
		t.Fatalf("task after retry execution = %+v", tk)
	}
}
