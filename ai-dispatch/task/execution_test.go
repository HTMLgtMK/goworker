package task

import (
	"errors"
	"testing"
	"time"
)

func newExecution(taskID string, sequence int, runtimeType string) Execution {
	now := time.Now()
	return Execution{
		ID:          NewExecutionID(),
		TaskID:      taskID,
		Sequence:    sequence,
		Status:      ExecutionCreated,
		RuntimeType: runtimeType,
		CreatedAt:   now,
		UpdatedAt:   now,
		Version:     1,
	}
}

func TestExecution_SuspendedResumeKeepsSameExecutionID(t *testing.T) {
	exec := newExecution("task_1", 1, "acp")
	if exec.Status != ExecutionCreated {
		t.Fatalf("new execution status = %s", exec.Status)
	}
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatalf("start: %v", err)
	}
	if exec.StartedAt.IsZero() {
		t.Fatal("running execution should record started_at")
	}
	originalID := exec.ID
	if err := exec.Transition(ExecutionSuspended); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	if exec.Status.Terminal() {
		t.Fatal("suspended must not be terminal")
	}
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if exec.ID != originalID {
		t.Fatalf("resume changed execution id: %s -> %s", originalID, exec.ID)
	}
	if err := exec.Transition(ExecutionCompleted); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if !exec.Status.Terminal() || exec.CompletedAt.IsZero() {
		t.Fatalf("completed execution = %+v", exec)
	}
}

func TestExecution_TerminalStatusesRejectTransitions(t *testing.T) {
	for _, terminal := range []ExecutionStatus{ExecutionCompleted, ExecutionFailed, ExecutionCancelled} {
		exec := newExecution("task_1", 1, "acp")
		if err := exec.Transition(ExecutionRunning); err != nil {
			t.Fatal(err)
		}
		if err := exec.Transition(terminal); err != nil {
			t.Fatalf("transition to %s: %v", terminal, err)
		}
		if !terminal.Terminal() {
			t.Errorf("%s must be terminal", terminal)
		}
		if err := exec.Transition(ExecutionRunning); !errors.Is(err, ErrInvalidExecutionTransition) {
			t.Errorf("terminal %s -> running = %v, want ErrInvalidExecutionTransition", terminal, err)
		}
		if err := exec.Transition(ExecutionSuspended); !errors.Is(err, ErrInvalidExecutionTransition) {
			t.Errorf("terminal %s -> suspended = %v", terminal, err)
		}
	}
}

func TestExecution_InvalidTransitionsRejected(t *testing.T) {
	exec := newExecution("task_1", 1, "acp")
	if err := exec.Transition(ExecutionSuspended); !errors.Is(err, ErrInvalidExecutionTransition) {
		t.Fatalf("created -> suspended = %v", err)
	}
	if err := exec.Transition(ExecutionCompleted); !errors.Is(err, ErrInvalidExecutionTransition) {
		t.Fatalf("created -> completed = %v", err)
	}
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := exec.Transition(ExecutionCreated); !errors.Is(err, ErrInvalidExecutionTransition) {
		t.Fatalf("running -> created = %v", err)
	}
}

func TestExecution_RetryUsesNewExecutionSequence(t *testing.T) {
	first := newExecution("task_retry", 1, "acp")
	if err := first.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := first.Transition(ExecutionFailed); err != nil {
		t.Fatal(err)
	}
	retry := NewRetryExecution(first)
	if retry.ID == first.ID {
		t.Fatal("retry must create a new execution, not reuse the terminated one")
	}
	if retry.TaskID != first.TaskID || retry.Sequence != first.Sequence+1 {
		t.Fatalf("retry execution = %+v, first = %+v", retry, first)
	}
	if retry.Status != ExecutionCreated {
		t.Fatalf("retry status = %s, want created", retry.Status)
	}
	next := NextExecutionSequence([]Execution{first, retry})
	if next != 3 {
		t.Fatalf("next sequence = %d, want 3", next)
	}
}

func TestExecution_TerminalExecutionRejectsInteractionResponse(t *testing.T) {
	exec := newExecution("task_1", 1, "acp")
	if err := exec.AcceptsInteractionResponse(); err != nil {
		t.Fatalf("created execution should accept interaction responses: %v", err)
	}
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := exec.Transition(ExecutionSuspended); err != nil {
		t.Fatal(err)
	}
	if err := exec.AcceptsInteractionResponse(); err != nil {
		t.Fatalf("suspended execution should accept interaction responses: %v", err)
	}
	if err := exec.Transition(ExecutionCompleted); err != nil {
		t.Fatal(err)
	}
	if err := exec.AcceptsInteractionResponse(); !errors.Is(err, ErrExecutionTerminal) {
		t.Fatalf("completed execution interaction response = %v, want ErrExecutionTerminal", err)
	}
}

func TestExecution_EndingCancelsPendingInteractions(t *testing.T) {
	exec := newExecution("task_end", 1, "acp")
	if err := exec.Transition(ExecutionRunning); err != nil {
		t.Fatal(err)
	}
	if err := exec.Transition(ExecutionSuspended); err != nil {
		t.Fatal(err)
	}
	if err := exec.Transition(ExecutionCancelled); err != nil {
		t.Fatal(err)
	}
	if err := exec.AcceptsInteractionResponse(); !errors.Is(err, ErrExecutionTerminal) {
		t.Fatalf("terminal execution accepted response: %v", err)
	}
	// Execution 终止时未完成的 Interaction 也必须被取消，之后无法再处理。
	pending := NewInteraction(exec.TaskID, exec.ID, InteractionReview)
	if err := CancelPendingInteractions(exec, []*Interaction{&pending}); err != nil {
		t.Fatal(err)
	}
	if pending.Status != InteractionCancelled {
		t.Fatalf("pending interaction status = %s, want cancelled", pending.Status)
	}
	if _, err := pending.Settle(InteractionResolved, []byte(`{"ok":true}`), "req-late"); !errors.Is(err, ErrInteractionTerminal) {
		t.Fatalf("pending interaction on ended execution settle = %v, want ErrInteractionTerminal", err)
	}
}
