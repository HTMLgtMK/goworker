package workflow

import (
	"errors"
	"testing"
)

func TestWorkflowTransitions(t *testing.T) {
	if err := ValidateWorkflowTransition(WorkflowCreated, WorkflowActive); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWorkflowTransition(WorkflowWaiting, WorkflowActive); err != nil {
		t.Fatal(err)
	}
	if err := ValidateWorkflowTransition(WorkflowCompleted, WorkflowActive); !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf("terminal workflow reopened: %v", err)
	}
}

func TestTaskAndExecutionTransitionsRemainIndependent(t *testing.T) {
	if err := ValidateTaskTransition(TaskInProgress, TaskFailed); err != nil {
		t.Fatal(err)
	}
	if err := ValidateTaskTransition(TaskFailed, TaskInProgress); !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf("terminal task restarted: %v", err)
	}
	if err := ValidateExecutionTransition(ExecutionStartUnknown, ExecutionSucceeded); err != nil {
		t.Fatalf("completion before running acknowledgement should be accepted: %v", err)
	}
	if err := ValidateExecutionTransition(ExecutionFailed, ExecutionRunning); !errors.Is(err, ErrInvalidStateTransition) {
		t.Fatalf("terminal execution restarted: %v", err)
	}
}
