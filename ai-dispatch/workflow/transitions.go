package workflow

import (
	"errors"
	"fmt"
)

var ErrInvalidStateTransition = errors.New("workflow: invalid state transition")

func ValidateWorkflowTransition(from, to WorkflowStatus) error {
	allowed := map[WorkflowStatus]map[WorkflowStatus]bool{
		WorkflowCreated: {WorkflowActive: true, WorkflowWaiting: true, WorkflowCompleted: true, WorkflowFailed: true, WorkflowCancelled: true},
		WorkflowActive:  {WorkflowWaiting: true, WorkflowCompleted: true, WorkflowFailed: true, WorkflowCancelled: true},
		WorkflowWaiting: {WorkflowActive: true, WorkflowCompleted: true, WorkflowFailed: true, WorkflowCancelled: true},
	}
	if allowed[from][to] {
		return nil
	}
	return fmt.Errorf("%w: workflow %s -> %s", ErrInvalidStateTransition, from, to)
}

func ValidateTaskTransition(from, to TaskStatus) error {
	allowed := map[TaskStatus]map[TaskStatus]bool{
		TaskPending:    {TaskInProgress: true, TaskCancelled: true},
		TaskInProgress: {TaskCompleted: true, TaskFailed: true, TaskCancelled: true},
	}
	if allowed[from][to] {
		return nil
	}
	return fmt.Errorf("%w: task %s -> %s", ErrInvalidStateTransition, from, to)
}

func ValidateExecutionTransition(from, to ExecutionStatus) error {
	allowed := map[ExecutionStatus]map[ExecutionStatus]bool{
		ExecutionCreated:      {ExecutionStarting: true, ExecutionFailed: true, ExecutionCancelled: true},
		ExecutionStarting:     {ExecutionStartUnknown: true, ExecutionRunning: true, ExecutionSucceeded: true, ExecutionFailed: true, ExecutionCancelled: true},
		ExecutionStartUnknown: {ExecutionRunning: true, ExecutionSucceeded: true, ExecutionFailed: true, ExecutionCancelled: true},
		ExecutionRunning:      {ExecutionSuspended: true, ExecutionSucceeded: true, ExecutionFailed: true, ExecutionCancelled: true},
		ExecutionSuspended:    {ExecutionRunning: true, ExecutionSucceeded: true, ExecutionFailed: true, ExecutionCancelled: true},
	}
	if allowed[from][to] {
		return nil
	}
	return fmt.Errorf("%w: execution %s -> %s", ErrInvalidStateTransition, from, to)
}
