package workflow

import "errors"

var (
	ErrWorkflowNotFound  = errors.New("workflow: workflow not found")
	ErrPlanNotFound      = errors.New("workflow: plan not found")
	ErrTaskStateConflict = errors.New("workflow: task state changed while applying plan revision")
)

// TaskStateSnapshot is the part of Task state that plan mutation must observe.
// Version must change whenever Status changes.
type TaskStateSnapshot struct {
	Status  TaskStatus
	Version int64
}

// PlanState is a consistent read of the current plan and the task states that
// belong to it. Implementations must not return a plan and task states from
// different transactional snapshots.
type PlanState struct {
	Current    PlanRevision
	TaskStates map[string]TaskStateSnapshot
}
