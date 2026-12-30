package workflow

import (
	"context"
	"errors"
)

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

// PlanRepository is the persistence boundary required by PlanService.
type PlanRepository interface {
	LoadPlanState(ctx context.Context, workflowID string) (PlanState, error)

	// CommitPlanRevision must atomically:
	//   - compare the current plan revision with expectedRevision;
	//   - compare versions of every task in expectedTaskVersions;
	//   - persist revision as the next immutable revision;
	//   - advance the workflow's current plan revision.
	// It must return ErrPlanRevisionConflict or ErrTaskStateConflict on CAS failure.
	CommitPlanRevision(
		ctx context.Context,
		workflowID string,
		expectedRevision int64,
		expectedTaskVersions map[string]int64,
		revision PlanRevision,
	) error
}
