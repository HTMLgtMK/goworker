package workflow

import (
	"context"
	"fmt"
)

// PlanService coordinates validated plan changes with the repository's
// transactional compare-and-swap boundary. It does not decide what the new
// plan should be; that remains an Orchestrator responsibility.
type PlanService struct {
	repository PlanRepository
}

func NewPlanService(repository PlanRepository) (*PlanService, error) {
	if repository == nil {
		return nil, fmt.Errorf("workflow: plan repository is required")
	}
	return &PlanService{repository: repository}, nil
}

func (s *PlanService) ApplyChange(
	ctx context.Context,
	workflowID string,
	expectedRevision int64,
	change PlanChangeSet,
	turnID string,
) (PlanRevision, error) {
	if workflowID == "" {
		return PlanRevision{}, fmt.Errorf("workflow: workflow id is required")
	}

	state, err := s.repository.LoadPlanState(ctx, workflowID)
	if err != nil {
		return PlanRevision{}, err
	}
	if state.Current.WorkflowID != workflowID {
		return PlanRevision{}, fmt.Errorf("workflow: repository returned plan for %q while loading %q", state.Current.WorkflowID, workflowID)
	}
	if state.Current.Revision != expectedRevision {
		return PlanRevision{}, fmt.Errorf("%w: expected %d, current %d", ErrPlanRevisionConflict, expectedRevision, state.Current.Revision)
	}

	statuses := make(map[string]TaskStatus, len(state.TaskStates))
	for id, taskState := range state.TaskStates {
		statuses[id] = taskState.Status
	}
	next, err := ApplyPlanChange(state.Current, expectedRevision, change, statuses, turnID)
	if err != nil {
		return PlanRevision{}, err
	}

	guardedIDs := planMutationGuardedTaskIDs(state.Current.Plan, change)
	expectedVersions := make(map[string]int64, len(guardedIDs))
	for _, id := range guardedIDs {
		taskState, exists := state.TaskStates[id]
		if !exists {
			// Newly-added tasks do not have a persisted Task row yet. Existing
			// tasks must have been included in the consistent PlanState read.
			if containsTaskSpec(state.Current.Plan.Tasks, id) {
				return PlanRevision{}, fmt.Errorf("workflow: missing state snapshot for task %q", id)
			}
			continue
		}
		expectedVersions[id] = taskState.Version
	}

	if err := s.repository.CommitPlanRevision(ctx, workflowID, expectedRevision, expectedVersions, next); err != nil {
		return PlanRevision{}, err
	}
	return next, nil
}

func planMutationGuardedTaskIDs(current WorkflowPlan, change PlanChangeSet) []string {
	seen := make(map[string]struct{})
	ids := make([]string, 0, len(change.UpdateTasks)+len(change.RemoveTaskIDs)+len(change.AddDependencies)+len(change.RemoveDependencies))
	add := func(id string) {
		if id == "" {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for _, task := range change.UpdateTasks {
		add(task.ID)
	}
	for _, id := range change.RemoveTaskIDs {
		add(id)
		for _, edge := range current.Dependencies {
			if edge.DependsOnTaskID == id {
				add(edge.TaskID)
			}
		}
	}
	for _, edge := range change.AddDependencies {
		add(edge.TaskID)
	}
	for _, edge := range change.RemoveDependencies {
		add(edge.TaskID)
	}
	return ids
}

func containsTaskSpec(tasks []TaskSpec, id string) bool {
	for _, task := range tasks {
		if task.ID == id {
			return true
		}
	}
	return false
}
