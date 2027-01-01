package workflow

import (
	"context"
	"fmt"
)

// PlanService coordinates validated plan changes inside the workflow's unit
// of work. The plan revision and its business event are committed atomically.
type PlanService struct {
	unitOfWork WorkflowUnitOfWork
}

func NewPlanService(unitOfWork WorkflowUnitOfWork) (*PlanService, error) {
	if unitOfWork == nil {
		return nil, fmt.Errorf("workflow: unit of work is required")
	}
	return &PlanService{unitOfWork: unitOfWork}, nil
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

	var committed PlanRevision
	err := s.unitOfWork.WithinWorkflowTransaction(ctx, workflowID, func(tx WorkflowTx) error {
		if turnID != "" {
			existing, found, err := tx.FindPlanRevisionByCreator(ctx, turnID)
			if err != nil {
				return err
			}
			if found {
				committed = existing
				return nil
			}
		}
		state, err := tx.LoadPlanState(ctx)
		if err != nil {
			return err
		}
		if state.Current.WorkflowID != workflowID {
			return fmt.Errorf("workflow: transaction returned plan for %q while loading %q", state.Current.WorkflowID, workflowID)
		}
		if state.Current.Revision != expectedRevision {
			return fmt.Errorf("%w: expected %d, current %d", ErrPlanRevisionConflict, expectedRevision, state.Current.Revision)
		}

		statuses := make(map[string]TaskStatus, len(state.TaskStates))
		for id, taskState := range state.TaskStates {
			statuses[id] = taskState.Status
		}
		next, err := ApplyPlanChange(state.Current, expectedRevision, change, statuses, turnID)
		if err != nil {
			return err
		}

		guardedIDs := planMutationGuardedTaskIDs(state.Current.Plan, change)
		expectedVersions := make(map[string]int64, len(guardedIDs))
		for _, id := range guardedIDs {
			taskState, exists := state.TaskStates[id]
			if !exists {
				// Newly-added tasks do not have a persisted Task row yet. Existing
				// tasks must be present in the consistent transaction snapshot.
				if containsTaskSpec(state.Current.Plan.Tasks, id) {
					return fmt.Errorf("workflow: missing state snapshot for task %q", id)
				}
				continue
			}
			expectedVersions[id] = taskState.Version
		}

		if err := tx.CommitPlanRevision(ctx, expectedRevision, expectedVersions, next); err != nil {
			return err
		}
		event := WorkflowEvent{
			ID:           fmt.Sprintf("plan-revision:%s:%d", workflowID, next.Revision),
			Type:         EventPlanRevised,
			WorkflowID:   workflowID,
			PlanRevision: next.Revision,
			OccurredAt:   next.CreatedAt,
		}
		if err := tx.AppendWorkflowEvents(ctx, event); err != nil {
			return err
		}
		committed = next
		return nil
	})
	if err != nil {
		return PlanRevision{}, err
	}
	return committed, nil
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
