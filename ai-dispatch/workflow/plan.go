package workflow

import (
	"errors"
	"fmt"
	"sort"
	"time"
)

var (
	ErrPlanRevisionConflict = errors.New("workflow: plan revision conflict")
	ErrInvalidPlan          = errors.New("workflow: invalid plan")
	ErrTaskAlreadyStarted   = errors.New("workflow: started task cannot be removed from plan")
)

type PlanChangeSet struct {
	AddTasks           []TaskSpec       `json:"add_tasks,omitempty"`
	UpdateTasks        []TaskSpec       `json:"update_tasks,omitempty"`
	RemoveTaskIDs      []string         `json:"remove_task_ids,omitempty"`
	AddDependencies    []TaskDependency `json:"add_dependencies,omitempty"`
	RemoveDependencies []TaskDependency `json:"remove_dependencies,omitempty"`
	// CompletionPolicy replaces the policy for the new revision when non-nil.
	// Task removal never silently changes workflow completion semantics.
	CompletionPolicy *CompletionPolicy `json:"completion_policy,omitempty"`
}

// ApplyPlanChange validates and returns a new immutable revision. The caller
// persists the returned revision with compare-and-swap on ExpectedRevision.
func ApplyPlanChange(current PlanRevision, expectedRevision int64, change PlanChangeSet, taskStates map[string]TaskStatus, turnID string) (PlanRevision, error) {
	if current.Revision != expectedRevision {
		return PlanRevision{}, fmt.Errorf("%w: expected %d, current %d", ErrPlanRevisionConflict, expectedRevision, current.Revision)
	}
	plan := clonePlan(current.Plan)
	if change.CompletionPolicy != nil {
		plan.CompletionPolicy = cloneCompletionPolicy(*change.CompletionPolicy)
	}
	statuses := make(map[string]TaskStatus, len(taskStates)+len(change.AddTasks))
	for id, status := range taskStates {
		statuses[id] = status
	}
	tasks := make(map[string]TaskSpec, len(plan.Tasks))
	for _, spec := range plan.Tasks {
		tasks[spec.ID] = spec
	}

	for _, spec := range change.AddTasks {
		if spec.ID == "" {
			return PlanRevision{}, fmt.Errorf("%w: task id is empty", ErrInvalidPlan)
		}
		if _, exists := tasks[spec.ID]; exists {
			return PlanRevision{}, fmt.Errorf("%w: task %q already exists", ErrInvalidPlan, spec.ID)
		}
		tasks[spec.ID] = cloneTaskSpec(spec)
		statuses[spec.ID] = TaskPending
	}
	updated := make(map[string]struct{}, len(change.UpdateTasks))
	for _, spec := range change.UpdateTasks {
		if spec.ID == "" {
			return PlanRevision{}, fmt.Errorf("%w: updated task id is empty", ErrInvalidPlan)
		}
		if _, exists := tasks[spec.ID]; !exists {
			return PlanRevision{}, fmt.Errorf("%w: task %q does not exist", ErrInvalidPlan, spec.ID)
		}
		if _, duplicate := updated[spec.ID]; duplicate {
			return PlanRevision{}, fmt.Errorf("%w: task %q updated more than once", ErrInvalidPlan, spec.ID)
		}
		for _, removedID := range change.RemoveTaskIDs {
			if removedID == spec.ID {
				return PlanRevision{}, fmt.Errorf("%w: task %q cannot be updated and removed in one revision", ErrInvalidPlan, spec.ID)
			}
		}
		updated[spec.ID] = struct{}{}
		if statuses[spec.ID] != TaskPending {
			return PlanRevision{}, fmt.Errorf("%w: started task %q cannot be modified in the plan", ErrTaskAlreadyStarted, spec.ID)
		}
		tasks[spec.ID] = cloneTaskSpec(spec)
	}
	removed := make(map[string]struct{}, len(change.RemoveTaskIDs))
	for _, id := range change.RemoveTaskIDs {
		if _, exists := tasks[id]; !exists {
			return PlanRevision{}, fmt.Errorf("%w: task %q does not exist", ErrInvalidPlan, id)
		}
		if _, duplicate := removed[id]; duplicate {
			return PlanRevision{}, fmt.Errorf("%w: task %q removed more than once", ErrInvalidPlan, id)
		}
		removed[id] = struct{}{}
		if statuses[id] != TaskPending {
			return PlanRevision{}, fmt.Errorf("%w: %s (%s)", ErrTaskAlreadyStarted, id, statuses[id])
		}
		// Removing a prerequisite also changes the plan of its dependents. Do
		// not silently rewrite a task that has already started.
		for _, edge := range plan.Dependencies {
			if edge.DependsOnTaskID == id && statuses[edge.TaskID] != TaskPending {
				return PlanRevision{}, fmt.Errorf("%w: dependent task %q is already %s", ErrTaskAlreadyStarted, edge.TaskID, statuses[edge.TaskID])
			}
		}
		delete(tasks, id)
		plan.Dependencies = removeTaskEdges(plan.Dependencies, id)
	}
	for _, edge := range change.RemoveDependencies {
		if statuses[edge.TaskID] != TaskPending {
			return PlanRevision{}, fmt.Errorf("%w: dependency owner task %q is already %s", ErrTaskAlreadyStarted, edge.TaskID, statuses[edge.TaskID])
		}
		var found bool
		plan.Dependencies, found = removeEdge(plan.Dependencies, edge)
		if !found {
			return PlanRevision{}, fmt.Errorf("%w: dependency %s -> %s does not exist", ErrInvalidPlan, edge.TaskID, edge.DependsOnTaskID)
		}
	}
	for _, edge := range change.AddDependencies {
		if statuses[edge.TaskID] != TaskPending {
			return PlanRevision{}, fmt.Errorf("%w: dependency owner task %q is already %s", ErrTaskAlreadyStarted, edge.TaskID, statuses[edge.TaskID])
		}
		plan.Dependencies = append(plan.Dependencies, edge)
	}

	plan.Tasks = plan.Tasks[:0]
	for _, spec := range tasks {
		plan.Tasks = append(plan.Tasks, spec)
	}
	sort.Slice(plan.Tasks, func(i, j int) bool { return plan.Tasks[i].ID < plan.Tasks[j].ID })
	if err := ValidatePlan(plan); err != nil {
		return PlanRevision{}, err
	}

	return PlanRevision{
		WorkflowID:      current.WorkflowID,
		Revision:        current.Revision + 1,
		ParentRevision:  current.Revision,
		Plan:            plan,
		ChangeSet:       cloneChangeSet(change),
		CreatedByTurnID: turnID,
		CreatedAt:       time.Now().UTC(),
	}, nil
}

// requiredTaskIDs resolves the default completion set. When no explicit
// required list is supplied, every planned Task is required except those
// explicitly declared optional.
func requiredTaskIDs(plan WorkflowPlan) []string {
	if len(plan.CompletionPolicy.RequiredTaskIDs) > 0 {
		return append([]string(nil), plan.CompletionPolicy.RequiredTaskIDs...)
	}
	optional := make(map[string]struct{}, len(plan.CompletionPolicy.OptionalTaskIDs))
	for _, id := range plan.CompletionPolicy.OptionalTaskIDs {
		optional[id] = struct{}{}
	}
	required := make([]string, 0, len(plan.Tasks)-len(optional))
	for _, task := range plan.Tasks {
		if _, isOptional := optional[task.ID]; !isOptional {
			required = append(required, task.ID)
		}
	}
	return required
}

func optionalTaskIDSet(plan WorkflowPlan) map[string]struct{} {
	required := make(map[string]struct{})
	for _, id := range requiredTaskIDs(plan) {
		required[id] = struct{}{}
	}
	optional := make(map[string]struct{})
	for _, task := range plan.Tasks {
		if _, isRequired := required[task.ID]; !isRequired {
			optional[task.ID] = struct{}{}
		}
	}
	return optional
}

func ValidatePlan(plan WorkflowPlan) error {
	ids := make(map[string]struct{}, len(plan.Tasks))
	for _, spec := range plan.Tasks {
		if spec.ID == "" {
			return fmt.Errorf("%w: task id is empty", ErrInvalidPlan)
		}
		if _, exists := ids[spec.ID]; exists {
			return fmt.Errorf("%w: duplicate task %q", ErrInvalidPlan, spec.ID)
		}
		ids[spec.ID] = struct{}{}
	}

	policyIDs := make(map[string]struct{}, len(plan.CompletionPolicy.RequiredTaskIDs)+len(plan.CompletionPolicy.OptionalTaskIDs))
	for _, id := range append(append([]string(nil), plan.CompletionPolicy.RequiredTaskIDs...), plan.CompletionPolicy.OptionalTaskIDs...) {
		if _, ok := ids[id]; !ok {
			return fmt.Errorf("%w: completion policy references unknown task %q", ErrInvalidPlan, id)
		}
		if _, duplicate := policyIDs[id]; duplicate {
			return fmt.Errorf("%w: task %q appears more than once in completion policy", ErrInvalidPlan, id)
		}
		policyIDs[id] = struct{}{}
	}

	adj := make(map[string][]string, len(ids))
	seenEdges := make(map[TaskDependency]struct{}, len(plan.Dependencies))
	for _, edge := range plan.Dependencies {
		if _, ok := ids[edge.TaskID]; !ok {
			return fmt.Errorf("%w: dependency references unknown task %q", ErrInvalidPlan, edge.TaskID)
		}
		if _, ok := ids[edge.DependsOnTaskID]; !ok {
			return fmt.Errorf("%w: dependency references unknown task %q", ErrInvalidPlan, edge.DependsOnTaskID)
		}
		if edge.TaskID == edge.DependsOnTaskID {
			return fmt.Errorf("%w: task %q depends on itself", ErrInvalidPlan, edge.TaskID)
		}
		if _, exists := seenEdges[edge]; exists {
			return fmt.Errorf("%w: duplicate dependency %s -> %s", ErrInvalidPlan, edge.TaskID, edge.DependsOnTaskID)
		}
		seenEdges[edge] = struct{}{}
		adj[edge.TaskID] = append(adj[edge.TaskID], edge.DependsOnTaskID)
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(ids))
	var visit func(string) error
	visit = func(id string) error {
		switch state[id] {
		case visiting:
			return fmt.Errorf("%w: dependency cycle includes task %q", ErrInvalidPlan, id)
		case visited:
			return nil
		}
		state[id] = visiting
		for _, dependency := range adj[id] {
			if err := visit(dependency); err != nil {
				return err
			}
		}
		state[id] = visited
		return nil
	}
	for id := range ids {
		if state[id] == unvisited {
			if err := visit(id); err != nil {
				return err
			}
		}
	}
	return nil
}

func clonePlan(plan WorkflowPlan) WorkflowPlan {
	out := plan
	out.Tasks = make([]TaskSpec, len(plan.Tasks))
	for i, spec := range plan.Tasks {
		out.Tasks[i] = cloneTaskSpec(spec)
	}
	out.Dependencies = append([]TaskDependency(nil), plan.Dependencies...)
	out.CompletionPolicy.RequiredTaskIDs = append([]string(nil), plan.CompletionPolicy.RequiredTaskIDs...)
	out.CompletionPolicy.OptionalTaskIDs = append([]string(nil), plan.CompletionPolicy.OptionalTaskIDs...)
	return out
}

func cloneTaskSpec(spec TaskSpec) TaskSpec {
	spec.RequiredCapabilities = append([]string(nil), spec.RequiredCapabilities...)
	spec.PreferredAgents = append([]string(nil), spec.PreferredAgents...)
	spec.PreferredRuntimes = append([]string(nil), spec.PreferredRuntimes...)
	return spec
}

func cloneChangeSet(change PlanChangeSet) PlanChangeSet {
	out := change
	out.AddTasks = make([]TaskSpec, len(change.AddTasks))
	for i, spec := range change.AddTasks {
		out.AddTasks[i] = cloneTaskSpec(spec)
	}
	out.UpdateTasks = make([]TaskSpec, len(change.UpdateTasks))
	for i, spec := range change.UpdateTasks {
		out.UpdateTasks[i] = cloneTaskSpec(spec)
	}
	out.RemoveTaskIDs = append([]string(nil), change.RemoveTaskIDs...)
	out.AddDependencies = append([]TaskDependency(nil), change.AddDependencies...)
	out.RemoveDependencies = append([]TaskDependency(nil), change.RemoveDependencies...)
	if change.CompletionPolicy != nil {
		policy := cloneCompletionPolicy(*change.CompletionPolicy)
		out.CompletionPolicy = &policy
	}
	return out
}

func cloneCompletionPolicy(policy CompletionPolicy) CompletionPolicy {
	policy.RequiredTaskIDs = append([]string(nil), policy.RequiredTaskIDs...)
	policy.OptionalTaskIDs = append([]string(nil), policy.OptionalTaskIDs...)
	return policy
}

func removeTaskEdges(edges []TaskDependency, taskID string) []TaskDependency {
	out := edges[:0]
	for _, edge := range edges {
		if edge.TaskID != taskID && edge.DependsOnTaskID != taskID {
			out = append(out, edge)
		}
	}
	return out
}

func removeEdge(edges []TaskDependency, target TaskDependency) ([]TaskDependency, bool) {
	out := make([]TaskDependency, 0, len(edges))
	found := false
	for _, edge := range edges {
		if edge == target && !found {
			found = true
			continue
		}
		out = append(out, edge)
	}
	return out, found
}
