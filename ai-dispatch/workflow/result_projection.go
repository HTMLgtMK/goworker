package workflow

// BuildWorkflowResult derives the public result from durable Workflow and Task
// outcomes. It is a projection, not a second mutable result store.
//
// Failure precedence: a Workflow-level Failure is authoritative because it is
// written by the orchestration decision that terminated the Workflow (e.g.
// dependency_failed while the dependent Task is still pending). Only when the
// Workflow carries no Failure do we fall back to a Task Failure, picking the
// lexicographically smallest failing TaskID so the projection stays stable
// regardless of storage iteration order. Every per-Task failure remains visible
// in TaskResults; the top-level Failure is a representative, not an aggregate.
func BuildWorkflowResult(input OrchestrationInput) WorkflowResult {
	result := WorkflowResult{WorkflowID: input.Workflow.ID, Status: input.Workflow.Status}
	for _, task := range input.Tasks {
		item := TaskResultItem{TaskID: task.ID, Result: task.Result, Failure: task.Failure}
		result.TaskResults = append(result.TaskResults, item)
		if task.Result != nil {
			result.Artifacts = append(result.Artifacts, task.Result.Artifacts...)
		}
	}
	if input.Workflow.Failure != nil {
		failure := *input.Workflow.Failure
		result.Failure = &failure
		return result
	}
	result.Failure = firstTaskFailure(input.Tasks)
	return result
}

func firstTaskFailure(tasks []Task) *Failure {
	var chosen *Failure
	chosenID := ""
	for _, task := range tasks {
		if task.Failure == nil {
			continue
		}
		if chosen == nil || task.ID < chosenID {
			failure := *task.Failure
			chosen = &failure
			chosenID = task.ID
		}
	}
	return chosen
}
func BuildFeatureResult(feature Feature, workflows []WorkflowResult) FeatureResult {
	result := FeatureResult{FeatureID: feature.ID, Workflows: workflows, Status: FeatureActive}
	if len(workflows) == 0 {
		result.Status = feature.Status
		return result
	}
	allCompleted, allCancelled, hasActive, hasFailed := true, true, false, false
	for _, workflow := range workflows {
		if workflow.Status != WorkflowCompleted {
			allCompleted = false
		}
		if workflow.Status != WorkflowCancelled {
			allCancelled = false
		}
		if workflow.Status == WorkflowFailed {
			hasFailed = true
		}
		if workflow.Status == WorkflowCreated || workflow.Status == WorkflowActive || workflow.Status == WorkflowWaiting {
			hasActive = true
		}
	}
	switch {
	case hasActive:
		result.Status = FeatureActive
	case allCompleted:
		result.Status = FeatureCompleted
	case allCancelled:
		result.Status = FeatureCancelled
	case hasFailed:
		result.Status = FeatureFailed
	default:
		result.Status = feature.Status
	}
	return result
}
