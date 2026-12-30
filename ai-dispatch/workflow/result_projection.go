package workflow

// BuildWorkflowResult derives the public result from durable Task outcomes.
// It is a projection, not a second mutable result store.
func BuildWorkflowResult(input OrchestrationInput) WorkflowResult {
	result := WorkflowResult{WorkflowID: input.Workflow.ID, Status: input.Workflow.Status}
	for _, task := range input.Tasks {
		item := TaskResultItem{TaskID: task.ID, Result: task.Result, Failure: task.Failure}
		result.TaskResults = append(result.TaskResults, item)
		if task.Result != nil {
			result.Artifacts = append(result.Artifacts, task.Result.Artifacts...)
		}
		if result.Failure == nil && task.Failure != nil {
			copy := *task.Failure
			result.Failure = &copy
		}
	}
	return result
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
