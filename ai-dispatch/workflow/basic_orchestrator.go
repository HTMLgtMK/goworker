package workflow

import (
	"context"
	"fmt"
	"sort"
	"strconv"
)

// BasicRuleDecisionEngine is a deterministic baseline orchestration policy.
// It dispatches ready tasks, retries failed executions within policy, routes
// successful work through Review, and completes/fails the Workflow.
type BasicRuleDecisionEngine struct{}

func (BasicRuleDecisionEngine) Decide(_ context.Context, input OrchestrationInput) (OrchestrationDecision, error) {
	prefix := input.Trigger.ID
	if prefix == "" {
		prefix = "version-" + strconv.FormatInt(input.Workflow.Version, 10)
	}
	decision := OrchestrationDecision{PolicyVersion: "basic-rule-v1"}
	add := func(action WorkflowAction) {
		action.ID = prefix + ":" + action.ID
		action.IdempotencyKey = prefix + ":" + action.IdempotencyKey
		decision.Actions = append(decision.Actions, action)
	}
	addStable := func(action WorkflowAction, key string) {
		action.ID = key
		action.IdempotencyKey = key
		decision.Actions = append(decision.Actions, action)
	}
	if input.Workflow.Status == WorkflowCreated {
		addStable(WorkflowAction{ID: "start", Type: ActionStartWorkflow}, "start:"+input.Workflow.ID)
		return decision, nil
	}
	if input.Workflow.Status == WorkflowWaiting {
		add(WorkflowAction{ID: "wait", Type: ActionWait, IdempotencyKey: "wait"})
		return decision, nil
	}
	if input.Workflow.Status != WorkflowActive {
		add(WorkflowAction{ID: "wait-terminal", Type: ActionWait, IdempotencyKey: "wait-terminal"})
		return decision, nil
	}
	if hasPendingInteraction(input.Interactions) {
		add(WorkflowAction{ID: "wait-interaction", Type: ActionWait, IdempotencyKey: "wait-interaction"})
		return decision, nil
	}

	taskByID := make(map[string]Task, len(input.Tasks))
	for _, task := range input.Tasks {
		taskByID[task.ID] = task
	}
	latest := make(map[string]Execution)
	active := 0
	for _, execution := range input.Executions {
		if execution.Status.Active() {
			active++
		}
		current, ok := latest[execution.TaskID]
		if !ok || execution.Sequence > current.Sequence {
			latest[execution.TaskID] = execution
		}
	}
	latestTaskIDs := make([]string, 0, len(latest))
	for taskID := range latest {
		latestTaskIDs = append(latestTaskIDs, taskID)
	}
	sort.Strings(latestTaskIDs)
	// A resolved Review is the acceptance decision, not a Task state.
	for _, interaction := range input.Interactions {
		if interaction.Type != InteractionReview || interaction.Status != InteractionResolved || interaction.TaskID == "" {
			continue
		}
		task, exists := taskByID[interaction.TaskID]
		if !exists || task.Status != TaskInProgress {
			continue
		}
		executionID := latestExecutionID(latest, task.ID)
		accepted, ok := interaction.Response["accepted"].(bool)
		if !ok {
			failure := Failure{Class: "acceptance", Code: "review_invalid_response", Message: "Review response is missing a boolean accepted field", Retryable: false}
			addStable(WorkflowAction{ID: "fail-task:" + task.ID, Type: ActionFailTask, TaskID: task.ID, Failure: &failure}, "fail-task:"+input.Workflow.ID+":"+task.ID+":"+executionID)
			return decision, nil
		}
		if accepted {
			result := TaskResult{Summary: "Reviewed and accepted", AcceptanceStatus: "accepted"}
			if execution, ok := latest[task.ID]; ok && execution.Result != nil {
				result.Summary = execution.Result.Summary
				result.Artifacts = execution.Result.Artifacts
			}
			addStable(WorkflowAction{ID: "complete-task:" + task.ID, Type: ActionCompleteTask, TaskID: task.ID, TaskResult: &result}, "complete-task:"+input.Workflow.ID+":"+task.ID+":"+executionID)
		} else {
			failure := Failure{Class: "acceptance", Code: "review_rejected", Message: "Task result was rejected during review", Retryable: false}
			addStable(WorkflowAction{ID: "fail-task:" + task.ID, Type: ActionFailTask, TaskID: task.ID, Failure: &failure}, "fail-task:"+input.Workflow.ID+":"+task.ID+":"+executionID)
		}
		return decision, nil
	}

	// Successful execution requires a separate acceptance/review interaction.
	for _, taskID := range latestTaskIDs {
		execution := latest[taskID]
		task, ok := taskByID[taskID]
		if !ok || task.Status != TaskInProgress || execution.Status != ExecutionSucceeded {
			continue
		}
		reviewExists := false
		for _, interaction := range input.Interactions {
			if interaction.TaskID == taskID && interaction.Type == InteractionReview {
				reviewExists = true
				break
			}
		}
		if !reviewExists {
			request := &InteractionRequest{Type: InteractionReview, Request: map[string]any{"execution_id": execution.ID, "summary": summaryOf(execution.Result), "artifacts": artifactsOf(execution.Result)}}
			addStable(WorkflowAction{ID: "review:" + taskID, Type: ActionRequestInteraction, TaskID: taskID, Interaction: request}, "review:"+input.Workflow.ID+":"+execution.ID)
			return decision, nil
		}
	}

	// Failed Execution does not fail its Task until retry policy is exhausted.
	for _, taskID := range latestTaskIDs {
		execution := latest[taskID]
		task, ok := taskByID[taskID]
		if !ok || task.Status != TaskInProgress || (execution.Status != ExecutionFailed && execution.Status != ExecutionCancelled) {
			continue
		}
		retries := int(execution.Sequence) - 1
		maxRetries := input.Plan.Plan.FailurePolicy.MaxRetries
		retryable := execution.Status == ExecutionFailed && (execution.Failure == nil || execution.Failure.Retryable)
		if retries < maxRetries && retryable {
			constraints := DispatchConstraints{}
			switch input.Plan.Plan.FailurePolicy.RetryMode {
			case "another_agent":
				constraints.ExcludedAgentIDs = []string{execution.AgentID}
				if execution.AgentID == "" {
					constraints.ExcludedRuntimeIDs = []string{execution.RuntimeID}
				}
			case "another_runtime":
				constraints.ExcludedRuntimeIDs = []string{execution.RuntimeID}
			default:
				constraints.PreferredAgentID = execution.AgentID
				constraints.PreferredRuntimeID = execution.RuntimeID
			}
			addStable(WorkflowAction{ID: "retry:" + taskID + ":" + execution.ID, Type: ActionRetryExecution, TaskID: taskID, DispatchConstraints: constraints, ExpectedPlanRevision: input.Workflow.CurrentPlanRevision}, "retry:"+input.Workflow.ID+":"+taskID+":"+execution.ID)
			return decision, nil
		}
		if input.Plan.Plan.FailurePolicy.OnExhausted == "require_human" {
			exists := false
			for _, interaction := range input.Interactions {
				if interaction.TaskID == taskID && interaction.Status == InteractionPending {
					exists = true
				}
			}
			if !exists {
				request := &InteractionRequest{Type: InteractionReview, Request: map[string]any{"execution_id": execution.ID, "failure": execution.Failure, "reason": "retry_exhausted"}}
				addStable(WorkflowAction{ID: "failure-review:" + taskID, Type: ActionRequestInteraction, TaskID: taskID, Interaction: request}, "failure-review:"+input.Workflow.ID+":"+execution.ID)
				return decision, nil
			}
			continue
		}
		if input.Plan.Plan.FailurePolicy.OnExhausted == "wait" {
			add(WorkflowAction{ID: "wait-failure:" + taskID, Type: ActionWait, IdempotencyKey: "wait-failure:" + taskID})
			return decision, nil
		}
		failure := Failure{Class: "execution", Code: "retry_exhausted", Message: failureMessage(execution.Failure), Retryable: false}
		add(WorkflowAction{ID: "fail-task:" + taskID, Type: ActionFailTask, IdempotencyKey: "fail-task:" + taskID, TaskID: taskID, Failure: &failure})
		return decision, nil
	}

	// A pending task whose prerequisite has failed can never become ready.
	for _, edge := range input.Plan.Plan.Dependencies {
		dependent, dependentExists := taskByID[edge.TaskID]
		prerequisite, prerequisiteExists := taskByID[edge.DependsOnTaskID]
		if dependentExists && prerequisiteExists && dependent.Status == TaskPending && (prerequisite.Status == TaskFailed || prerequisite.Status == TaskCancelled) {
			failure := Failure{Class: "workflow", Code: "dependency_failed", Message: fmt.Sprintf("task %s is blocked by prerequisite %s (%s)", edge.TaskID, edge.DependsOnTaskID, prerequisite.Status)}
			addStable(WorkflowAction{ID: "fail-workflow-dependency:" + edge.TaskID, Type: ActionFailWorkflow, Failure: &failure, ExpectedPlanRevision: input.Workflow.CurrentPlanRevision}, "fail-workflow:"+input.Workflow.ID+":dependency:"+edge.TaskID)
			return decision, nil
		}
	}

	// Enforce completion policy before scheduling more work.
	required := input.Plan.Plan.CompletionPolicy.RequiredTaskIDs
	if len(required) == 0 {
		for _, spec := range input.Plan.Plan.Tasks {
			required = append(required, spec.ID)
		}
	}
	allDone := true
	for _, id := range required {
		task, ok := taskByID[id]
		if !ok {
			allDone = false
			continue
		}
		if task.Status == TaskFailed && !input.Plan.Plan.CompletionPolicy.AllowFailedTasks {
			failure := Failure{Class: "workflow", Code: "required_task_failed", Message: fmt.Sprintf("required task %s failed", id)}
			addStable(WorkflowAction{ID: "fail-workflow", Type: ActionFailWorkflow, Failure: &failure, ExpectedPlanRevision: input.Workflow.CurrentPlanRevision}, "fail-workflow:"+input.Workflow.ID+":required:"+id)
			return decision, nil
		}
		if task.Status != TaskCompleted && !(task.Status == TaskFailed && input.Plan.Plan.CompletionPolicy.AllowFailedTasks) {
			allDone = false
		}
	}
	if allDone {
		addStable(WorkflowAction{ID: "complete-workflow", Type: ActionCompleteWorkflow, ExpectedPlanRevision: input.Workflow.CurrentPlanRevision}, "complete-workflow:"+input.Workflow.ID+":"+strconv.FormatInt(input.Workflow.CurrentPlanRevision, 10))
		return decision, nil
	}

	maxConcurrency := input.Workflow.Orchestrator.MaxConcurrency
	if maxConcurrency <= 0 {
		maxConcurrency = 4
	}
	slots := maxConcurrency - active
	if slots <= 0 {
		add(WorkflowAction{ID: "wait-capacity", Type: ActionWait, IdempotencyKey: "wait-capacity"})
		return decision, nil
	}
	dependencies := make(map[string][]string)
	for _, edge := range input.Plan.Plan.Dependencies {
		dependencies[edge.TaskID] = append(dependencies[edge.TaskID], edge.DependsOnTaskID)
	}
	for _, spec := range input.Plan.Plan.Tasks {
		task, ok := taskByID[spec.ID]
		if !ok || task.Status != TaskPending {
			continue
		}
		ready := true
		for _, dependency := range dependencies[spec.ID] {
			if taskByID[dependency].Status != TaskCompleted {
				ready = false
				break
			}
		}
		if !ready {
			continue
		}
		addStable(WorkflowAction{ID: "dispatch:" + task.ID, Type: ActionDispatchTask, TaskID: task.ID, ExpectedPlanRevision: input.Workflow.CurrentPlanRevision}, "dispatch:"+input.Workflow.ID+":"+task.ID+":"+strconv.FormatInt(input.Workflow.CurrentPlanRevision, 10))
		slots--
		if slots == 0 {
			break
		}
	}
	if len(decision.Actions) == 0 {
		add(WorkflowAction{ID: "wait-no-ready-task", Type: ActionWait, IdempotencyKey: "wait-no-ready-task"})
	}
	return decision, nil
}
func hasPendingInteraction(interactions []Interaction) bool {
	for _, v := range interactions {
		if v.Status == InteractionPending {
			return true
		}
	}
	return false
}
func summaryOf(result *ExecutionResult) string {
	if result == nil {
		return ""
	}
	return result.Summary
}
func artifactsOf(result *ExecutionResult) []Artifact {
	if result == nil {
		return nil
	}
	return result.Artifacts
}
func failureMessage(failure *Failure) string {
	if failure == nil {
		return "Execution failed and retry policy was exhausted"
	}
	return failure.Message
}

func latestExecutionID(latest map[string]Execution, taskID string) string {
	if execution, ok := latest[taskID]; ok {
		return execution.ID
	}
	return "no-execution"
}
