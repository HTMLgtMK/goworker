package workflow

import (
	"context"
	"testing"
)

func TestBasicRuleDecisionEngineStartsCreatedWorkflow(t *testing.T) {
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowCreated}})
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionStartWorkflow {
		t.Fatalf("unexpected decision: %+v", decision)
	}
	if err := ValidateDecision(decision); err != nil {
		t.Fatal(err)
	}
}
func TestBasicRuleDecisionEngineDispatchesOnlyReadyTasks(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive, CurrentPlanRevision: 1, Orchestrator: OrchestratorConfig{MaxConcurrency: 2}}, Plan: PlanRevision{Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}, {ID: "b"}, {ID: "c"}}, Dependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}}}}, Tasks: []Task{{ID: "a", Status: TaskPending}, {ID: "b", Status: TaskPending}, {ID: "c", Status: TaskPending}}}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 2 {
		t.Fatalf("expected two independent ready tasks, got %+v", decision)
	}
	for _, action := range decision.Actions {
		if action.TaskID == "b" {
			t.Fatal("dependent task dispatched before prerequisite")
		}
	}
	if err := ValidateDecision(decision); err != nil {
		t.Fatal(err)
	}
}
func TestBasicRuleDecisionEngineReviewsSuccessfulExecution(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive}, Plan: PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}, Tasks: []Task{{ID: "a", Status: TaskInProgress}}, Executions: []Execution{{ID: "e", TaskID: "a", Sequence: 1, Status: ExecutionSucceeded, Result: &ExecutionResult{Summary: "done"}}}}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionRequestInteraction || decision.Actions[0].Interaction.Type != InteractionReview {
		t.Fatalf("expected review interaction, got %+v", decision)
	}
}
func TestBasicRuleDecisionEngineRetriesFailedExecutionWithinPolicy(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive}, Plan: PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}, FailurePolicy: FailurePolicy{MaxRetries: 1}}}, Tasks: []Task{{ID: "a", Status: TaskInProgress}}, Executions: []Execution{{ID: "e1", TaskID: "a", Sequence: 1, Status: ExecutionFailed, Failure: &Failure{Message: "transient", Retryable: true}}}}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionRetryExecution {
		t.Fatalf("expected retry, got %+v", decision)
	}
}
func TestBasicRuleDecisionEngineCompletesAfterAcceptance(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive}, Plan: PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}}, Tasks: []Task{{ID: "a", Status: TaskInProgress}}, Executions: []Execution{{ID: "e", TaskID: "a", Sequence: 1, Status: ExecutionSucceeded, Result: &ExecutionResult{Summary: "done"}}}, Interactions: []Interaction{{ID: "i", TaskID: "a", Type: InteractionReview, Status: InteractionResolved, Response: map[string]any{"accepted": true}}}}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionCompleteTask || decision.Actions[0].TaskResult.AcceptanceStatus != "accepted" {
		t.Fatalf("expected task completion, got %+v", decision)
	}
}

func TestBasicRuleDecisionEngineFailsTaskOnMalformedReviewResponse(t *testing.T) {
	cases := []struct {
		name     string
		response map[string]any
	}{
		{name: "missing accepted", response: map[string]any{}},
		{name: "non-boolean accepted", response: map[string]any{"accepted": "yes"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := OrchestrationInput{
				Workflow:     Workflow{ID: "wf", Status: WorkflowActive},
				Plan:         PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}}}},
				Tasks:        []Task{{ID: "a", Status: TaskInProgress}},
				Executions:   []Execution{{ID: "e", TaskID: "a", Sequence: 1, Status: ExecutionSucceeded, Result: &ExecutionResult{Summary: "done"}}},
				Interactions: []Interaction{{ID: "i", TaskID: "a", Type: InteractionReview, Status: InteractionResolved, Response: tc.response}},
			}
			decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
			if err != nil {
				t.Fatal(err)
			}
			if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionFailTask {
				t.Fatalf("expected malformed review to fail task, got %+v", decision)
			}
			if decision.Actions[0].Failure == nil || decision.Actions[0].Failure.Code != "review_invalid_response" {
				t.Fatalf("unexpected failure payload: %+v", decision.Actions[0].Failure)
			}
			if err := ValidateDecision(decision); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBasicRuleDecisionEngineDispatchIdempotencySurvivesNewTrigger(t *testing.T) {
	base := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive, CurrentPlanRevision: 4}, Plan: PlanRevision{Revision: 4, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "task-a"}}}}, Tasks: []Task{{ID: "task-a", Status: TaskPending}}}
	firstInput := base
	firstInput.Trigger = WorkflowEvent{ID: "event-1"}
	secondInput := base
	secondInput.Trigger = WorkflowEvent{ID: "event-2"}
	first, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), firstInput)
	if err != nil {
		t.Fatal(err)
	}
	second, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), secondInput)
	if err != nil {
		t.Fatal(err)
	}
	if first.Actions[0].ID != second.Actions[0].ID || first.Actions[0].IdempotencyKey != second.Actions[0].IdempotencyKey {
		t.Fatalf("dispatch action identity changed across triggers: %+v / %+v", first.Actions[0], second.Actions[0])
	}
	if stableExecutionID("wf", first.Actions[0].IdempotencyKey) != stableExecutionID("wf", second.Actions[0].IdempotencyKey) {
		t.Fatal("execution id is not stable")
	}
}

func TestBasicRuleDecisionEngineTaskInteractionDoesNotBlockOtherTasks(t *testing.T) {
	input := OrchestrationInput{
		Workflow:     Workflow{ID: "wf", Status: WorkflowActive, Orchestrator: OrchestratorConfig{MaxConcurrency: 2}},
		Plan:         PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "reviewed-task"}, {ID: "ready-task"}}}},
		Tasks:        []Task{{ID: "reviewed-task", Status: TaskInProgress}, {ID: "ready-task", Status: TaskPending}},
		Executions:   []Execution{{ID: "exec-1", TaskID: "reviewed-task", Sequence: 1, Status: ExecutionSucceeded}},
		Interactions: []Interaction{{ID: "review-1", TaskID: "reviewed-task", Type: InteractionReview, Status: InteractionPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionDispatchTask || decision.Actions[0].TaskID != "ready-task" {
		t.Fatalf("task-scoped interaction blocked unrelated work: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineWorkflowInteractionBlocksScheduling(t *testing.T) {
	input := OrchestrationInput{
		Workflow:     Workflow{ID: "wf", Status: WorkflowActive},
		Plan:         PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "ready-task"}}}},
		Tasks:        []Task{{ID: "ready-task", Status: TaskPending}},
		Interactions: []Interaction{{ID: "global-gate", Type: InteractionApproval, Status: InteractionPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionWait {
		t.Fatalf("workflow-scoped interaction did not block scheduling: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineOptionalTaskDoesNotBlockCompletionWhenNotStarted(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowActive},
		Plan: PlanRevision{Plan: WorkflowPlan{
			Tasks:            []TaskSpec{{ID: "required"}, {ID: "optional"}},
			CompletionPolicy: CompletionPolicy{OptionalTaskIDs: []string{"optional"}},
		}},
		Tasks: []Task{{ID: "required", Status: TaskCompleted}, {ID: "optional", Status: TaskPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionCompleteWorkflow {
		t.Fatalf("pending optional task blocked completion: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineWaitsForStartedOptionalTaskToSettle(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowActive},
		Plan: PlanRevision{Plan: WorkflowPlan{
			Tasks:            []TaskSpec{{ID: "required"}, {ID: "optional"}},
			CompletionPolicy: CompletionPolicy{OptionalTaskIDs: []string{"optional"}},
		}},
		Tasks:        []Task{{ID: "required", Status: TaskCompleted}, {ID: "optional", Status: TaskInProgress}},
		Interactions: []Interaction{{ID: "review", TaskID: "optional", Type: InteractionReview, Status: InteractionPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range decision.Actions {
		if action.Type == ActionCompleteWorkflow {
			t.Fatal("workflow completed while an optional task was still in progress")
		}
	}
}

func TestBasicRuleDecisionEngineFailsWorkflowWhenRequiredTaskIsCancelled(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowActive},
		Plan:     PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "required"}}}},
		Tasks:    []Task{{ID: "required", Status: TaskCancelled}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionFailWorkflow {
		t.Fatalf("cancelled required task left workflow waiting indefinitely: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineTaskInteractionBlocksOnlyItsTask(t *testing.T) {
	input := OrchestrationInput{
		Workflow:     Workflow{ID: "wf", Status: WorkflowActive, Orchestrator: OrchestratorConfig{MaxConcurrency: 2}},
		Plan:         PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "gated-task"}, {ID: "ready-task"}}}},
		Tasks:        []Task{{ID: "gated-task", Status: TaskPending}, {ID: "ready-task", Status: TaskPending}},
		Interactions: []Interaction{{ID: "approval", TaskID: "gated-task", Type: InteractionApproval, Status: InteractionPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionDispatchTask || decision.Actions[0].TaskID != "ready-task" {
		t.Fatalf("task gate was not isolated to its task: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineDefersWorkflowFailureUntilActiveExecutionsSettle(t *testing.T) {
	input := OrchestrationInput{
		Workflow:   Workflow{ID: "wf", Status: WorkflowActive},
		Plan:       PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "failed"}, {ID: "still-running"}}}},
		Tasks:      []Task{{ID: "failed", Status: TaskFailed}, {ID: "still-running", Status: TaskInProgress}},
		Executions: []Execution{{ID: "exec-running", TaskID: "still-running", Status: ExecutionRunning}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionWait {
		t.Fatalf("workflow failure was not deferred while another execution is active: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineReviewIsBoundToItsExecution(t *testing.T) {
	input := OrchestrationInput{
		Workflow:     Workflow{ID: "wf", Status: WorkflowActive},
		Plan:         PlanRevision{Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "task-a"}}}},
		Tasks:        []Task{{ID: "task-a", Status: TaskInProgress}},
		Executions:   []Execution{{ID: "exec-new", TaskID: "task-a", Sequence: 2, Status: ExecutionSucceeded, Result: &ExecutionResult{Summary: "new"}}},
		Interactions: []Interaction{{ID: "old-review", TaskID: "task-a", ExecutionID: "exec-old", Type: InteractionReview, Status: InteractionResolved, Response: map[string]any{"accepted": true}}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionRequestInteraction || decision.Actions[0].ExecutionID != "exec-new" {
		t.Fatalf("stale review was applied to a newer execution: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineSkipsOptionalTaskWithFailedDependency(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowActive, CurrentPlanRevision: 1},
		Plan: PlanRevision{Plan: WorkflowPlan{
			Tasks:            []TaskSpec{{ID: "required"}, {ID: "optional-prerequisite"}, {ID: "optional-dependent"}},
			Dependencies:     []TaskDependency{{TaskID: "optional-dependent", DependsOnTaskID: "optional-prerequisite"}},
			CompletionPolicy: CompletionPolicy{OptionalTaskIDs: []string{"optional-prerequisite", "optional-dependent"}},
		}},
		Tasks: []Task{{ID: "required", Status: TaskCompleted}, {ID: "optional-prerequisite", Status: TaskFailed}, {ID: "optional-dependent", Status: TaskPending}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionCompleteWorkflow {
		t.Fatalf("failed optional dependency should not fail or block the Workflow: %+v", decision.Actions)
	}
}

func TestBasicRuleDecisionEngineHonorsHumanRetryAuthorizationBeyondRetryLimit(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowActive, CurrentPlanRevision: 1},
		Plan: PlanRevision{Plan: WorkflowPlan{
			Tasks:         []TaskSpec{{ID: "task-a"}},
			FailurePolicy: FailurePolicy{MaxRetries: 1, RetryMode: "same_agent", OnExhausted: "require_human"},
		}},
		Tasks:      []Task{{ID: "task-a", Status: TaskInProgress}},
		Executions: []Execution{{ID: "exec-3", TaskID: "task-a", Sequence: 3, Status: ExecutionFailed, Failure: &Failure{Retryable: true}, RetryAuthorized: true}},
	}
	decision, err := (BasicRuleDecisionEngine{}).Decide(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.Actions) != 1 || decision.Actions[0].Type != ActionRetryExecution {
		t.Fatalf("human retry authorization should override the retry limit once: %+v", decision.Actions)
	}
}
