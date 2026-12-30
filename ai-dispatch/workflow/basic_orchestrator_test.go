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
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowActive, Orchestrator: OrchestratorConfig{MaxConcurrency: 2}}, Plan: PlanRevision{Revision: 1, Plan: WorkflowPlan{Tasks: []TaskSpec{{ID: "a"}, {ID: "b"}, {ID: "c"}}, Dependencies: []TaskDependency{{TaskID: "b", DependsOnTaskID: "a"}}}}, Tasks: []Task{{ID: "a", Status: TaskPending}, {ID: "b", Status: TaskPending}, {ID: "c", Status: TaskPending}}}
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
