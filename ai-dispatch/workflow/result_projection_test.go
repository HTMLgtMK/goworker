package workflow

import "testing"

func TestBuildFeatureResultWaitsForActiveWorkflowBeforeFailure(t *testing.T) {
	feature := Feature{ID: "feature", Status: FeatureAccepted}
	result := BuildFeatureResult(feature, []WorkflowResult{{WorkflowID: "failed", Status: WorkflowFailed}, {WorkflowID: "running", Status: WorkflowActive}})
	if result.Status != FeatureActive {
		t.Fatalf("got %s, want active while another workflow is running", result.Status)
	}
	result = BuildFeatureResult(feature, []WorkflowResult{{WorkflowID: "failed", Status: WorkflowFailed}, {WorkflowID: "done", Status: WorkflowCompleted}})
	if result.Status != FeatureFailed {
		t.Fatalf("got %s, want failed", result.Status)
	}
}
func TestBuildWorkflowResultAggregatesTaskArtifactsAndFailure(t *testing.T) {
	input := OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowFailed}, Tasks: []Task{{ID: "a", Result: &TaskResult{Summary: "done", Artifacts: []Artifact{{ID: "artifact"}}}}, {ID: "b", Failure: &Failure{Code: "failed"}}}}
	result := BuildWorkflowResult(input)
	if result.WorkflowID != "wf" || result.Status != WorkflowFailed || len(result.Artifacts) != 1 || result.Failure == nil || result.Failure.Code != "failed" {
		t.Fatalf("unexpected result projection: %+v", result)
	}
}

func TestBuildWorkflowResultPrefersWorkflowFailure(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowFailed, Failure: &Failure{Class: "workflow", Code: "required_task_failed", Message: "required task task-a failed"}},
		Tasks: []Task{
			{ID: "task-a", Status: TaskFailed, Failure: &Failure{Class: "execution", Code: "retry_exhausted", Message: "boom"}},
			{ID: "task-b", Status: TaskCompleted, Result: &TaskResult{Summary: "done"}},
		},
	}
	result := BuildWorkflowResult(input)
	if result.Failure == nil || result.Failure.Class != "workflow" || result.Failure.Code != "required_task_failed" {
		t.Fatalf("expected workflow failure to win over task failure, got %+v", result.Failure)
	}
	result.Failure.Code = "mutated"
	if input.Workflow.Failure.Code != "required_task_failed" {
		t.Fatal("projection must copy the workflow failure instead of aliasing it")
	}
}

func TestBuildWorkflowResultCarriesDependencyFailureWhileDependentTaskPending(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{
			ID:      "wf",
			Status:  WorkflowFailed,
			Failure: &Failure{Class: "workflow", Code: "dependency_failed", Message: "task task-b is blocked by prerequisite task-a (failed)"},
		},
		Tasks: []Task{
			{ID: "task-a", Status: TaskFailed, Failure: &Failure{Class: "execution", Code: "retry_exhausted", Message: "boom"}},
			{ID: "task-b", Status: TaskPending},
		},
	}
	result := BuildWorkflowResult(input)
	if result.Failure == nil || result.Failure.Class != "workflow" || result.Failure.Code != "dependency_failed" {
		t.Fatalf("dependency failure must surface in workflow result, got %+v", result.Failure)
	}
	if len(result.TaskResults) != 2 || result.TaskResults[1].Failure != nil {
		t.Fatalf("pending dependent task must stay failure-free in per-task results: %+v", result.TaskResults)
	}
}

func TestBuildWorkflowResultFallsBackToTaskFailureWithoutWorkflowFailure(t *testing.T) {
	input := OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowFailed},
		Tasks: []Task{
			{ID: "task-a", Status: TaskFailed, Failure: &Failure{Class: "execution", Code: "retry_exhausted", Message: "boom"}},
			{ID: "task-b", Status: TaskCompleted, Result: &TaskResult{Summary: "ok"}},
		},
	}
	result := BuildWorkflowResult(input)
	if result.Failure == nil || result.Failure.Class != "execution" || result.Failure.Code != "retry_exhausted" {
		t.Fatalf("expected task failure fallback, got %+v", result.Failure)
	}
	noFailures := BuildWorkflowResult(OrchestrationInput{
		Workflow: Workflow{ID: "wf", Status: WorkflowCompleted},
		Tasks:    []Task{{ID: "task-a", Status: TaskCompleted, Result: &TaskResult{Summary: "ok"}}},
	})
	if noFailures.Failure != nil {
		t.Fatalf("expected nil failure without workflow or task failures, got %+v", noFailures.Failure)
	}
}

func TestBuildWorkflowResultFallsBackToLowestTaskFailureDeterministically(t *testing.T) {
	taskA := Task{ID: "task-a", Status: TaskFailed, Failure: &Failure{Code: "code-a"}}
	taskB := Task{ID: "task-b", Status: TaskFailed, Failure: &Failure{Code: "code-b"}}
	for _, tasks := range [][]Task{{taskA, taskB}, {taskB, taskA}} {
		result := BuildWorkflowResult(OrchestrationInput{Workflow: Workflow{ID: "wf", Status: WorkflowFailed}, Tasks: tasks})
		if result.Failure == nil || result.Failure.Code != "code-a" {
			t.Fatalf("expected lowest task id failure regardless of order, got %+v for order %v", result.Failure, tasks)
		}
	}
}
