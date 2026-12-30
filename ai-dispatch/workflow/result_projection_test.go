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
