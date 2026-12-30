package workflow

import (
	"context"
	"strings"
	"testing"
)

type actionPayloadStubStore struct {
	ActionStore
}

func TestActionHandlerRejectsMissingTypedPayloads(t *testing.T) {
	handler := &DefaultWorkflowActionHandler{
		Store: &actionPayloadStubStore{},
		NewID: func() (string, error) { return "id", nil },
	}
	cases := []struct {
		name   string
		action WorkflowAction
	}{
		{name: "change plan", action: WorkflowAction{ID: "a", Type: ActionChangePlan}},
		{name: "complete task", action: WorkflowAction{ID: "a", Type: ActionCompleteTask, TaskID: "t"}},
		{name: "fail task", action: WorkflowAction{ID: "a", Type: ActionFailTask, TaskID: "t"}},
		{name: "request interaction", action: WorkflowAction{ID: "a", Type: ActionRequestInteraction, TaskID: "t"}},
		{name: "deliver artifact", action: WorkflowAction{ID: "a", Type: ActionDeliverArtifact, TaskID: "t"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := handler.Execute(context.Background(), "wf", tc.action); err == nil || !strings.Contains(err.Error(), "payload") {
				t.Fatalf("expected missing payload error, got %v", err)
			}
		})
	}
}
