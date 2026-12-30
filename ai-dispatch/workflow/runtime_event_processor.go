package workflow

import (
	"context"
	"errors"
)

// RuntimeEventProcessor is the single ingress for normalized Runtime events.
// Adapters may retry delivery; the repository receipt makes processing safe.
type RuntimeEventProcessor struct{ Repository RuntimeEventRepository }

func (p RuntimeEventProcessor) Handle(ctx context.Context, workflowID, taskID string, event RuntimeEvent) (Execution, error) {
	if p.Repository == nil {
		return Execution{}, errors.New("workflow: runtime event repository is required")
	}
	execution, _, err := p.Repository.ApplyRuntimeEvent(ctx, workflowID, taskID, event)
	return execution, err
}

func (p RuntimeEventProcessor) HandleEvent(ctx context.Context, event RuntimeEvent) (Execution, error) {
	if event.WorkflowID == "" || event.TaskID == "" {
		return Execution{}, errors.New("workflow: runtime event workflow and task ids are required")
	}
	return p.Handle(ctx, event.WorkflowID, event.TaskID, event)
}
