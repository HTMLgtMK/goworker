package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

type ActionStore interface {
	WorkflowCommandRepository
	WorkflowReadRepository
	WorkflowRepository
	WorkflowEntityQueryRepository
	WorkflowExecutionLookup
	InteractionCommandRepository
	ExecutionOutcomeRepository
	TaskOutcomeRepository
	TaskArtifactRepository
}
type ArtifactDelivery interface {
	DeliverArtifact(context.Context, string, string, string, Artifact) error
}
type TaskPromptBuilder interface {
	BuildTaskPrompt(context.Context, Workflow, Task, TaskSpec) (string, error)
}
type DefaultTaskPromptBuilder struct{}

func (DefaultTaskPromptBuilder) BuildTaskPrompt(_ context.Context, _ Workflow, task Task, _ TaskSpec) (string, error) {
	if task.Description != "" {
		return task.Title + "\n\n" + task.Description, nil
	}
	return task.Title, nil
}

type DefaultWorkflowActionHandler struct {
	Store         ActionStore
	Plans         *PlanService
	Executions    *ExecutionCoordinator
	Delivery      ArtifactDelivery
	PromptBuilder TaskPromptBuilder
	NewID         WorkflowIDGenerator
}

func (h *DefaultWorkflowActionHandler) Execute(ctx context.Context, workflowID string, action WorkflowAction) (any, error) {
	if h.Store == nil || h.NewID == nil {
		return nil, errors.New("workflow: action handler is not configured")
	}
	switch action.Type {
	case ActionStartWorkflow:
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		if wf.Status == WorkflowActive {
			return wf, nil
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.TransitionWorkflowStatus(ctx, workflowID, wf.Version, WorkflowActive, eventID, action.ID)
	case ActionWait:
		return map[string]any{"status": "waiting"}, nil
	case ActionChangePlan:
		if action.PlanChange == nil {
			return nil, fmt.Errorf("workflow: action %q requires a plan_change payload", action.Type)
		}
		if h.Plans == nil {
			return nil, errors.New("workflow: plan service is not configured")
		}
		if lookup, ok := h.Store.(PlanRevisionIdempotencyRepository); ok {
			revision, found, err := lookup.FindPlanRevisionByCreator(ctx, workflowID, action.IdempotencyKey)
			if err != nil {
				return nil, err
			}
			if found {
				return revision, nil
			}
		}
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		expected := wf.CurrentPlanRevision
		if action.ExpectedPlanRevision > 0 {
			if wf.CurrentPlanRevision != action.ExpectedPlanRevision {
				return wf, nil
			}
			expected = action.ExpectedPlanRevision
		}
		return h.Plans.ApplyChange(ctx, workflowID, expected, *action.PlanChange, action.IdempotencyKey)
	case ActionDispatchTask, ActionRetryExecution:
		if h.Executions == nil {
			return nil, errors.New("workflow: execution coordinator is not configured")
		}
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		revision, err := h.Store.PlanRevision(ctx, workflowID, wf.CurrentPlanRevision)
		if err != nil {
			return nil, err
		}
		var spec *TaskSpec
		for i := range revision.Plan.Tasks {
			if revision.Plan.Tasks[i].ID == action.TaskID {
				spec = &revision.Plan.Tasks[i]
				break
			}
		}
		if spec == nil {
			return nil, ErrTaskNotInCurrentPlan
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		builder := h.PromptBuilder
		if builder == nil {
			builder = DefaultTaskPromptBuilder{}
		}
		prompt, err := builder.BuildTaskPrompt(ctx, wf, task, *spec)
		if err != nil {
			return nil, err
		}
		executionID := stableExecutionID(workflowID, action.IdempotencyKey)
		execution, err := h.Executions.Dispatch(ctx, workflowID, *spec, task, Execution{ID: executionID, IdempotencyKey: action.IdempotencyKey}, prompt, map[string]string{"cwd": spec.WorkingDirectory}, action.DispatchConstraints, action.ID)
		return execution, err
	case ActionResumeExecution:
		if h.Executions == nil {
			return nil, errors.New("workflow: execution coordinator is not configured")
		}
		execution, err := h.Store.GetExecutionByID(ctx, workflowID, action.ExecutionID)
		if err != nil {
			return nil, err
		}
		return h.Executions.Resume(ctx, workflowID, execution)
	case ActionCompleteTask:
		if action.TaskResult == nil {
			return nil, fmt.Errorf("workflow: action %q requires a task_result payload", action.Type)
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		if task.Status == TaskCompleted {
			return task, nil
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.CompleteTask(ctx, workflowID, action.TaskID, task.Version, *action.TaskResult, eventID, action.ID)
	case ActionFailTask:
		if action.Failure == nil {
			return nil, fmt.Errorf("workflow: action %q requires a failure payload", action.Type)
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		if task.Status == TaskFailed {
			return task, nil
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.FailTask(ctx, workflowID, action.TaskID, task.Version, *action.Failure, eventID, action.ID)
	case ActionRequestInteraction:
		if action.Interaction == nil {
			return nil, fmt.Errorf("workflow: action %q requires an interaction payload", action.Type)
		}
		id, err := h.NewID()
		if err != nil {
			return nil, err
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		interaction := Interaction{ID: id, WorkflowID: workflowID, TaskID: action.TaskID, Type: action.Interaction.Type, IdempotencyKey: action.IdempotencyKey, Status: InteractionPending, Request: action.Interaction.Request, CreatedAt: time.Now().UTC()}
		return h.Store.CreateInteraction(ctx, interaction, eventID, action.ID)
	case ActionDeliverArtifact:
		if action.Artifact == nil {
			return nil, fmt.Errorf("workflow: action %q requires an artifact payload", action.Type)
		}
		if h.Delivery == nil {
			return nil, errors.New("workflow: artifact delivery is not configured")
		}
		artifact := *action.Artifact
		if artifact.ID == "" {
			artifact.ID = "artifact-" + stableExecutionID(workflowID, action.IdempotencyKey)[5:]
		}
		if err := h.Delivery.DeliverArtifact(ctx, workflowID, action.TaskID, action.IdempotencyKey, artifact); err != nil {
			return nil, err
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.AppendTaskArtifact(ctx, workflowID, action.TaskID, task.Version, artifact, eventID, action.ID)
	case ActionCompleteWorkflow:
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		if action.ExpectedPlanRevision > 0 && wf.CurrentPlanRevision != action.ExpectedPlanRevision {
			return wf, nil
		}
		if wf.Status == WorkflowCompleted || wf.Status == WorkflowFailed || wf.Status == WorkflowCancelled {
			return wf, nil
		}
		if err := h.validateWorkflowCompletion(ctx, workflowID); err != nil {
			return nil, err
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.TransitionWorkflowStatus(ctx, workflowID, wf.Version, WorkflowCompleted, eventID, action.ID)
	case ActionFailWorkflow:
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		if action.ExpectedPlanRevision > 0 && wf.CurrentPlanRevision != action.ExpectedPlanRevision {
			return wf, nil
		}
		if wf.Status == WorkflowFailed || wf.Status == WorkflowCompleted || wf.Status == WorkflowCancelled {
			return wf, nil
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		return h.Store.TransitionWorkflowStatus(ctx, workflowID, wf.Version, WorkflowFailed, eventID, action.ID)
	default:
		return nil, fmt.Errorf("workflow: unsupported action type %q", action.Type)
	}
}
func (h *DefaultWorkflowActionHandler) validateWorkflowCompletion(ctx context.Context, workflowID string) error {
	wf, err := h.Store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return err
	}
	plan, err := h.Store.PlanRevision(ctx, workflowID, wf.CurrentPlanRevision)
	if err != nil {
		return err
	}
	tasks, err := h.Store.Tasks(ctx, workflowID)
	if err != nil {
		return err
	}
	states := make(map[string]TaskStatus, len(tasks))
	for _, task := range tasks {
		states[task.ID] = task.Status
	}
	required := plan.Plan.CompletionPolicy.RequiredTaskIDs
	if len(required) == 0 {
		for _, spec := range plan.Plan.Tasks {
			required = append(required, spec.ID)
		}
	}
	for _, id := range required {
		status := states[id]
		if status != TaskCompleted && !(status == TaskFailed && plan.Plan.CompletionPolicy.AllowFailedTasks) {
			return fmt.Errorf("workflow: cannot complete; required task %q is %s", id, status)
		}
	}
	interactions, err := h.Store.Interactions(ctx, workflowID)
	if err != nil {
		return err
	}
	for _, interaction := range interactions {
		if interaction.Status == InteractionPending {
			return fmt.Errorf("workflow: cannot complete; interaction %q is pending", interaction.ID)
		}
	}
	return nil
}

var _ ActionStore = (*PostgresUnitOfWork)(nil)
var _ WorkflowActionHandler = (*DefaultWorkflowActionHandler)(nil)

func stableExecutionID(workflowID, idempotencyKey string) string {
	sum := sha256.Sum256([]byte(workflowID + "\x00" + idempotencyKey))
	return "exec-" + hex.EncodeToString(sum[:16])
}
