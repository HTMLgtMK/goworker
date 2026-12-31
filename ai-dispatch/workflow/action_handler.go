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
		if wf.Status == WorkflowActive || wf.Status == WorkflowCompleted || wf.Status == WorkflowFailed || wf.Status == WorkflowCancelled {
			return wf, nil
		}
		if wf.Status != WorkflowCreated {
			return nil, ErrActionNotApplied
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
		if wf.Status == WorkflowCompleted || wf.Status == WorkflowFailed || wf.Status == WorkflowCancelled {
			return wf, nil
		}
		expected := wf.CurrentPlanRevision
		if action.ExpectedPlanRevision > 0 {
			if wf.CurrentPlanRevision != action.ExpectedPlanRevision {
				return nil, ErrActionNotApplied
			}
			expected = action.ExpectedPlanRevision
		}
		revision, err := h.Plans.ApplyChange(ctx, workflowID, expected, *action.PlanChange, action.IdempotencyKey)
		if errors.Is(err, ErrPlanRevisionConflict) || errors.Is(err, ErrInvalidStateTransition) || errors.Is(err, ErrTaskVersionConflict) || errors.Is(err, ErrTaskStateConflict) {
			return nil, ErrActionNotApplied
		}
		return revision, err
	case ActionDispatchTask, ActionRetryExecution:
		if h.Executions == nil {
			return nil, errors.New("workflow: execution coordinator is not configured")
		}
		wf, err := h.Store.GetWorkflow(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		if wf.Status == WorkflowFailed || wf.Status == WorkflowCompleted || wf.Status == WorkflowCancelled {
			return wf, nil
		}
		if wf.Status != WorkflowActive {
			return nil, ErrActionNotApplied
		}
		if action.ExpectedPlanRevision > 0 && wf.CurrentPlanRevision != action.ExpectedPlanRevision {
			// The action was decided against an older plan. Treat it as a safe
			// no-op; the PlanRevised event will produce a fresh orchestration turn.
			return nil, ErrActionNotApplied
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
		execution, err := h.Executions.Dispatch(ctx, workflowID, *spec, task, Execution{ID: executionID, IdempotencyKey: action.IdempotencyKey, PlanRevision: action.ExpectedPlanRevision}, prompt, map[string]string{"cwd": spec.WorkingDirectory}, action.DispatchConstraints, action.ID)
		if isStaleDispatchError(err) {
			return nil, ErrActionNotApplied
		}
		return execution, err
	case ActionResumeExecution:
		if h.Executions == nil {
			return nil, errors.New("workflow: execution coordinator is not configured")
		}
		execution, err := h.Store.GetExecutionByID(ctx, workflowID, action.ExecutionID)
		if err != nil {
			return nil, err
		}
		resumed, err := h.Executions.Resume(ctx, workflowID, execution)
		if errors.Is(err, ErrRuntimeStartUnknown) {
			return nil, ErrActionNotApplied
		}
		return resumed, err
	case ActionCompleteTask:
		if action.TaskResult == nil {
			return nil, fmt.Errorf("workflow: action %q requires a task_result payload", action.Type)
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		if task.Status == TaskCompleted || task.Status == TaskFailed || task.Status == TaskCancelled {
			return task, nil
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		completed, err := h.Store.CompleteTask(ctx, workflowID, action.TaskID, task.Version, *action.TaskResult, eventID, action.ID)
		if errors.Is(err, ErrTaskHasPendingInteraction) {
			return nil, ErrActionNotApplied
		}
		return completed, err
	case ActionFailTask:
		if action.Failure == nil {
			return nil, fmt.Errorf("workflow: action %q requires a failure payload", action.Type)
		}
		task, err := h.Store.GetTask(ctx, workflowID, action.TaskID)
		if err != nil {
			return nil, err
		}
		if task.Status == TaskFailed || task.Status == TaskCompleted || task.Status == TaskCancelled {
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
		interaction := Interaction{ID: id, WorkflowID: workflowID, TaskID: action.TaskID, ExecutionID: action.ExecutionID, Type: action.Interaction.Type, IdempotencyKey: action.IdempotencyKey, Status: InteractionPending, Request: action.Interaction.Request, CreatedAt: time.Now().UTC()}
		created, err := h.Store.CreateInteraction(ctx, interaction, eventID, action.ID)
		if errors.Is(err, ErrTaskNotActive) || errors.Is(err, ErrInvalidStateTransition) {
			return nil, ErrActionNotApplied
		}
		return created, err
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
			if errors.Is(err, ErrWorkflowCompletionNotReady) || errors.Is(err, ErrWorkflowHasActiveExecutions) {
				return nil, ErrActionNotApplied
			}
			return nil, err
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		completed, err := h.Store.TransitionWorkflowStatus(ctx, workflowID, wf.Version, WorkflowCompleted, eventID, action.ID)
		if errors.Is(err, ErrWorkflowCompletionNotReady) || errors.Is(err, ErrWorkflowHasActiveExecutions) || errors.Is(err, ErrInvalidStateTransition) {
			return nil, ErrActionNotApplied
		}
		return completed, err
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
		executions, err := h.Store.Executions(ctx, workflowID)
		if err != nil {
			return nil, err
		}
		for _, execution := range executions {
			if execution.Status.Active() {
				return nil, ErrActionNotApplied
			}
		}
		eventID, err := h.NewID()
		if err != nil {
			return nil, err
		}
		failure := action.Failure
		if failure == nil {
			message := action.Reason
			if message == "" {
				message = "workflow failed"
			}
			failure = &Failure{Class: "execution", Code: "workflow_failed", Message: message, Retryable: false}
		}
		failed, err := h.Store.TransitionWorkflowStatusWithFailure(ctx, workflowID, wf.Version, WorkflowFailed, failure, eventID, action.ID)
		if errors.Is(err, ErrWorkflowHasActiveExecutions) || errors.Is(err, ErrInvalidStateTransition) {
			return nil, ErrActionNotApplied
		}
		return failed, err
	default:
		return nil, fmt.Errorf("workflow: unsupported action type %q", action.Type)
	}
}
func isStaleDispatchError(err error) bool {
	return errors.Is(err, ErrPlanRevisionConflict) ||
		errors.Is(err, ErrTaskHasPendingInteraction) ||
		errors.Is(err, ErrTaskDependenciesPending) ||
		errors.Is(err, ErrTaskNotInCurrentPlan) ||
		errors.Is(err, ErrTaskVersionConflict) ||
		errors.Is(err, ErrActiveExecutionExists) ||
		errors.Is(err, ErrInvalidStateTransition)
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
	required := requiredTaskIDs(plan.Plan)
	requiredSet := make(map[string]struct{}, len(required))
	for _, id := range required {
		requiredSet[id] = struct{}{}
		status := states[id]
		if status != TaskCompleted && !(status == TaskFailed && plan.Plan.CompletionPolicy.AllowFailedTasks) {
			return fmt.Errorf("%w: required task %q is %s", ErrWorkflowCompletionNotReady, id, status)
		}
	}
	executions, err := h.Store.Executions(ctx, workflowID)
	if err != nil {
		return err
	}
	for _, execution := range executions {
		if execution.Status.Active() {
			return ErrWorkflowHasActiveExecutions
		}
	}
	interactions, err := h.Store.Interactions(ctx, workflowID)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if task.Status == TaskInProgress {
			return fmt.Errorf("%w: task %q is still in progress", ErrWorkflowCompletionNotReady, task.ID)
		}
	}
	for _, interaction := range interactions {
		if interaction.Status != InteractionPending {
			continue
		}
		_, requiredTask := requiredSet[interaction.TaskID]
		if interaction.TaskID == "" || requiredTask {
			return fmt.Errorf("%w: interaction %q is pending", ErrWorkflowCompletionNotReady, interaction.ID)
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
