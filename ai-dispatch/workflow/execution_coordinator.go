package workflow

import (
	"context"
	"errors"
	"fmt"
)

type WorkflowIDGenerator func() (string, error)

type ExecutionCoordinator struct {
	Commands   WorkflowCommandRepository
	StartStore ExecutionStartRepository
	Outcomes   ExecutionOutcomeRepository
	Runtimes   *RuntimeRegistry
	Agents     AgentCatalog
	NewID      WorkflowIDGenerator
}

// Dispatch durably reserves the Execution before invoking the Runtime. A
// transport timeout is represented as StartUnknown and is reconciled later;
// it is never blindly retried as a new external execution.
func (c *ExecutionCoordinator) Dispatch(ctx context.Context, workflowID string, spec TaskSpec, task Task, execution Execution, prompt string, metadata map[string]string, constraints DispatchConstraints, causationID string) (Execution, error) {
	if c.Commands == nil || c.StartStore == nil || c.Runtimes == nil || c.NewID == nil {
		return Execution{}, errors.New("workflow: execution coordinator is not configured")
	}
	var runtime AgentRuntime
	var err error
	if metadata == nil {
		metadata = make(map[string]string)
	}
	if lookup, ok := c.Commands.(WorkflowExecutionLookup); ok && execution.ID != "" {
		existing, lookupErr := lookup.GetExecutionByID(ctx, workflowID, execution.ID)
		if lookupErr == nil {
			if existing.IdempotencyKey != execution.IdempotencyKey {
				return Execution{}, ErrExecutionIdempotencyConflict
			}
			if existing.Status != ExecutionCreated {
				return existing, nil
			}
			execution = existing
			runtime, err = c.Runtimes.Get(existing.RuntimeID)
			if err != nil {
				return existing, err
			}
		} else if !errors.Is(lookupErr, ErrExecutionNotFound) {
			return Execution{}, lookupErr
		}
	}
	if runtime == nil {
		if c.Agents != nil {
			agent, resolveErr := c.Agents.ResolveAgent(spec.RequiredCapabilities, spec.PreferredAgents, constraints)
			if resolveErr != nil {
				return Execution{}, resolveErr
			}
			runtime, err = c.Runtimes.Get(agent.RuntimeID)
			if err != nil {
				return Execution{}, err
			}
			execution.AgentID = agent.ID
			execution.AgentSnapshot = map[string]any{"id": agent.ID, "runtime_id": agent.RuntimeID, "capabilities": agent.Capabilities}
		} else {
			runtime, err = c.Runtimes.Resolve(spec.RequiredCapabilities, spec.PreferredRuntimes, constraints)
			if err != nil {
				return Execution{}, err
			}
		}
		execution.RuntimeID = runtime.ID()
		execution.RuntimeHandle.RuntimeID = runtime.ID()
		if execution.RuntimeSnapshot == nil {
			execution.RuntimeSnapshot = make(map[string]any)
		}
		cwd := metadata["cwd"]
		execution.RuntimeSnapshot["prompt"] = prompt
		execution.RuntimeSnapshot["cwd"] = cwd
		execution.RuntimeSnapshot["metadata"] = metadata
	}
	id, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	created, currentTask, err := c.Commands.CreateExecution(ctx, workflowID, task.ID, task.Version, execution, id, causationID)
	if err != nil {
		return Execution{}, err
	}
	if currentTask.Status != TaskPending && currentTask.Status != TaskInProgress {
		if created.Status == ExecutionCreated {
			eventID, genErr := c.NewID()
			if genErr != nil {
				return created, genErr
			}
			return c.Commands.TransitionExecutionStatus(ctx, workflowID, task.ID, created.ID, created.Version, ExecutionCancelled, eventID, causationID)
		}
		return created, nil
	}
	// Existing non-Created state means a previous delivery already crossed the
	// durable reservation boundary. Never invoke Runtime.Start a second time.
	if created.Status != ExecutionCreated {
		return created, nil
	}
	if created.RuntimeID != "" && created.RuntimeID != runtime.ID() {
		runtime, err = c.Runtimes.Get(created.RuntimeID)
		if err != nil {
			return created, err
		}
	}
	if storedPrompt, ok := created.RuntimeSnapshot["prompt"].(string); ok && storedPrompt != "" {
		prompt = storedPrompt
	}
	if storedCWD, ok := created.RuntimeSnapshot["cwd"].(string); ok && storedCWD != "" {
		metadata["cwd"] = storedCWD
	}
	startingEvent, err := c.NewID()
	if err != nil {
		return created, err
	}
	starting, err := c.Commands.TransitionExecutionStatus(ctx, workflowID, task.ID, created.ID, created.Version, ExecutionStarting, startingEvent, causationID)
	if err != nil {
		return created, err
	}
	result, startErr := runtime.Start(ctx, RuntimeStartRequest{Execution: starting, Task: task, Prompt: prompt, Metadata: metadata})
	if startErr != nil {
		unknownOutcome := ctx.Err() != nil || errors.Is(startErr, context.Canceled) || errors.Is(startErr, context.DeadlineExceeded)
		var typed *RuntimeStartError
		if errors.As(startErr, &typed) && typed.Unknown {
			unknownOutcome = true
		}
		if unknownOutcome {
			persistCtx := context.WithoutCancel(ctx)
			eventID, idErr := c.NewID()
			if idErr != nil {
				return starting, idErr
			}
			unknown, transitionErr := c.Commands.TransitionExecutionStatus(persistCtx, workflowID, task.ID, starting.ID, starting.Version, ExecutionStartUnknown, eventID, causationID)
			if transitionErr != nil {
				return starting, transitionErr
			}
			return unknown, fmt.Errorf("%w: %v", ErrRuntimeStartUnknown, startErr)
		}
		eventID, idErr := c.NewID()
		if idErr != nil {
			return starting, idErr
		}
		failure := &Failure{Class: "runtime", Code: "start_failed", Message: startErr.Error(), Retryable: true}
		if c.Outcomes != nil {
			failed, outcomeErr := c.Outcomes.FinishExecution(ctx, workflowID, task.ID, starting.ID, starting.Version, ExecutionFailed, nil, failure, eventID, causationID)
			if outcomeErr != nil {
				return starting, outcomeErr
			}
			return failed, startErr
		}
		failed, transitionErr := c.Commands.TransitionExecutionStatus(ctx, workflowID, task.ID, starting.ID, starting.Version, ExecutionFailed, eventID, causationID)
		if transitionErr != nil {
			return starting, transitionErr
		}
		return failed, startErr
	}
	if result.Handle.ExecutionID == "" {
		result.Handle.ExecutionID = starting.ID
	}
	if result.Handle.RuntimeID == "" {
		result.Handle.RuntimeID = runtime.ID()
	}
	eventID, err := c.NewID()
	if err != nil {
		return starting, err
	}
	running, err := c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, task.ID, starting.ID, starting.Version, result.Handle, eventID, causationID)
	if err != nil {
		return starting, err
	}
	if acknowledger, ok := runtime.(RuntimeStartAcknowledger); ok {
		if err := acknowledger.StartAcknowledged(ctx, running, running.RuntimeHandle); err != nil {
			return running, err
		}
	}
	return running, nil
}

// RecoveryCandidate is intentionally descriptive. Runtime inspection does not
// authorize automatic replacement when the external outcome is unknown.
type RecoveryCandidate struct {
	Execution      Execution
	Runtime        RuntimeInspection
	Recommendation string
}

func (c *ExecutionCoordinator) InspectRecoverable(ctx context.Context, limit int) ([]RecoveryCandidate, error) {
	if c.Commands == nil {
		return nil, errors.New("workflow: execution coordinator is not configured")
	}
	queries, ok := c.Commands.(WorkflowRepository)
	if !ok {
		return nil, errors.New("workflow: command repository does not expose recovery queries")
	}
	executions, err := queries.RecoverableExecutions(ctx, limit)
	if err != nil {
		return nil, err
	}
	return c.InspectExecutions(ctx, executions)
}

// InspectExecutions reconciles only the supplied executions. Callers using
// multi-process recovery must obtain database leases before calling this.
func (c *ExecutionCoordinator) InspectExecutions(ctx context.Context, executions []Execution) ([]RecoveryCandidate, error) {
	if c.Runtimes == nil {
		return nil, errors.New("workflow: execution coordinator is not configured")
	}
	result := make([]RecoveryCandidate, 0, len(executions))
	for _, execution := range executions {
		runtime, err := c.Runtimes.Get(execution.RuntimeID)
		if err != nil {
			result = append(result, RecoveryCandidate{Execution: execution, Recommendation: "manual_review_runtime_missing"})
			continue
		}
		inspection, inspectErr := runtime.Inspect(ctx, execution, execution.RuntimeHandle)
		if inspectErr != nil {
			result = append(result, RecoveryCandidate{Execution: execution, Recommendation: "retry_inspection"})
			continue
		}
		recommendation := "wait_for_runtime"
		// Terminal facts take precedence over uncertainty flags: adapters may
		// know the outcome even when the transport/session itself is ambiguous.
		if inspection.Failure != nil {
			recommendation = "apply_failure_policy"
		} else if inspection.Result != nil {
			recommendation = "persist_runtime_result"
		} else if inspection.ManualReviewRequired {
			recommendation = "manual_review_outcome_unknown"
		} else if inspection.Running {
			recommendation = "reattach_and_wait"
		} else if !inspection.Known || inspection.OutcomeUnknown {
			recommendation = "do_not_duplicate_unknown_start"
		} else if execution.Status == ExecutionSuspended {
			recommendation = "resume_if_supported"
		} else if execution.Status == ExecutionRunning {
			recommendation = "wait_for_runtime"
		}
		result = append(result, RecoveryCandidate{Execution: execution, Runtime: inspection, Recommendation: recommendation})
	}
	return result, nil
}

// ApplyInspectedOutcome commits a terminal outcome discovered during Runtime
// inspection through the same durable outcome path used by live Runtime events.
func (c *ExecutionCoordinator) ApplyInspectedOutcome(ctx context.Context, candidate RecoveryCandidate) (Execution, error) {
	if c.Outcomes == nil || c.NewID == nil {
		return Execution{}, errors.New("workflow: execution outcome repository and id generator are required")
	}
	status := ExecutionSucceeded
	result := candidate.Runtime.Result
	failure := candidate.Runtime.Failure
	if failure != nil {
		status = ExecutionFailed
		result = nil
	} else if result == nil {
		return Execution{}, errors.New("workflow: inspected execution has no terminal outcome")
	}
	eventID, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	return c.Outcomes.FinishExecution(ctx, candidate.Execution.WorkflowID, candidate.Execution.TaskID, candidate.Execution.ID, candidate.Execution.Version, status, result, failure, eventID, candidate.Execution.ID)
}

func (c *ExecutionCoordinator) Resume(ctx context.Context, workflowID string, execution Execution) (Execution, error) {
	if execution.Status != ExecutionSuspended && execution.Status != ExecutionRunning {
		return execution, nil
	}
	if c.Runtimes == nil {
		return Execution{}, errors.New("workflow: runtime registry is required")
	}
	runtime, err := c.Runtimes.Get(execution.RuntimeID)
	if err != nil {
		return Execution{}, err
	}
	inspection, err := runtime.Inspect(ctx, execution, execution.RuntimeHandle)
	if err != nil {
		return execution, err
	}
	return c.ResumeInspected(ctx, workflowID, execution, inspection)
}

func (c *ExecutionCoordinator) ResumeInspected(ctx context.Context, workflowID string, execution Execution, inspection RuntimeInspection) (Execution, error) {
	if c.Runtimes == nil || c.Commands == nil || c.StartStore == nil || c.NewID == nil {
		return Execution{}, errors.New("workflow: execution coordinator is not configured")
	}
	if execution.Status != ExecutionSuspended && execution.Status != ExecutionRunning {
		return execution, nil
	}
	runtime, err := c.Runtimes.Get(execution.RuntimeID)
	if err != nil {
		return Execution{}, err
	}
	if !inspection.Known {
		return execution, ErrRuntimeStartUnknown
	}
	if inspection.Running {
		if execution.Status == ExecutionRunning {
			return execution, nil
		}
		eventID, err := c.NewID()
		if err != nil {
			return execution, err
		}
		return c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, execution.TaskID, execution.ID, execution.Version, execution.RuntimeHandle, eventID, execution.ID)
	}
	if execution.Status == ExecutionRunning {
		if inspection.OutcomeUnknown {
			return execution, ErrRuntimeStartUnknown
		}
		if acknowledger, ok := runtime.(RuntimeStartAcknowledger); ok {
			return execution, acknowledger.StartAcknowledged(ctx, execution, execution.RuntimeHandle)
		}
		return execution, ErrRuntimeNotResumable
	}
	result, err := runtime.Resume(ctx, execution, execution.RuntimeHandle)
	if err != nil {
		return execution, err
	}
	if result.Handle.ExecutionID == "" {
		result.Handle.ExecutionID = execution.ID
	}
	if result.Handle.RuntimeID == "" {
		result.Handle.RuntimeID = runtime.ID()
	}
	eventID, err := c.NewID()
	if err != nil {
		return execution, err
	}
	running, err := c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, execution.TaskID, execution.ID, execution.Version, result.Handle, eventID, execution.ID)
	if err != nil {
		return execution, err
	}
	if acknowledger, ok := runtime.(RuntimeStartAcknowledger); ok {
		if err := acknowledger.StartAcknowledged(ctx, running, running.RuntimeHandle); err != nil {
			return running, err
		}
	}
	return running, nil
}
