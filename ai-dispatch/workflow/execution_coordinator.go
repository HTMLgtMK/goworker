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
				// A prior delivery may have created the external session but failed
				// before the durable Starting -> Running acknowledgement. Reconcile
				// the existing handle; never invoke Runtime.Start a second time.
				if existing.Status == ExecutionStarting {
					return c.reconcileStarting(ctx, workflowID, task.ID, existing, causationID)
				}
				if existing.Status == ExecutionRunning {
					runtime, runtimeErr := c.Runtimes.Get(existing.RuntimeID)
					if runtimeErr != nil {
						return existing, runtimeErr
					}
					if acknowledger, ok := runtime.(RuntimeStartAcknowledger); ok {
						if ackErr := acknowledger.StartAcknowledged(ctx, existing, existing.RuntimeHandle); ackErr != nil {
							return existing, ackErr
						}
					}
				}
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
	// Generate all event IDs before the durable reservation. If ID generation
	// fails, no Execution row is created and no later recovery has to guess
	// whether an external Runtime side effect was attempted.
	id, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	cancelEventID, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	startingEvent, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	ackEventID, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	unknownEventID, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	failedEventID, err := c.NewID()
	if err != nil {
		return Execution{}, err
	}
	created, currentTask, err := c.Commands.CreateExecution(ctx, workflowID, task.ID, task.Version, execution, id, causationID)
	if err != nil {
		return Execution{}, err
	}
	if currentTask.Status != TaskPending && currentTask.Status != TaskInProgress {
		if created.Status == ExecutionCreated {
			return c.Commands.TransitionExecutionStatus(ctx, workflowID, task.ID, created.ID, created.Version, ExecutionCancelled, cancelEventID, causationID)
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
	if storedPrompt, ok := created.RuntimeSnapshot["prompt"].(string); ok {
		prompt = storedPrompt
	}
	if storedMetadata, ok := created.RuntimeSnapshot["metadata"].(map[string]any); ok {
		for key, value := range storedMetadata {
			if text, ok := value.(string); ok {
				metadata[key] = text
			}
		}
	}
	if storedCWD, ok := created.RuntimeSnapshot["cwd"].(string); ok {
		metadata["cwd"] = storedCWD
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
			unknown, transitionErr := c.Commands.TransitionExecutionStatus(persistCtx, workflowID, task.ID, starting.ID, starting.Version, ExecutionStartUnknown, unknownEventID, causationID)
			if transitionErr != nil {
				return starting, transitionErr
			}
			return unknown, fmt.Errorf("%w: %v", ErrRuntimeStartUnknown, startErr)
		}
		failure := &Failure{Class: "runtime", Code: "start_failed", Message: startErr.Error(), Retryable: true}
		if c.Outcomes != nil {
			failed, outcomeErr := c.Outcomes.FinishExecution(ctx, workflowID, task.ID, starting.ID, starting.Version, ExecutionFailed, nil, failure, failedEventID, causationID)
			if outcomeErr != nil {
				return starting, outcomeErr
			}
			return failed, startErr
		}
		failed, transitionErr := c.Commands.TransitionExecutionStatus(ctx, workflowID, task.ID, starting.ID, starting.Version, ExecutionFailed, failedEventID, causationID)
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
	running, err := c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, task.ID, starting.ID, starting.Version, result.Handle, ackEventID, causationID)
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

// reconcileStarting completes a previously reserved start only when runtime
// inspection positively identifies the external session. Ambiguous outcomes
// are surfaced for manual review instead of being acknowledged or restarted.
func (c *ExecutionCoordinator) reconcileStarting(ctx context.Context, workflowID, taskID string, execution Execution, causationID string) (Execution, error) {
	runtime, err := c.Runtimes.Get(execution.RuntimeID)
	if err != nil {
		return execution, err
	}
	inspection, err := runtime.Inspect(ctx, execution, execution.RuntimeHandle)
	if err != nil {
		return execution, err
	}
	return c.acknowledgeInspectedStart(ctx, workflowID, taskID, execution, runtime, inspection, causationID)
}

func (c *ExecutionCoordinator) acknowledgeInspectedStart(ctx context.Context, workflowID, taskID string, execution Execution, runtime AgentRuntime, inspection RuntimeInspection, causationID string) (Execution, error) {
	if inspection.Result != nil || inspection.Failure != nil || !inspection.Known || inspection.OutcomeUnknown || inspection.ManualReviewRequired {
		return execution, ErrRuntimeStartUnknown
	}
	// A known inspection with an external handle is sufficient to finish the
	// acknowledgement. Runtime adapters must flag every ambiguous state.
	handle := inspection.Handle
	if handle.ExecutionID == "" {
		handle.ExecutionID = execution.ID
	}
	if handle.RuntimeID == "" {
		handle.RuntimeID = execution.RuntimeID
	}
	if handle.ExternalSessionID == "" {
		handle.ExternalSessionID = execution.RuntimeHandle.ExternalSessionID
	}
	if handle.ExternalSessionID == "" {
		return execution, ErrRuntimeStartUnknown
	}
	eventID, err := c.NewID()
	if err != nil {
		return execution, err
	}
	running, err := c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, taskID, execution.ID, execution.Version, handle, eventID, causationID)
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
		} else if execution.Status == ExecutionStarting && inspection.Known && inspection.Handle.ExternalSessionID != "" {
			recommendation = "acknowledge_start"
		} else if execution.Status == ExecutionRunning && inspection.Known && !inspection.Running && inspection.Handle.ExternalSessionID != "" {
			recommendation = "acknowledge_start"
		} else if inspection.Running {
			recommendation = "reattach_and_wait"
		} else if !inspection.Known || inspection.OutcomeUnknown {
			recommendation = "manual_review_outcome_unknown"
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
	if execution.Status != ExecutionSuspended && execution.Status != ExecutionRunning && execution.Status != ExecutionStarting {
		return execution, nil
	}
	if inspection.Result != nil || inspection.Failure != nil {
		if execution.WorkflowID == "" {
			execution.WorkflowID = workflowID
		}
		return c.ApplyInspectedOutcome(ctx, RecoveryCandidate{Execution: execution, Runtime: inspection})
	}
	runtime, err := c.Runtimes.Get(execution.RuntimeID)
	if err != nil {
		return Execution{}, err
	}
	if execution.Status == ExecutionStarting {
		return c.acknowledgeInspectedStart(ctx, workflowID, execution.TaskID, execution, runtime, inspection, execution.ID)
	}
	if !inspection.Known || inspection.OutcomeUnknown || inspection.ManualReviewRequired {
		return execution, ErrRuntimeStartUnknown
	}
	if inspection.Running {
		if execution.Status == ExecutionRunning {
			if acknowledger, ok := runtime.(RuntimeStartAcknowledger); ok {
				if err := acknowledger.StartAcknowledged(ctx, execution, execution.RuntimeHandle); err != nil {
					return execution, err
				}
			}
			return execution, nil
		}
		eventID, err := c.NewID()
		if err != nil {
			return execution, err
		}
		running, err := c.StartStore.AcknowledgeExecutionStart(ctx, workflowID, execution.TaskID, execution.ID, execution.Version, execution.RuntimeHandle, eventID, execution.ID)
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
	if execution.Status == ExecutionRunning {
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
