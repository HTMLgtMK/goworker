package workflow

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

type coordinatorStubStore struct {
	WorkflowCommandRepository
	transitions  []ExecutionStatus
	lastCtxErr   error
	failIfCancel bool
}

func (s *coordinatorStubStore) CreateExecution(_ context.Context, _, taskID string, _ int64, execution Execution, _, _ string) (Execution, Task, error) {
	if execution.ID == "" {
		execution.ID = "exec-1"
	}
	execution.Status = ExecutionCreated
	execution.Version = 1
	return execution, Task{ID: taskID, Status: TaskPending, Version: 1}, nil
}

func (s *coordinatorStubStore) TransitionExecutionStatus(ctx context.Context, _, _, executionID string, expectedVersion int64, next ExecutionStatus, _, _ string) (Execution, error) {
	if s.failIfCancel && ctx.Err() != nil {
		return Execution{}, ctx.Err()
	}
	s.transitions = append(s.transitions, next)
	s.lastCtxErr = ctx.Err()
	return Execution{ID: executionID, Status: next, Version: expectedVersion + 1}, nil
}

type coordinatorStartStore struct {
	ExecutionStartRepository
}

type coordinatorCancelingRuntime struct {
	testRuntime
	cancel context.CancelFunc
}

func (r coordinatorCancelingRuntime) Start(ctx context.Context, _ RuntimeStartRequest) (RuntimeStartResult, error) {
	r.cancel()
	return RuntimeStartResult{}, ctx.Err()
}

func TestExecutionCoordinatorMarksStartUnknownWhenContextIsCanceled(t *testing.T) {
	store := &coordinatorStubStore{failIfCancel: true}
	ctx, cancel := context.WithCancel(context.Background())
	runtime := coordinatorCancelingRuntime{testRuntime: testRuntime{id: "runtime-a"}, cancel: cancel}
	registry := NewRuntimeRegistry()
	if err := registry.Register(runtime); err != nil {
		t.Fatal(err)
	}
	counter := 0
	coordinator := &ExecutionCoordinator{
		Commands:   store,
		StartStore: &coordinatorStartStore{},
		Runtimes:   registry,
		NewID: func() (string, error) {
			counter++
			return "id-" + strconv.Itoa(counter), nil
		},
	}
	_, err := coordinator.Dispatch(ctx, "wf", TaskSpec{ID: "task-a"}, Task{ID: "task-a", Status: TaskPending, Version: 1}, Execution{IdempotencyKey: "key"}, "prompt", map[string]string{"cwd": "/tmp"}, DispatchConstraints{}, "cause")
	if !errors.Is(err, ErrRuntimeStartUnknown) {
		t.Fatalf("expected ErrRuntimeStartUnknown, got %v", err)
	}
	if len(store.transitions) != 2 || store.transitions[0] != ExecutionStarting || store.transitions[1] != ExecutionStartUnknown {
		t.Fatalf("expected starting -> start_unknown, got %+v", store.transitions)
	}
	if store.lastCtxErr != nil {
		t.Fatalf("expected canceled persisted transition to ignore cancellation, got %v", store.lastCtxErr)
	}
}
