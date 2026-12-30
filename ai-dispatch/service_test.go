package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

func openMemoryTaskService(t *testing.T) (*TaskService, *task.Store) {
	t.Helper()
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	svc := NewTaskService(store, task.NewMemoryExecutionStore(), task.NewMemoryInteractionStore())
	return svc, store
}

func TestTaskService_LifecycleAndStatusListener(t *testing.T) {
	svc, _ := openMemoryTaskService(t)
	var mu sync.Mutex
	var events [][2]task.Status
	svc.SetStatusListener(func(_ *task.Task, from, to task.Status) {
		mu.Lock()
		events = append(events, [2]task.Status{from, to})
		mu.Unlock()
	})

	tk := &task.Task{ID: task.NewID(), Kind: task.KindGeneral, Prompt: "work", Status: task.StatusCreated}
	if err := svc.Save(tk); err != nil {
		t.Fatalf("Save created: %v", err)
	}
	if got, _ := svc.Get(tk.ID); got.Status != task.StatusCreated {
		t.Fatalf("status = %s, want created", got.Status)
	}
	if _, err := svc.Queue(tk.ID); err != nil {
		t.Fatalf("Queue: %v", err)
	}
	if _, err := svc.StartExecution(tk.ID, "exec_1"); err != nil {
		t.Fatalf("StartExecution: %v", err)
	}
	done, err := svc.Complete(tk.ID)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if done.Status != task.StatusCompleted || done.CurrentExecutionID != "exec_1" || done.CompletedAt.IsZero() {
		t.Fatalf("completed task = %+v", done)
	}
	if _, err := svc.StartExecution(tk.ID, "exec_2"); !errors.Is(err, task.ErrTaskTerminal) {
		t.Fatalf("StartExecution after terminal = %v, want ErrTaskTerminal", err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := [][2]task.Status{
		{"", task.StatusCreated},
		{task.StatusCreated, task.StatusQueued},
		{task.StatusQueued, task.StatusRunning},
		{task.StatusRunning, task.StatusCompleted},
	}
	if len(events) != len(want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Errorf("event[%d] = %v, want %v", i, events[i], want[i])
		}
	}
}

func TestTaskService_FailAndCancelPaths(t *testing.T) {
	svc, _ := openMemoryTaskService(t)
	tk := &task.Task{ID: task.NewID(), Kind: task.KindGeneral, Prompt: "p", Status: task.StatusQueued}
	if err := svc.Save(tk); err != nil {
		t.Fatal(err)
	}
	failed, err := svc.Fail(tk.ID, task.ErrorCodeReviewRejected, "rejected by reviewer")
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if failed.Status != task.StatusFailed || failed.ErrorCode != task.ErrorCodeReviewRejected {
		t.Fatalf("failed task = %+v", failed)
	}
	if _, err := svc.Fail(tk.ID, "", "again"); !errors.Is(err, task.ErrTaskTerminal) {
		t.Fatalf("second Fail = %v, want ErrTaskTerminal", err)
	}

	tk2 := &task.Task{ID: task.NewID(), Kind: task.KindGeneral, Prompt: "p", Status: task.StatusQueued}
	if err := svc.Save(tk2); err != nil {
		t.Fatal(err)
	}
	cancelled, err := svc.Cancel(tk2.ID)
	if err != nil || cancelled.Status != task.StatusCancelled {
		t.Fatalf("Cancel = %+v err=%v", cancelled, err)
	}
}

func TestExecutionCoordinator_SuspendResumeKeepsIDAndRetryCreatesNew(t *testing.T) {
	executions := task.NewMemoryExecutionStore()
	interactions := task.NewMemoryInteractionStore()
	coord := NewExecutionCoordinator(executions, interactions)

	first, err := coord.BeginNew("task_1", "acp")
	if err != nil || first.Status != task.ExecutionCreated || first.Sequence != 1 {
		t.Fatalf("BeginNew = %+v err=%v", first, err)
	}
	started, err := coord.Start(first.ID)
	if err != nil || started.Status != task.ExecutionRunning {
		t.Fatalf("Start = %+v err=%v", started, err)
	}
	suspended, err := coord.Suspend(first.ID)
	if err != nil || suspended.Status != task.ExecutionSuspended {
		t.Fatalf("Suspend = %+v err=%v", suspended, err)
	}
	resumed, err := coord.Resume(first.ID)
	if err != nil || resumed.Status != task.ExecutionRunning || resumed.ID != first.ID {
		t.Fatalf("Resume = %+v err=%v", resumed, err)
	}
	// 重试只允许已终止 Execution
	if _, err := coord.Retry(resumed.ID); err == nil {
		t.Fatal("Retry on active execution must fail")
	}
	failed, err := coord.Fail(resumed.ID, "EXECUTION_FAILED", "boom")
	if err != nil || failed.Status != task.ExecutionFailed || failed.ErrorCode != "EXECUTION_FAILED" {
		t.Fatalf("Fail = %+v err=%v", failed, err)
	}
	retry, err := coord.Retry(failed.ID)
	if err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if retry.ID == first.ID || retry.Sequence != 2 || retry.Status != task.ExecutionCreated {
		t.Fatalf("retry = %+v", retry)
	}
	if list := coord.ListByTask("task_1"); len(list) != 2 || list[0].Sequence != 1 || list[1].Sequence != 2 {
		t.Fatalf("ListByTask = %+v", list)
	}
}

func TestExecutionCoordinator_EndingExecutionCancelsPendingInteractions(t *testing.T) {
	executions := task.NewMemoryExecutionStore()
	interactions := task.NewMemoryInteractionStore()
	coord := NewExecutionCoordinator(executions, interactions)
	exec, err := coord.BeginNew("task_1", "acp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	it := task.NewInteraction("task_1", exec.ID, task.InteractionReview)
	if err := interactions.Create(&it); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Cancel(exec.ID); err != nil {
		t.Fatal(err)
	}
	stored, ok := interactions.Get(it.ID)
	if !ok || stored.Status != task.InteractionCancelled {
		t.Fatalf("pending interaction after execution cancel = %+v ok=%v", stored, ok)
	}
	if _, _, err := interactions.Settle(it.ID, task.InteractionResolved, nil, "req"); !errors.Is(err, task.ErrInteractionTerminal) {
		t.Fatalf("settle cancelled interaction = %v, want ErrInteractionTerminal", err)
	}
}

func TestExecutionCoordinator_CancelForTaskStopsActiveExecution(t *testing.T) {
	executions := task.NewMemoryExecutionStore()
	interactions := task.NewMemoryInteractionStore()
	coord := NewExecutionCoordinator(executions, interactions)
	exec, err := coord.BeginNew("task_cancel", "acp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	pending := task.NewInteraction("task_cancel", exec.ID, task.InteractionApproval)
	if err := interactions.Create(&pending); err != nil {
		t.Fatal(err)
	}
	cancelled, err := coord.CancelForTask("task_cancel")
	if err != nil || len(cancelled) != 1 || cancelled[0].Status != task.ExecutionCancelled {
		t.Fatalf("CancelForTask = %+v err=%v", cancelled, err)
	}
	stored, _ := interactions.Get(pending.ID)
	if stored.Status != task.InteractionCancelled {
		t.Fatalf("pending interaction = %s, want cancelled", stored.Status)
	}
}

func TestDispatchOutcome_SealedBranches(t *testing.T) {
	outcomes := []DispatchOutcome{
		ContinueOutcome{ExecutionID: "exec_1"},
		SuspendOutcome{ExecutionID: "exec_1", Request: InteractionRequest{Type: task.InteractionReview}},
		CompleteOutcome{ExecutionID: "exec_1", Result: ExecutionResult{StopReason: protocol.StopEndTurn}},
		FailOutcome{ExecutionID: "exec_1", Error: ExecutionError{Code: "X", Message: "boom"}},
	}
	want := []string{"continue", "suspend", "complete", "fail"}
	for i, outcome := range outcomes {
		if got := OutcomeKind(outcome); got != want[i] {
			t.Errorf("OutcomeKind(%T) = %q, want %q", outcome, got, want[i])
		}
	}
}

func TestOrchestrator_SuccessReturnsCompleteOutcomeAndLeavesTaskRunning(t *testing.T) {
	repo := initRepo(t)
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	executions := task.NewMemoryExecutionStore()
	orch := NewOrchestrator(store)
	orch.SetExecutionStore(executions)
	orch.SetOpener(workerOpener(t, newCommitWorker))

	tk := newCodeTask(repo)
	outcome, err := orch.Run(context.Background(), tk, WorkerSpec{Name: "fake", Command: "fake"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if outcome.Task.Status != task.StatusRunning {
		t.Fatalf("task status = %s, want running (delivery happens above this layer)", outcome.Task.Status)
	}
	if _, ok := outcome.Dispatch.(CompleteOutcome); !ok {
		t.Fatalf("dispatch outcome = %T, want CompleteOutcome", outcome.Dispatch)
	}
	if outcome.Execution.ID == "" || outcome.Execution.Status != task.ExecutionRunning {
		t.Fatalf("execution = %+v", outcome.Execution)
	}
	if outcome.Task.CurrentExecutionID != outcome.Execution.ID {
		t.Fatalf("task current execution = %q, want %q", outcome.Task.CurrentExecutionID, outcome.Execution.ID)
	}
	saved, _ := store.Get(tk.ID)
	if saved.Status != task.StatusRunning || saved.CurrentExecutionID != outcome.Execution.ID {
		t.Fatalf("saved task = %+v", saved)
	}
	_ = RemoveWorktree(context.Background(), repo, outcome.Task.Worktree, outcome.Task.Branch, true)
}

func TestOrchestrator_RetryCreatesNewExecutionAndKeepsTaskRunning(t *testing.T) {
	repo := initRepo(t)
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	orch := NewOrchestrator(store)
	var calls int32
	orch.SetOpener(func(context.Context, WorkerSpec) (io.ReadWriteCloser, io.Closer, error) {
		clientEnd, agentEnd := net.Pipe()
		if atomic.AddInt32(&calls, 1) == 1 {
			w := newFailingWorker(agentEnd)
			t.Cleanup(func() { _ = w.conn.Close() })
			return clientEnd, clientEnd, nil
		}
		w := newCommitWorker(agentEnd)
		t.Cleanup(func() { _ = w.conn.Close() })
		return clientEnd, clientEnd, nil
	})

	tk := newCodeTask(repo)
	outcome, err := orch.Run(context.Background(), tk, WorkerSpec{Name: "fake", Command: "fake"}, WithRetryPolicy(2))
	if err != nil {
		t.Fatalf("Run with retry: %v", err)
	}
	if outcome.Task.Status != task.StatusRunning {
		t.Fatalf("task status after retry = %s, want running", outcome.Task.Status)
	}
	execs := orch.Executions().ListByTask(tk.ID)
	if len(execs) != 2 {
		t.Fatalf("executions = %+v, want 2 (first failed, retry succeeded)", execs)
	}
	if execs[0].Status != task.ExecutionFailed || execs[1].Status != task.ExecutionRunning {
		t.Fatalf("execution statuses = [%s, %s]", execs[0].Status, execs[1].Status)
	}
	if execs[0].ID == execs[1].ID || execs[1].Sequence != 2 {
		t.Fatalf("retry execution = %+v", execs[1])
	}
	if outcome.Task.CurrentExecutionID != execs[1].ID || outcome.Execution.ID != execs[1].ID {
		t.Fatalf("task current execution = %q, outcome execution = %q, want %q", outcome.Task.CurrentExecutionID, outcome.Execution.ID, execs[1].ID)
	}
	_ = RemoveWorktree(context.Background(), repo, outcome.Task.Worktree, outcome.Task.Branch, true)
}

func TestOrchestrator_RetryExhaustedFailsTask(t *testing.T) {
	repo := initRepo(t)
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	orch := NewOrchestrator(store)
	var calls int32
	orch.SetOpener(func(context.Context, WorkerSpec) (io.ReadWriteCloser, io.Closer, error) {
		atomic.AddInt32(&calls, 1)
		clientEnd, agentEnd := net.Pipe()
		w := newFailingWorker(agentEnd)
		t.Cleanup(func() { _ = w.conn.Close() })
		return clientEnd, clientEnd, nil
	})

	tk := newCodeTask(repo)
	if _, err := orch.Run(context.Background(), tk, WorkerSpec{Name: "fake", Command: "fake"}, WithRetryPolicy(2)); err == nil {
		t.Fatal("expected error after retries exhausted")
	}
	if calls != 2 {
		t.Fatalf("worker attempts = %d, want 2", calls)
	}
	saved, _ := store.Get(tk.ID)
	if saved.Status != task.StatusFailed || saved.Error == "" {
		t.Fatalf("exhausted task = %+v", saved)
	}
	execs := orch.Executions().ListByTask(tk.ID)
	if len(execs) != 2 || execs[0].Status != task.ExecutionFailed || execs[1].Status != task.ExecutionFailed {
		t.Fatalf("executions = %+v, want two failed executions", execs)
	}
}

// blockingWorker 让 prompt 一直挂起直到连接关闭/取消。
type blockingWorker struct {
	conn *protocol.Conn
}

func newBlockingWorker(rwc io.ReadWriteCloser) *blockingWorker {
	w := &blockingWorker{conn: protocol.NewConn(rwc)}
	w.conn.Handle(protocol.MethodInitialize, func(context.Context, json.RawMessage) (any, error) {
		return protocol.InitializeResponse{ProtocolVersion: protocol.Version}, nil
	})
	w.conn.Handle(protocol.MethodSessionNew, func(context.Context, json.RawMessage) (any, error) {
		return protocol.NewSessionResponse{SessionID: "sess_block"}, nil
	})
	w.conn.Handle(protocol.MethodSessionPrompt, func(ctx context.Context, _ json.RawMessage) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	go func() { _ = w.conn.Serve() }()
	return w
}

func TestOrchestrator_CancelPropagatesToExecution(t *testing.T) {
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	executions := task.NewMemoryExecutionStore()
	interactions := task.NewMemoryInteractionStore()
	orch := NewOrchestrator(store)
	orch.SetExecutionStore(executions)
	orch.SetInteractionStore(interactions)
	ready := make(chan string, 1)
	orch.SetOpener(func(context.Context, WorkerSpec) (io.ReadWriteCloser, io.Closer, error) {
		clientEnd, agentEnd := net.Pipe()
		w := newBlockingWorker(agentEnd)
		t.Cleanup(func() { _ = w.conn.Close() })
		return clientEnd, clientEnd, nil
	})
	// 捕获当前 Execution ID 以便挂 pending interaction
	orch.SetProgress(func(taskID string, _ protocol.SessionUpdateBody) {})
	orch.onStatus = nil

	ctx, cancel := context.WithCancel(context.Background())
	tk := &task.Task{
		ID: task.NewID(), Source: "repl", Kind: task.KindGeneral, Prompt: "block",
		Repo: t.TempDir(), Worker: "fake", Status: task.StatusQueued,
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	taskID := tk.ID
	errCh := make(chan error, 1)
	go func() {
		_, err := orch.Run(ctx, tk, WorkerSpec{Name: "fake", Command: "fake"})
		errCh <- err
	}()
	// Wait for the execution to start and record it.
	deadline := time.After(3 * time.Second)
	var execID string
	for execID == "" {
		if active, ok := orch.Executions().ActiveForTask(taskID); ok {
			execID = active.ID
			ready <- execID
			break
		}
		select {
		case <-deadline:
			t.Fatal("execution did not start")
		case <-time.After(10 * time.Millisecond):
		}
	}
	// 挂一个 pending approval interaction，取消时必须一并终止。
	pending := task.NewInteraction(taskID, execID, task.InteractionApproval)
	if err := interactions.Create(&pending); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("Run returned nil after cancel")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	saved, _ := store.Get(taskID)
	if saved.Status != task.StatusCancelled {
		t.Fatalf("task status after cancel = %s, want cancelled", saved.Status)
	}
	exec, ok := executions.Get(execID)
	if !ok || exec.Status != task.ExecutionCancelled {
		t.Fatalf("execution after cancel = %+v ok=%v", exec, ok)
	}
	stored, _ := interactions.Get(pending.ID)
	if stored.Status != task.InteractionCancelled {
		t.Fatalf("pending interaction after cancel = %s, want cancelled", stored.Status)
	}
}

func TestExecutionCoordinator_PublishesLifecycleEvents(t *testing.T) {
	executions := task.NewMemoryExecutionStore()
	interactions := task.NewMemoryInteractionStore()
	coord := NewExecutionCoordinator(executions, interactions)
	var mu sync.Mutex
	var events []DomainEvent
	coord.SetEventListener(func(evt DomainEvent) {
		mu.Lock()
		events = append(events, evt)
		mu.Unlock()
	})

	exec, err := coord.BeginNew("task_ev", "acp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Suspend(exec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Resume(exec.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Complete(exec.ID); err != nil {
		t.Fatal(err)
	}
	retry, err := coord.Retry(exec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Start(retry.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Fail(retry.ID, "EXECUTION_FAILED", "boom"); err != nil {
		t.Fatal(err)
	}
	active, err := coord.BeginNew("task_cancel_events", "acp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Start(active.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.CancelForTask("task_cancel_events"); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	var types []string
	for _, evt := range events {
		types = append(types, evt.Type)
		if evt.ExecutionID == "" || evt.TaskID == "" {
			t.Errorf("event missing associations: %+v", evt)
		}
	}
	want := []string{
		"execution.created", "execution.started", "execution.suspended", "execution.resumed", "execution.completed",
		"execution.created", "execution.started", "execution.failed",
		"execution.created", "execution.started", "execution.cancelled",
	}
	if len(types) != len(want) {
		t.Fatalf("events = %v, want %v", types, want)
	}
	for i := range want {
		if types[i] != want[i] {
			t.Errorf("event[%d] = %s, want %s", i, types[i], want[i])
		}
	}
	if events[5].Data["retryOf"] != exec.ID {
		t.Errorf("retry execution.created data = %+v, want retryOf %s", events[5].Data, exec.ID)
	}
}

func TestOrchestrator_AccessorsAndEventListeners(t *testing.T) {
	store, err := task.Open(filepath.Join(t.TempDir(), "tasks.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	orch := NewOrchestrator(store)
	if orch.Tasks() == nil || orch.Executions() == nil {
		t.Fatal("accessors must expose shared services")
	}
	gotEvent := make(chan DomainEvent, 1)
	orch.SetEventListener(func(evt DomainEvent) { gotEvent <- evt })
	orch.SetStatusListener(func(*task.Task, task.Status, task.Status) {})
	if _, err := orch.Executions().BeginNew("task_accessor", "acp"); err != nil {
		t.Fatal(err)
	}
	select {
	case evt := <-gotEvent:
		if evt.Type != "execution.created" {
			t.Fatalf("event = %+v", evt)
		}
	case <-time.After(time.Second):
		t.Fatal("SetEventListener hook not wired to coordinator")
	}
}
