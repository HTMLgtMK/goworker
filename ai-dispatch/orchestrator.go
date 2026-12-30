package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

// ProgressFunc 任务进度回调（worker 的 session/update 原样透出，
// 频控由订阅方决定）。
type ProgressFunc func(taskID string, update protocol.SessionUpdateBody)

// Orchestrator 驱动单个 Task 的 Execution：准备隔离工作区 → spawn worker →
// 驱动回合 → 收集产物 → 返回统一 DispatchOutcome。Task 终态（交付/拒绝/取消）
// 由上层编排服务基于 outcome 推进。
type Orchestrator struct {
	store        *task.Store
	executions   *task.ExecutionStore
	interactions *task.InteractionStore
	tasks        *TaskService
	coord        *ExecutionCoordinator
	opener       Opener // nil 时用 ProcessOpener
	progress     ProgressFunc
	// onStatus 状态迁移回调（落盘时 diff 触发），宿主用于广播事件
	onStatus func(t *task.Task, from, to task.Status)
	onEvent  func(DomainEvent)
}

func NewOrchestrator(store *task.Store) *Orchestrator {
	o := &Orchestrator{store: store, executions: task.NewMemoryExecutionStore()}
	o.rebuildServices()
	return o
}

func (o *Orchestrator) rebuildServices() {
	o.tasks = NewTaskService(o.store, o.executions, o.interactions)
	o.tasks.SetStatusListener(o.onStatus)
	o.coord = NewExecutionCoordinator(o.executions, o.interactions)
	o.coord.SetEventListener(o.onEvent)
}

// SetExecutionStore 注入持久的 Execution store（daemon 启动时传 executions.jsonl）。
func (o *Orchestrator) SetExecutionStore(executions *task.ExecutionStore) {
	if executions == nil {
		return
	}
	o.executions = executions
	o.rebuildServices()
}

// SetInteractionStore 注入 Interaction store（进度挂起/恢复使用）。
func (o *Orchestrator) SetInteractionStore(interactions *task.InteractionStore) {
	o.interactions = interactions
	o.rebuildServices()
}

// Tasks 返回共享的 Task 写路径服务。
func (o *Orchestrator) Tasks() *TaskService { return o.tasks }

// Executions 返回共享的 Execution 协调器。
func (o *Orchestrator) Executions() *ExecutionCoordinator { return o.coord }

// SetEventListener 注册领域事件回调（execution.* 事件经 ExecutionCoordinator）。
func (o *Orchestrator) SetEventListener(fn func(DomainEvent)) {
	o.onEvent = fn
	if o.coord != nil {
		o.coord.SetEventListener(fn)
	}
}

// SetOpener 注入连接建立方式（测试用）。
func (o *Orchestrator) SetOpener(op Opener) { o.opener = op }

// SetProgress 注册进度回调。
func (o *Orchestrator) SetProgress(fn ProgressFunc) { o.progress = fn }

// SetStatusListener 注册状态迁移回调（含首次入队 queued）。
func (o *Orchestrator) SetStatusListener(fn func(t *task.Task, from, to task.Status)) {
	o.onStatus = fn
	if o.tasks != nil {
		o.tasks.SetStatusListener(fn)
	}
}

// Outcome 是一个任务跑到本次执行终点的结果。
type Outcome struct {
	Task       task.Task
	Execution  task.Execution
	Dispatch   DispatchOutcome
	StopReason string
}

// RunOption 定制单次派发行为。
type RunOption func(*runConfig)

type runConfig struct {
	permission  func(context.Context, protocol.PermissionRequest) (string, error)
	maxAttempts int
}

// WithPermissionPolicy 覆盖本次派发的权限应答策略；nil = 拒绝（无人值守默认）。
func WithPermissionPolicy(fn func(context.Context, protocol.PermissionRequest) (string, error)) RunOption {
	return func(rc *runConfig) { rc.permission = fn }
}

// WithRetryPolicy 设置 Execution 失败后的最大尝试次数（含首次）；<=0 视为 1。
func WithRetryPolicy(maxAttempts int) RunOption {
	return func(rc *runConfig) {
		if maxAttempts > 0 {
			rc.maxAttempts = maxAttempts
		}
	}
}

// Run 驱动任务直到本次执行结束：成功返回 Outcome（Task 仍为 RUNNING，等待上层
// 交付/审查/收尾），失败返回 error 且任务已落终态并清理；取消落 CANCELLED。
func (o *Orchestrator) Run(ctx context.Context, t *task.Task, spec WorkerSpec, opts ...RunOption) (Outcome, error) {
	rc := runConfig{maxAttempts: 1}
	for _, opt := range opts {
		opt(&rc)
	}

	if _, exists := o.store.Get(t.ID); !exists {
		if t.Status == "" {
			t.Status = task.StatusCreated
		}
		if err := o.tasks.Save(t); err != nil {
			return Outcome{}, err
		}
	}
	if t.Status == task.StatusCreated {
		if err := t.Queue(); err != nil {
			return Outcome{}, err
		}
		if err := o.tasks.Save(t); err != nil {
			return Outcome{}, err
		}
	}

	resuming := t.Status == task.StatusRunning
	switch t.Status {
	case task.StatusRunning:
		if err := o.verifyWorkspace(ctx, t); err != nil {
			o.failTask(ctx, t, nil, err)
			return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Message: err.Error()}}}, err
		}
	case task.StatusQueued:
		if err := o.prepare(ctx, t); err != nil {
			if ctx.Err() != nil {
				o.cancelInto(ctx, t, nil, ctx.Err())
				return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Code: "CANCELLED", Message: ctx.Err().Error()}}}, ctx.Err()
			}
			o.failTask(ctx, t, nil, err)
			return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Message: err.Error()}}}, err
		}
		if err := o.tasks.Save(t); err != nil {
			o.failTask(ctx, t, nil, err)
			return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Message: err.Error()}}}, err
		}
	default:
		err := fmt.Errorf("%w: task %s is %s and cannot start an execution", task.ErrInvalidTransition, t.ID, t.Status)
		return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Message: err.Error()}}}, err
	}

	exec, resumeSession, err := o.acquireExecution(t, runtimeType(spec), resuming)
	if err != nil {
		o.failTask(ctx, t, nil, err)
		return Outcome{Task: *t, Dispatch: FailOutcome{Error: ExecutionError{Message: err.Error()}}}, err
	}

	var lastErr error
	for attempt := 1; ; attempt++ {
		stopReason, dispatchOutcome, runErr := o.runAttempt(ctx, t, &exec, spec, rc, resumeSession)
		if runErr == nil {
			return Outcome{Task: *t, Execution: exec, Dispatch: dispatchOutcome, StopReason: stopReason}, nil
		}
		if ctx.Err() != nil {
			o.cancelInto(ctx, t, &exec, ctx.Err())
			return Outcome{
				Task: *t, Execution: exec,
				Dispatch: FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Code: "CANCELLED", Message: ctx.Err().Error()}},
			}, ctx.Err()
		}
		if failed, ferr := o.coord.Fail(exec.ID, "EXECUTION_FAILED", runErr.Error()); ferr == nil {
			exec = failed
		}
		if attempt < rc.maxAttempts {
			retry, rerr := o.coord.Retry(exec.ID)
			if rerr != nil {
				lastErr = rerr
				break
			}
			updated, serr := o.tasks.SwitchExecution(t.ID, retry.ID)
			if serr != nil {
				lastErr = serr
				break
			}
			*t = updated
			exec = retry
			resumeSession = false
			if started, serr := o.coord.Start(exec.ID); serr != nil {
				lastErr = serr
				break
			} else {
				exec = started
			}
			continue
		}
		lastErr = runErr
		break
	}
	o.failTask(ctx, t, &exec, lastErr)
	return Outcome{
		Task: *t, Execution: exec,
		Dispatch: FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Code: "EXECUTION_FAILED", Message: lastErr.Error()}},
	}, lastErr
}

func runtimeType(spec WorkerSpec) string {
	if spec.Name == "" {
		return "acp"
	}
	return "acp"
}

// acquireExecution 获取本次尝试的 Execution：崩溃恢复沿用原 Execution ID，
// 重试/首次执行创建新 Execution；Task 同步迁移到 RUNNING。
func (o *Orchestrator) acquireExecution(t *task.Task, runtimeType string, resuming bool) (task.Execution, bool, error) {
	if resuming {
		if active, ok := o.coord.ActiveForTask(t.ID); ok {
			switch active.Status {
			case task.ExecutionCreated:
				started, err := o.coord.Start(active.ID)
				return started, true, err
			case task.ExecutionSuspended:
				resumed, err := o.coord.Resume(active.ID)
				return resumed, true, err
			default:
				return active, true, nil
			}
		}
	}
	exec, err := o.coord.BeginNew(t.ID, runtimeType)
	if err != nil {
		return task.Execution{}, false, err
	}
	resume := false
	if t.Status == task.StatusQueued {
		updated, err := o.tasks.StartExecution(t.ID, exec.ID)
		if err != nil {
			return task.Execution{}, false, err
		}
		*t = updated
	} else {
		updated, err := o.tasks.SwitchExecution(t.ID, exec.ID)
		if err != nil {
			return task.Execution{}, false, err
		}
		*t = updated
		resume = resuming
	}
	started, err := o.coord.Start(exec.ID)
	if err != nil {
		return task.Execution{}, false, err
	}
	return started, resume, nil
}

// runAttempt 跑一次 Execution：连接 worker、建立/恢复会话、执行 prompt、收集产物。
func (o *Orchestrator) runAttempt(
	ctx context.Context, t *task.Task, exec *task.Execution, spec WorkerSpec, rc runConfig, resumeSession bool,
) (string, DispatchOutcome, error) {
	client, err := o.startWorker(ctx, spec)
	if err != nil {
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}}, err
	}
	defer func() {
		// processConn.Close 在 worker 卡死时会 5s 强杀并返回诊断错误 ——
		// 吞掉它，强杀这件事就永远无迹可循
		if err := client.Close(); err != nil {
			slog.Warn("dispatch: close worker", "worker", spec.Name, "err", err)
		}
	}()

	init, err := client.Initialize(ctx)
	if err != nil {
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}},
			fmt.Errorf("initialize worker %q: %w", spec.Name, err)
	}
	cwd := t.Worktree
	if cwd == "" {
		cwd = primaryCwd(t)
	}
	sessionID, err := o.establishSession(ctx, client, init, t, cwd, resumeSession)
	if err != nil {
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}}, err
	}
	if err := o.tasks.Save(t); err != nil {
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}}, err
	}
	if updated, err := o.coord.SetRuntimeSession(exec.ID, sessionID); err == nil {
		*exec = updated
	}

	client.SetCallbacks(ClientCallbacks{
		OnUpdate: func(u protocol.SessionUpdate) {
			if o.progress != nil {
				o.progress(t.ID, u.Update)
			}
		},
		OnPermission: rc.permission, // nil = 无人值守拒绝
	})

	stop, err := client.Prompt(ctx, sessionID, []protocol.ContentBlock{protocol.TextBlock(t.Prompt)})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: ctxErr.Error()}}, ctxErr
		}
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}},
			fmt.Errorf("prompt: %w", err)
	}

	if t.Kind == task.KindCode {
		commits, err := CollectCommits(ctx, t.Worktree, t.BaseCommit)
		if err != nil {
			return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}},
				fmt.Errorf("collect commits: %w", err)
		}
		t.Commits = commits
		diffStat, err := CollectDiffStat(ctx, t.Worktree, t.BaseCommit)
		if err != nil {
			return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}},
				fmt.Errorf("collect diff stat: %w", err)
		}
		t.DiffStat = diffStat
	}
	if err := o.tasks.Save(t); err != nil {
		return "", FailOutcome{ExecutionID: exec.ID, Error: ExecutionError{Message: err.Error()}}, err
	}
	return stop, CompleteOutcome{
		ExecutionID: exec.ID,
		Result:      ExecutionResult{StopReason: stop, Commits: append([]string(nil), t.Commits...), DiffStat: t.DiffStat},
	}, nil
}

// establishSession 建立或恢复 worker 会话：崩溃恢复且 worker 声明 loadSession
// 能力时走 session/load 续接上下文；否则开新会话（任务从头执行，优雅降级）。
// 会话 ID 持久化到 Task.WorkerSession 供下次恢复。
func (o *Orchestrator) establishSession(
	ctx context.Context, client *Client, init protocol.InitializeResponse,
	t *task.Task, cwd string, resuming bool,
) (string, error) {
	if resuming && t.WorkerSession != "" && init.AgentCapabilities.Has("loadSession") {
		sessionID, err := client.SessionLoad(ctx, t.WorkerSession, cwd)
		if err != nil {
			// load 失败不致命：降级为全新会话重跑任务
			sessionID, err = client.NewSession(ctx, cwd)
			if err != nil {
				return "", fmt.Errorf("new session after failed load: %w", err)
			}
		}
		t.WorkerSession = sessionID
		return sessionID, nil
	}
	sessionID, err := client.NewSession(ctx, cwd)
	if err != nil {
		return "", fmt.Errorf("new session: %w", err)
	}
	t.WorkerSession = sessionID
	return sessionID, nil
}

// verifyWorkspace 崩溃恢复前置校验：code 任务的 worktree 应仍存在且可用。
// ctx 透传给 git 子进程：大仓库/网络挂载上 git 变慢时，用户取消能即时生效。
func (o *Orchestrator) verifyWorkspace(ctx context.Context, t *task.Task) error {
	if t.Kind != task.KindCode || t.Worktree == "" {
		return nil
	}
	if !DetectGit(ctx, t.Worktree) {
		return fmt.Errorf("worktree %s is gone or not a git work tree", t.Worktree)
	}
	return nil
}

// primaryCwd 返回任务声明的首个授权目录；旧任务没有 Cwd 时回退到 Repo。
func primaryCwd(t *task.Task) string {
	if len(t.Cwd) > 0 {
		return t.Cwd[0]
	}
	return t.Repo
}

// prepare 按 Kind 做派发前置：code 任务校验 git 仓库并建 worktree；
// general 任务仅补齐默认工作目录。成功后把结果写回 t（BaseCommit/Worktree/Branch）。
func (o *Orchestrator) prepare(ctx context.Context, t *task.Task) error {
	switch t.Kind {
	case task.KindCode:
		if len(t.Cwd) > 0 {
			t.Repo = t.Cwd[0]
		}
		if t.Repo == "" {
			return errors.New("code task requires repo")
		}
		if !DetectGit(ctx, t.Repo) {
			return fmt.Errorf("repo %s is not a git work tree", t.Repo)
		}
		base, err := HeadCommit(ctx, t.Repo)
		if err != nil {
			return fmt.Errorf("resolve HEAD: %w", err)
		}
		t.BaseCommit = base
		t.Branch = "dispatch/" + t.ID
		t.Worktree = filepath.Join(t.Repo, ".goworker", "dispatch", t.ID)
		if err := AddWorktree(ctx, t.Repo, t.Worktree, t.Branch); err != nil {
			return fmt.Errorf("add worktree: %w", err)
		}
	case task.KindGeneral:
		if len(t.Cwd) > 0 {
			t.Repo = t.Cwd[0]
		}
		if t.Repo == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return fmt.Errorf("general task without repo requires home dir: %w", err)
			}
			t.Repo = home
		}
	default:
		return fmt.Errorf("invalid kind %q", t.Kind)
	}
	return nil
}

func (o *Orchestrator) startWorker(ctx context.Context, spec WorkerSpec) (*Client, error) {
	opener := o.opener
	if opener == nil {
		opener = ProcessOpener
	}
	return StartWorkerWithOpener(ctx, spec, opener)
}

// cancelInto 取消当前 Execution 并落 cancelled 终态、清理 code 任务 worktree。
func (o *Orchestrator) cancelInto(ctx context.Context, t *task.Task, exec *task.Execution, cause error) {
	if exec != nil && exec.ID != "" {
		if cancelled, err := o.coord.Cancel(exec.ID); err == nil {
			*exec = cancelled
		}
	}
	if !t.Status.Terminal() {
		if err := t.Cancel(); err != nil {
			_ = t.FailInto(cause.Error())
		}
		_ = o.tasks.Save(t)
	}
	o.cleanupCodeWorkspace(ctx, t)
}

// failTask 结束当前 Execution 并把任务落 failed、清理 code 任务 worktree。
// 已在终态（如 cancelled）则只保快照。
func (o *Orchestrator) failTask(ctx context.Context, t *task.Task, exec *task.Execution, cause error) {
	if exec != nil && exec.ID != "" {
		if current, ok := o.coord.Get(exec.ID); ok && !current.Status.Terminal() {
			if failed, err := o.coord.Fail(exec.ID, "EXECUTION_FAILED", cause.Error()); err == nil {
				*exec = failed
			}
		}
	}
	if !t.Status.Terminal() {
		if err := t.FailInto(cause.Error()); err != nil {
			_ = o.tasks.Save(t)
			return
		}
		_ = o.tasks.Save(t)
	}
	o.cleanupCodeWorkspace(ctx, t)
}

// cleanupCodeWorkspace 清理失败/取消 code 任务的 worktree（保留分支便于排查）。
func (o *Orchestrator) cleanupCodeWorkspace(ctx context.Context, t *task.Task) {
	if t.Kind != task.KindCode || t.Worktree == "" {
		return
	}
	_ = RemoveWorktree(ctx, t.Repo, t.Worktree, t.Branch, false)
}
