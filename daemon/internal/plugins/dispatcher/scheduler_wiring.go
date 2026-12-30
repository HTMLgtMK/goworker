package dispatcher

import (
	"log/slog"

	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

func (p *DispatcherPlugin) requestFeatureTick() {
	select {
	case p.featureTicks <- struct{}{}:
	default:
	}
}

func (p *DispatcherPlugin) featureSchedulerLoop() {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopped:
			return
		case <-p.featureTicks:
			p.runFeatureTick()
		}
	}
}

func (p *DispatcherPlugin) runFeatureTick() {
	p.featureTickMu.Lock()
	defer p.featureTickMu.Unlock()

	select {
	case <-p.stopped:
		return
	default:
	}

	maxParallel := p.maxParallel()
	tasks := p.store.List()
	ownedTasks := make([]task.Task, 0, len(tasks))
	for _, tk := range tasks {
		if p.featureTaskOwned(tk) {
			ownedTasks = append(ownedTasks, tk)
		}
	}
	p.mu.Lock()
	running := make(map[string]struct{}, len(p.running))
	for id := range p.running {
		running[id] = struct{}{}
	}
	p.mu.Unlock()
	// 崩溃恢复：RUNNING 且不在 running 表里、且不是挂起等待交互的任务重新 launch
	// （恢复沿用原 Execution ID；已挂起等 review/approval 的任务绝不重派）。
	for i := range ownedTasks {
		if ownedTasks[i].Status != task.StatusRunning {
			continue
		}
		if _, exists := running[ownedTasks[i].ID]; exists {
			continue
		}
		if p.awaitingInteraction(ownedTasks[i].ID) {
			continue
		}
		// 只有持久化了活跃 Execution 的 RUNNING 才是崩溃残留可恢复；
		// 旧模型只读映射来的 awaiting_review/working 任务没有 Execution 记录，不能重派。
		active, ok := p.orch.Executions().ActiveForTask(ownedTasks[i].ID)
		if !ok {
			continue
		}
		if active.Status == task.ExecutionSuspended {
			continue
		}
		p.launch(&ownedTasks[i])
		p.mu.Lock()
		_, launched := p.running[ownedTasks[i].ID]
		p.mu.Unlock()
		if launched {
			running[ownedTasks[i].ID] = struct{}{}
		}
	}
	p.mu.Lock()
	active := len(p.running)
	// 已在跑的排队任务在本次 tick 里视为 running，避免重复计入可派发集合。
	for i := range ownedTasks {
		if _, exists := p.running[ownedTasks[i].ID]; exists && ownedTasks[i].Status == task.StatusQueued {
			ownedTasks[i].Status = task.StatusRunning
		}
	}
	p.mu.Unlock()

	result := dispatch.PlanTick(ownedTasks, active, maxParallel)
	blocked := make(map[string]string, len(result.Blocked))
	for _, item := range result.Blocked {
		blocked[item.TaskID] = item.Reason
	}
	for _, tk := range p.store.List() {
		if tk.FeatureID == "" || tk.Status != task.StatusQueued {
			continue
		}
		reason := blocked[tk.ID]
		if tk.BlockedReason == reason {
			continue
		}
		tk.BlockedReason = reason
		if err := p.store.Update(&tk); err != nil {
			slog.Error("dispatcher: persist blocked reason", "task", tk.ID, "error", err)
		}
	}
	for i := range result.Launch {
		p.launch(&result.Launch[i])
	}
}

func (p *DispatcherPlugin) featureCascade(featureID, failedKey string, confirm bool, write func(string)) CascadeResult {
	result := p.cascadeFeature(featureID, failedKey, confirm)
	formatCascadeResult(result, write)
	return result
}

func (p *DispatcherPlugin) featureDetach(featureID, taskKey, upstreamKey string, confirm bool, write func(string)) DetachResult {
	result := p.detachFeature(featureID, taskKey, upstreamKey, confirm)
	formatDetachResult(result, write)
	return result
}

// awaitingInteraction 报告任务是否有 PENDING 交互（等待人工，不得重派）。
func (p *DispatcherPlugin) awaitingInteraction(taskID string) bool {
	return len(p.interactionsM.PendingByTask(taskID)) > 0
}
