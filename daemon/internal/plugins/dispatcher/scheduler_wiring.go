package dispatcher

import (
	"fmt"
	"log/slog"
	"strings"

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
	p.mu.Lock()
	active := len(p.running)
	running := make(map[string]struct{}, active)
	deferred := make(map[string]struct{}, len(p.deferred))
	for id := range p.running {
		running[id] = struct{}{}
	}
	for id := range p.deferred {
		deferred[id] = struct{}{}
	}
	p.mu.Unlock()

	seenDeferred := make(map[string]struct{}, len(deferred))
	for _, tk := range tasks {
		if tk.FeatureID != "" {
			if tk.Status != task.StatusDispatching && tk.Status != task.StatusWorking {
				continue
			}
		} else {
			if _, exists := deferred[tk.ID]; !exists {
				continue
			}
			seenDeferred[tk.ID] = struct{}{}
			if tk.Status != task.StatusQueued && tk.Status != task.StatusDispatching && tk.Status != task.StatusWorking {
				p.mu.Lock()
				delete(p.deferred, tk.ID)
				p.mu.Unlock()
				continue
			}
		}
		if _, exists := running[tk.ID]; exists || active >= maxParallel {
			continue
		}
		p.launch(&tk)
		p.mu.Lock()
		_, launched := p.running[tk.ID]
		p.mu.Unlock()
		if launched {
			active++
			running[tk.ID] = struct{}{}
		}
	}
	for id := range deferred {
		if _, exists := seenDeferred[id]; !exists {
			p.mu.Lock()
			delete(p.deferred, id)
			p.mu.Unlock()
		}
	}

	tasks = p.store.List()
	p.mu.Lock()
	active = len(p.running)
	for i := range tasks {
		if _, exists := p.running[tasks[i].ID]; exists && tasks[i].FeatureID != "" && tasks[i].Status == task.StatusQueued {
			tasks[i].Status = task.StatusDispatching
		}
	}
	p.mu.Unlock()

	result := dispatch.PlanTick(tasks, active, maxParallel)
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

func (p *DispatcherPlugin) featureCascade(featureID, failedKey string, confirm bool, write func(string)) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		write(fmt.Sprintf("✘ Feature %s 不存在\n", featureID))
		return
	}
	var failed task.Task
	found := false
	for _, tk := range p.tasksForFeature(feature) {
		if tk.Key == failedKey {
			failed, found = tk, true
			break
		}
	}
	if !found {
		write(fmt.Sprintf("✘ Feature %s 中不存在任务 %s\n", featureID, failedKey))
		return
	}
	if failed.Status != task.StatusFailed && failed.Status != task.StatusRejected && failed.Status != task.StatusCancelled {
		write(fmt.Sprintf("✘ 级联起点 %s 必须是 failed、rejected 或 cancelled，当前为 %s\n", failedKey, failed.Status))
		return
	}

	tasks := p.tasksForFeature(feature)
	closure := dispatch.CascadeClosure(tasks, failedKey)
	if len(closure) == 0 {
		write("没有需要级联取消的未开始下游任务。\n")
		return
	}
	write("将取消：" + strings.Join(closure, ", ") + "\n")
	if !confirm {
		write("确认请追加 --confirm。\n")
		return
	}
	byKey := make(map[string]task.Task, len(tasks))
	for _, tk := range tasks {
		byKey[tk.Key] = tk
	}
	for _, key := range closure {
		tk := byKey[key]
		if err := tk.Transition(task.StatusCancelled); err != nil {
			write(fmt.Sprintf("✘ 取消 %s 失败：%v\n", key, err))
			return
		}
		if err := p.updateTask(&tk); err != nil {
			write(fmt.Sprintf("✘ 保存 %s 失败：%v\n", key, err))
			return
		}
	}
	p.audit("feature_cascade", featureID, "upstream="+failedKey+";cancelled="+strings.Join(closure, ","))
	write("✔ 已级联取消：" + strings.Join(closure, ", ") + "\n")
}

func (p *DispatcherPlugin) featureDetach(featureID, taskKey, upstreamKey string, confirm bool, write func(string)) {
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		write(fmt.Sprintf("✘ Feature %s 不存在\n", featureID))
		return
	}
	taskID, ok := feature.Tasks[taskKey]
	if !ok {
		write(fmt.Sprintf("✘ Feature %s 中不存在任务 %s\n", featureID, taskKey))
		return
	}
	tk, ok := p.store.Get(taskID)
	if !ok {
		write(fmt.Sprintf("✘ 任务 %s 不存在\n", taskID))
		return
	}
	if tk.Status != task.StatusQueued {
		write(fmt.Sprintf("✘ 任务 %s 已开始，只有未开始任务可移除依赖\n", taskKey))
		return
	}
	if !dispatch.RemoveDependency(&tk, upstreamKey) {
		write(fmt.Sprintf("✘ 任务 %s 不依赖 %s\n", taskKey, upstreamKey))
		return
	}
	write(fmt.Sprintf("将从 %s 移除依赖 %s。\n", taskKey, upstreamKey))
	if !confirm {
		write("确认请追加 --confirm。\n")
		return
	}
	if err := p.store.Update(&tk); err != nil {
		write(fmt.Sprintf("✘ 保存依赖变更失败：%v\n", err))
		return
	}
	p.audit("feature_detach_dep", featureID, "task="+taskKey+";upstream="+upstreamKey)
	write(fmt.Sprintf("✔ 已移除 %s 对 %s 的依赖\n", taskKey, upstreamKey))
	p.requestFeatureTick()
}
