package dispatcher

import (
	"context"
	"fmt"
	"strings"
	"time"

	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

// Feature 编排动作的结构化结果：REST API / ACP action / 未来 orchestrator
// 直接消费这些字段，不再解析 CLI 文本判定成败。

type CascadeResult struct {
	OK          bool     `json:"ok"`
	Applied     bool     `json:"applied"`
	FeatureID   string   `json:"feature_id"`
	UpstreamKey string   `json:"upstream_key"`
	Cancelled   []string `json:"cancelled"`
	Error       string   `json:"error,omitempty"`
}

type DetachResult struct {
	OK          bool   `json:"ok"`
	Applied     bool   `json:"applied"`
	FeatureID   string `json:"feature_id"`
	TaskKey     string `json:"task_key"`
	UpstreamKey string `json:"upstream_key"`
	Error       string `json:"error,omitempty"`
}

type FeatureFinalizeResult struct {
	OK             bool                `json:"ok"`
	Recorded       bool                `json:"recorded"`
	Confirmed      bool                `json:"confirmed"`
	FeatureID      string              `json:"feature_id"`
	Status         string              `json:"status"`
	AggregateStat  string              `json:"aggregate_stat,omitempty"`
	Modules        []featureDiffModule `json:"modules"`
	Cleaned        bool                `json:"cleaned"`
	PendingCleanup []string            `json:"pending_cleanup"`
	CleanupError   string              `json:"cleanup_error,omitempty"`
	Error          string              `json:"error,omitempty"`
}

// cascadeFeature 是级联取消的结构化实现；confirm=false 只计算预览。
func (p *DispatcherPlugin) cascadeFeature(featureID, failedKey string, confirm bool) CascadeResult {
	result := CascadeResult{FeatureID: featureID, UpstreamKey: failedKey, Cancelled: []string{}}
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		result.Error = fmt.Sprintf("Feature %s 不存在", featureID)
		return result
	}
	tasks := p.tasksForFeature(feature)
	var failed task.Task
	found := false
	for _, tk := range tasks {
		if tk.Key == failedKey {
			failed, found = tk, true
			break
		}
	}
	if !found {
		result.Error = fmt.Sprintf("Feature %s 中不存在任务 %s", featureID, failedKey)
		return result
	}
	if failed.Status != task.StatusFailed && failed.Status != task.StatusCancelled {
		result.Error = fmt.Sprintf("级联起点 %s 必须是 failed（含 review rejected）或 cancelled，当前为 %s", failedKey, failed.Status)
		return result
	}
	closure := dispatch.CascadeClosure(tasks, failedKey)
	result.Cancelled = append([]string(nil), closure...)
	result.OK = true
	if len(closure) == 0 || !confirm {
		return result
	}
	byKey := make(map[string]task.Task, len(tasks))
	for _, tk := range tasks {
		byKey[tk.Key] = tk
	}
	cancelled := make([]string, 0, len(closure))
	for _, key := range closure {
		if _, err := p.orch.Tasks().Cancel(byKey[key].ID); err != nil {
			result.OK = false
			result.Cancelled = cancelled
			result.Error = fmt.Sprintf("取消 %s 失败：%v", key, err)
			return result
		}
		cancelled = append(cancelled, key)
	}
	result.Cancelled = cancelled
	result.Applied = true
	p.audit("feature_cascade", featureID, "upstream="+failedKey+";cancelled="+strings.Join(closure, ","))
	p.publishFeatureEvent("feature.updated", featureID)
	return result
}

// detachFeature 移除依赖的结构化实现；confirm=false 只预览。
func (p *DispatcherPlugin) detachFeature(featureID, taskKey, upstreamKey string, confirm bool) DetachResult {
	result := DetachResult{FeatureID: featureID, TaskKey: taskKey, UpstreamKey: upstreamKey}
	p.transitionMu.Lock()
	defer p.transitionMu.Unlock()

	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		result.Error = fmt.Sprintf("Feature %s 不存在", featureID)
		return result
	}
	taskID, ok := feature.Tasks[taskKey]
	if !ok {
		result.Error = fmt.Sprintf("Feature %s 中不存在任务 %s", featureID, taskKey)
		return result
	}
	tk, ok := p.store.Get(taskID)
	if !ok {
		result.Error = fmt.Sprintf("任务 %s 不存在", taskID)
		return result
	}
	if tk.Status != task.StatusQueued {
		result.Error = fmt.Sprintf("任务 %s 已开始，只有未开始任务可移除依赖", taskKey)
		return result
	}
	if !dispatch.RemoveDependency(&tk, upstreamKey) {
		result.Error = fmt.Sprintf("任务 %s 不依赖 %s", taskKey, upstreamKey)
		return result
	}
	result.OK = true
	if !confirm {
		return result
	}
	if err := p.store.Update(&tk); err != nil {
		result.OK = false
		result.Error = fmt.Sprintf("保存依赖变更失败：%v", err)
		return result
	}
	result.Applied = true
	p.audit("feature_detach_dep", featureID, "task="+taskKey+";upstream="+upstreamKey)
	p.publishFeatureEvent("feature.updated", featureID)
	p.requestFeatureTick()
	return result
}

// finalizeFeature 是收尾的结构化实现：预览/终态判定/聚合 diff/清理/重试全部返回字段。
func (p *DispatcherPlugin) finalizeFeature(ctx context.Context, actor, featureID string, confirm bool) FeatureFinalizeResult {
	result := FeatureFinalizeResult{
		FeatureID: featureID, Confirmed: confirm,
		Modules: []featureDiffModule{}, PendingCleanup: []string{},
	}
	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		result.Error = fmt.Sprintf("Feature %s 不存在", featureID)
		return result
	}
	tasks := p.tasksForFeature(feature)
	wasFinalized := feature.Finalize != nil
	if !featureTaskSetComplete(feature, tasks) {
		result.Error = "feature task set 未完整恢复，不能收尾"
		return result
	}
	if feature.Finalize == nil {
		if len(tasks) == 0 {
			result.Error = "feature 没有任务，不能收尾"
			return result
		}
		for _, child := range tasks {
			if !child.Status.Terminal() {
				result.Error = fmt.Sprintf("收尾门未开启：任务 %s 仍处于 %s（需要全部到达终态）", child.Key, child.Status)
				return result
			}
		}
		modules, aggregate, err := aggregateFeatureDiff(ctx, tasks)
		if err != nil {
			result.Error = fmt.Sprintf("聚合 diff 失败：%v", err)
			return result
		}
		status := task.FinalizeStatus(featureFinalizeStatus(tasks))
		result.OK = true
		result.Modules = modules
		result.AggregateStat = aggregate
		result.Status = string(status)
		if !confirm {
			return result
		}
		feature.Finalize = &task.FeatureFinalize{
			Actor: actor, Status: status, AggregateStat: aggregate, At: time.Now().UTC(),
		}
		if err := p.featureStore.Update(&feature); err != nil {
			result.OK = false
			result.Error = fmt.Sprintf("保存收尾结果失败：%v", err)
			return result
		}
		p.publishFeatureEvent("feature.finalized", feature.ID)
	} else {
		result.OK = true
		result.Status = string(feature.Finalize.Status)
		result.AggregateStat = feature.Finalize.AggregateStat
	}
	result.Recorded = feature.Finalize != nil
	result.Cleaned = feature.Finalize.Cleaned
	result.PendingCleanup = append(result.PendingCleanup, feature.Finalize.PendingCleanup...)
	if !confirm {
		return result
	}
	cleanupErr := p.retryFeatureCleanup(ctx, &feature)
	result.Cleaned = feature.Finalize.Cleaned
	result.PendingCleanup = append(result.PendingCleanup[:0], feature.Finalize.PendingCleanup...)
	if cleanupErr != nil {
		result.CleanupError = cleanupErr.Error()
	}
	attempt := "initial"
	if wasFinalized {
		attempt = "retry"
	}
	cleanupStatus := "cleaned"
	if cleanupErr != nil {
		cleanupStatus = "pending"
	}
	p.audit("feature_finalize", feature.ID, fmt.Sprintf("%s attempt=%s cleanup=%s pending=%d",
		feature.Finalize.Status, attempt, cleanupStatus, len(feature.Finalize.PendingCleanup)))
	return result
}

// ---- 文本格式化（CLI / ACP message chunk 沿用原有文案） ----

func formatCascadeResult(result CascadeResult, write func(string)) {
	if !result.OK {
		write(fmt.Sprintf("✘ %s\n", result.Error))
		return
	}
	if len(result.Cancelled) == 0 {
		write("没有需要级联取消的未开始下游任务。\n")
		return
	}
	if !result.Applied {
		write("将取消：" + strings.Join(result.Cancelled, ", ") + "\n")
		write("确认请追加 --confirm。\n")
		return
	}
	write("✔ 已级联取消：" + strings.Join(result.Cancelled, ", ") + "\n")
}

func formatDetachResult(result DetachResult, write func(string)) {
	if !result.OK {
		write(fmt.Sprintf("✘ %s\n", result.Error))
		return
	}
	if !result.Applied {
		write(fmt.Sprintf("将从 %s 移除依赖 %s。\n", result.TaskKey, result.UpstreamKey))
		write("确认请追加 --confirm。\n")
		return
	}
	write(fmt.Sprintf("✔ 已移除 %s 对 %s 的依赖\n", result.TaskKey, result.UpstreamKey))
}

func formatFeatureFinalize(result FeatureFinalizeResult, write func(string)) {
	if !result.OK && result.Error != "" {
		write(fmt.Sprintf("✘ %s\n", result.Error))
		return
	}
	if !result.Confirmed && !result.Recorded {
		write(fmt.Sprintf("收尾预览：%s · %s\n%s", result.FeatureID, result.Status, formatFeatureDiff(result.Modules, result.AggregateStat)))
		write("确认收尾请附加 --confirm。\n")
		return
	}
	if !result.Confirmed && result.Recorded {
		write(fmt.Sprintf("Feature %s 已判定为 %s；待清理 %d 项。重试请附加 --confirm。\n",
			result.FeatureID, result.Status, len(result.PendingCleanup)))
		return
	}
	if result.CleanupError != "" {
		write(fmt.Sprintf("✘ 收尾已记录，cleanup 仍待重试：%s\n", result.CleanupError))
		return
	}
	write(fmt.Sprintf("✔ Feature %s 收尾为 %s；cleanup=%t\n", result.FeatureID, result.Status, result.Cleaned))
}
