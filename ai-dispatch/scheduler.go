package dispatch

import (
	"strings"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// 调度核心：纯函数 + 快照计算，不做 IO。daemon 的插件接线负责在单 goroutine
// 里串行调用 PlanTick 并在回调里真正 launch —— 「恰好一次」由调用方的串行化
// 与任务状态迁移（queued → dispatching）共同保证，这里给出确定性决策。

// BlockedTask 是一条 queued 但依赖未满足的任务及原因。
type BlockedTask struct {
	TaskID string
	Key    string
	Reason string
}

// TickResult 是一次 tick 的决策：最多 Launch 个就绪任务可派发（受剩余槽位
// 限制）；Ready 是全部就绪任务 ID（含因容量未派发的，用于清除 blocked_reason）；
// Blocked 是仍被依赖阻塞的任务。
type TickResult struct {
	Launch  []task.Task
	Ready   []string
	Blocked []BlockedTask
}

// PlanTick 计算一次调度决策。只有带 FeatureID+Key 的 queued 任务参与编排：
// 散任务由各自的派发路径负责。active 是当前活动任务数（含散任务，共享槽位）；
// maxParallel <= 0 视为 1。
func PlanTick(tasks []task.Task, active, maxParallel int) TickResult {
	if maxParallel <= 0 {
		maxParallel = 1
	}
	idx := featureIndex(tasks)
	var res TickResult
	var readyTasks []task.Task
	for _, t := range tasks {
		if t.FeatureID == "" || t.Key == "" || t.Status != task.StatusQueued {
			continue
		}
		if reason := blockedReasonFor(t, idx[t.FeatureID]); reason != "" {
			res.Blocked = append(res.Blocked, BlockedTask{TaskID: t.ID, Key: t.Key, Reason: reason})
			continue
		}
		res.Ready = append(res.Ready, t.ID)
		readyTasks = append(readyTasks, t)
	}
	slots := maxParallel - active
	if slots < 0 {
		slots = 0
	}
	if slots > len(readyTasks) {
		slots = len(readyTasks)
	}
	res.Launch = readyTasks[:slots]
	return res
}

func featureIndex(tasks []task.Task) map[string]map[string]task.Task {
	idx := make(map[string]map[string]task.Task)
	for _, t := range tasks {
		if t.FeatureID == "" || t.Key == "" {
			continue
		}
		m := idx[t.FeatureID]
		if m == nil {
			m = make(map[string]task.Task)
			idx[t.FeatureID] = m
		}
		m[t.Key] = t
	}
	return idx
}

// blockedReasonFor 生成阻塞原因；全部依赖 done 时返回空串。终态非 done 上游
// 标「上游 X 已拒绝/已失败/已取消」，普通未完成上游标「等待 X」（含未知 key）。
func blockedReasonFor(t task.Task, byKey map[string]task.Task) string {
	var dead, waits []string
	for _, dep := range t.DependsOn {
		up, ok := byKey[dep]
		if !ok {
			waits = append(waits, dep)
			continue
		}
		switch up.Status {
		case task.StatusDone:
		case task.StatusRejected:
			dead = append(dead, "上游 "+dep+" 已拒绝")
		case task.StatusFailed:
			dead = append(dead, "上游 "+dep+" 已失败")
		case task.StatusCancelled:
			dead = append(dead, "上游 "+dep+" 已取消")
		default:
			waits = append(waits, dep)
		}
	}
	parts := dead
	if len(waits) > 0 {
		parts = append(parts, "等待 "+strings.Join(waits, "、"))
	}
	return strings.Join(parts, "；")
}

// CascadeClosure 返回因 failedKey 永久阻塞、需要级联取消的 queued 下游 key 列表
// （failedKey 所在 feature 的传递闭包；已启动/已终态任务不受影响）。
func CascadeClosure(tasks []task.Task, failedKey string) []string {
	featureID := ""
	for _, t := range tasks {
		if t.Key == failedKey {
			featureID = t.FeatureID
			break
		}
	}
	if featureID == "" {
		return nil
	}
	byKey := make(map[string]task.Task)
	order := make([]string, 0, len(tasks))
	for _, t := range tasks {
		if t.FeatureID != featureID || t.Key == "" {
			continue
		}
		byKey[t.Key] = t
		order = append(order, t.Key)
	}
	if _, ok := byKey[failedKey]; !ok {
		return nil
	}
	broken := map[string]bool{failedKey: true}
	var out []string
	for changed := true; changed; {
		changed = false
		for _, key := range order {
			t := byKey[key]
			if broken[key] || t.Status != task.StatusQueued {
				continue
			}
			for _, dep := range t.DependsOn {
				if broken[dep] {
					broken[key] = true
					out = append(out, key)
					changed = true
					break
				}
			}
		}
	}
	return out
}

// RemoveDependency 从任务快照的依赖里移除一条上游约束；返回是否发生了移除。
func RemoveDependency(t *task.Task, upstreamKey string) bool {
	for i, d := range t.DependsOn {
		if d == upstreamKey {
			t.DependsOn = append(t.DependsOn[:i], t.DependsOn[i+1:]...)
			return true
		}
	}
	return false
}

// DependencyOrder 返回 feature 任务的稳定拓扑序（入度为 0 的按输入顺序出队；
// 非法环上的剩余节点按输入顺序追加兜底——校验层已拒绝环，这里只防坏数据）。
func DependencyOrder(tasks []task.Task) []task.Task {
	byKey := make(map[string]task.Task, len(tasks))
	order := make([]string, 0, len(tasks))
	for _, t := range tasks {
		if t.Key == "" {
			continue
		}
		byKey[t.Key] = t
		order = append(order, t.Key)
	}
	remaining := make(map[string]int, len(order))
	dependents := make(map[string][]string, len(order))
	for _, key := range order {
		for _, dep := range byKey[key].DependsOn {
			if _, ok := byKey[dep]; !ok {
				continue
			}
			remaining[key]++
			dependents[dep] = append(dependents[dep], key)
		}
	}
	var ready []string
	for _, key := range order {
		if remaining[key] == 0 {
			ready = append(ready, key)
		}
	}
	out := make([]task.Task, 0, len(order))
	placed := make(map[string]bool, len(order))
	for len(ready) > 0 {
		key := ready[0]
		ready = ready[1:]
		if placed[key] {
			continue
		}
		placed[key] = true
		out = append(out, byKey[key])
		for _, child := range dependents[key] {
			remaining[child]--
			if remaining[child] <= 0 {
				ready = append(ready, child)
			}
		}
	}
	for _, key := range order {
		if !placed[key] {
			out = append(out, byKey[key])
		}
	}
	return out
}

// FeatureCounts 是 feature 的确定性 rollup 计数。
type FeatureCounts struct {
	Done      int `json:"done"`
	Review    int `json:"review"`
	Running   int `json:"running"`
	Pending   int `json:"pending"`
	Failed    int `json:"failed"`
	Rejected  int `json:"rejected"`
	Cancelled int `json:"cancelled"`
	Total     int `json:"total"`
}

// Rollup 从子任务快照计算 feature 计数。
func Rollup(tasks []task.Task) FeatureCounts {
	var c FeatureCounts
	for _, t := range tasks {
		c.Total++
		switch t.Status {
		case task.StatusDone:
			c.Done++
		case task.StatusAwaitingReview:
			c.Review++
		case task.StatusDispatching, task.StatusWorking, task.StatusMerging:
			c.Running++
		case task.StatusFailed:
			c.Failed++
		case task.StatusRejected:
			c.Rejected++
		case task.StatusCancelled:
			c.Cancelled++
		default:
			c.Pending++
		}
	}
	return c
}

// FeatureStatus 是覆盖在 counts 之上的 feature 状态投影（不落存储）：
// 已收尾 → finalize 判定；全终态未收尾 → awaiting_finalize；否则按活动强度。
func FeatureStatus(f task.Feature, c FeatureCounts) string {
	if f.Finalize != nil {
		return f.Finalize.Status
	}
	if c.Total > 0 && c.Done+c.Failed+c.Rejected+c.Cancelled == c.Total {
		return "awaiting_finalize"
	}
	if c.Running > 0 {
		return "running"
	}
	if c.Review > 0 {
		return "review"
	}
	return "pending"
}
