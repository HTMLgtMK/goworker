package task

import (
	"strings"
)

// ErrorCodeReviewRejected Feature 场景下 REVIEW rejected 的默认业务策略：
// Task 进入 FAILED 并带此错误码（下游按上游非 COMPLETED 处理）。
const ErrorCodeReviewRejected = "REVIEW_REJECTED"

// FeatureCounts 是 feature 的确定性 rollup 计数（读时计算，不落盘）。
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

// RollupFeature 从子任务快照与交互快照计算 feature 计数。
// review 计数来自 PENDING 的 REVIEW Interaction（流程无 review 节点则永远为 0）。
func RollupFeature(tasks []Task, interactions []Interaction) FeatureCounts {
	pendingReview := make(map[string]bool)
	for _, item := range interactions {
		if item.Type == InteractionReview && item.Status == InteractionPending {
			pendingReview[item.TaskID] = true
		}
	}
	var c FeatureCounts
	for _, tk := range tasks {
		c.Total++
		switch tk.Status {
		case StatusCompleted:
			c.Done++
		case StatusRunning:
			if pendingReview[tk.ID] {
				c.Review++
			} else {
				c.Running++
			}
		case StatusFailed:
			if tk.ErrorCode == ErrorCodeReviewRejected {
				c.Rejected++
			} else {
				c.Failed++
			}
		case StatusCancelled:
			c.Cancelled++
		default:
			c.Pending++
		}
	}
	return c
}

// FeatureProjection 是覆盖在 counts 之上的 feature 状态投影（不落存储）。
// 唯一落盘的 feature 级终态是 Finalize；其余状态全部读时派生。
func FeatureProjection(f Feature, c FeatureCounts) string {
	if f.Finalize != nil {
		return string(f.Finalize.Status)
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

// Ready 报告任务是否就绪：全部上游 Task COMPLETED（不是执行结束，也不是 REVIEW 创建）。
func Ready(t Task, byKey map[string]Task) bool {
	for _, dep := range t.DependsOn {
		up, ok := byKey[dep]
		if !ok || up.Status != StatusCompleted {
			return false
		}
	}
	return true
}

// BlockedReasonFor 生成阻塞原因；全部依赖 COMPLETED 时返回空串。
// 终态非 COMPLETED 上游标「上游 X 已失败/已拒绝/已取消」，普通未完成上游标「等待 X」。
func BlockedReasonFor(t Task, byKey map[string]Task) string {
	var dead, waits []string
	for _, dep := range t.DependsOn {
		up, ok := byKey[dep]
		if !ok {
			waits = append(waits, dep)
			continue
		}
		switch up.Status {
		case StatusCompleted:
		case StatusFailed:
			if up.ErrorCode == ErrorCodeReviewRejected {
				dead = append(dead, "上游 "+dep+" 已拒绝")
			} else {
				dead = append(dead, "上游 "+dep+" 已失败")
			}
		case StatusCancelled:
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
