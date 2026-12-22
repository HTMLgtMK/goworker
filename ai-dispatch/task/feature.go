package task

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

// Feature 是一个带依赖关系的任务族的持久记录。状态不落在这里：rollup 读时
// 从任务快照计算（见 dispatch.FeatureStatus），只有收尾结果由 Finalize 承载。
type Feature struct {
	ID          string            `json:"id"`
	Title       string            `json:"title"`
	Source      string            `json:"source,omitempty"`
	Fingerprint string            `json:"fingerprint"`
	RequestKey  string            `json:"request_key,omitempty"`
	CreatedBy   string            `json:"created_by,omitempty"`
	Keys        []string          `json:"keys"`  // manifest 声明顺序
	Tasks       map[string]string `json:"tasks"` // key -> task_id
	Finalize    *FeatureFinalize  `json:"finalize,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// FeatureFinalize 是收尾门的持久记录：终态判定 + 聚合 diff 概要 + 清理结果。
type FeatureFinalize struct {
	Actor          string    `json:"actor,omitempty"`
	Status         string    `json:"status"` // done | closed_partial
	AggregateStat  string    `json:"aggregate_stat,omitempty"`
	Cleaned        bool      `json:"cleaned"`
	PendingCleanup []string  `json:"pending_cleanup,omitempty"`
	At             time.Time `json:"at"`
}

// NewFeatureID 生成 feat_<16hex>。
func NewFeatureID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("task: rand: " + err.Error())
	}
	return "feat_" + hex.EncodeToString(b[:])
}

// Clone 深拷贝 map/slice/finalize，避免调用方修改快照影响 store 内部状态。
func (f Feature) Clone() Feature {
	out := f
	out.Keys = append([]string(nil), f.Keys...)
	if f.Tasks != nil {
		out.Tasks = make(map[string]string, len(f.Tasks))
		for k, v := range f.Tasks {
			out.Tasks[k] = v
		}
	}
	if f.Finalize != nil {
		fin := *f.Finalize
		fin.PendingCleanup = append([]string(nil), f.Finalize.PendingCleanup...)
		out.Finalize = &fin
	}
	return out
}

// Validate 校验 feature 记录的基本完整性（落盘前由导入用例调用）。
func (f Feature) Validate() error {
	if f.ID == "" {
		return fmt.Errorf("feature: empty id")
	}
	if f.Title == "" {
		return fmt.Errorf("feature: title is required")
	}
	if len(f.Keys) == 0 {
		return fmt.Errorf("feature: no tasks")
	}
	for _, k := range f.Keys {
		if f.Tasks[k] == "" {
			return fmt.Errorf("feature: task key %q has no task id", k)
		}
	}
	return nil
}
