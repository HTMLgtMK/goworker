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
	ID          string `json:"id"`
	Title       string `json:"title"`
	Source      string `json:"source,omitempty"`
	Fingerprint string `json:"fingerprint"`
	RequestKey  string `json:"request_key,omitempty"`
	CreatedBy   string `json:"created_by,omitempty"`
	// Cwd 是 feature 的授权工作目录 scope；任务 cwd 不得超出该列表。
	Cwd         []string          `json:"cwd,omitempty"`
	Keys        []string          `json:"keys"`                   // manifest 声明顺序
	Tasks       map[string]string `json:"tasks"`                  // key -> task_id
	Manifest    []FeatureTask     `json:"manifest,omitempty"`     // import 恢复用的不可变任务定义
	ImportState string            `json:"import_state,omitempty"` // importing | complete
	Finalize    *FeatureFinalize  `json:"finalize,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

const (
	ImportImporting = "importing"
	ImportComplete  = "complete"
)

// FinalizeStatus 收尾终态判定。
type FinalizeStatus string

const (
	FinalizeStatusDone          FinalizeStatus = "done"
	FinalizeStatusClosedPartial FinalizeStatus = "closed_partial"
)

// ValidFinalizeStatus 报告收尾判定是否合法。
func ValidFinalizeStatus(s FinalizeStatus) bool {
	return s == FinalizeStatusDone || s == FinalizeStatusClosedPartial
}

// FeatureTask 是 feature 快照中的导入定义；任务项落盘成功后依旧保留，供审计与恢复。
type FeatureTask struct {
	Key    string `json:"key"`
	Title  string `json:"title"`
	Prompt string `json:"prompt"`
	Worker string `json:"worker,omitempty"`
	Kind   Kind   `json:"kind"`
	Repo   string `json:"repo,omitempty"`
	// Cwd 是该任务的授权工作目录列表（继承/收窄 feature scope）；Repo 是首个 cwd。
	Cwd       []string `json:"cwd,omitempty"`
	DependsOn []string `json:"depends_on,omitempty"`
	// Review 声明该任务的编排流程是否包含 review 节点；nil 等价 true（存量行为）。
	Review *bool `json:"review,omitempty"`
}

// ReviewEnabled 报告该任务流程是否包含 review 节点。
func (t FeatureTask) ReviewEnabled() bool { return t.Review == nil || *t.Review }

// FeatureFinalize 是收尾门的持久记录：终态判定 + 聚合 diff 概要 + 清理结果。
type FeatureFinalize struct {
	Actor          string         `json:"actor,omitempty"`
	Status         FinalizeStatus `json:"status"` // done | closed_partial
	AggregateStat  string         `json:"aggregate_stat,omitempty"`
	Cleaned        bool           `json:"cleaned"`
	PendingCleanup []string       `json:"pending_cleanup,omitempty"`
	At             time.Time      `json:"at"`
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
	out.Cwd = append([]string(nil), f.Cwd...)
	if f.Tasks != nil {
		out.Tasks = make(map[string]string, len(f.Tasks))
		for k, v := range f.Tasks {
			out.Tasks[k] = v
		}
	}
	out.Manifest = append([]FeatureTask(nil), f.Manifest...)
	for i := range out.Manifest {
		out.Manifest[i].DependsOn = append([]string(nil), f.Manifest[i].DependsOn...)
		out.Manifest[i].Cwd = append([]string(nil), f.Manifest[i].Cwd...)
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
