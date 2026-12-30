package dispatch

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/tinguo/goworker/ai-dispatch/task"
)

// MaxManifestTasks 单 feature 任务数上限：编排是给人审的，超限说明该再拆
// feature 了，也保证 DAG 投影与拓扑校验都是小图操作。
const MaxManifestTasks = 100

// ManifestTask 是清单里的一条任务声明。格式见 specs/012/contracts/feature-orchestration.md。
type ManifestTask struct {
	Key    string    `json:"key"`
	Title  string    `json:"title"`
	Prompt string    `json:"prompt,omitempty"`
	Worker string    `json:"worker,omitempty"`
	Kind   task.Kind `json:"kind,omitempty"`
	// Cwd 是该任务的授权工作目录列表；为空时继承 feature 的 Cwd 列表。
	// 第一个目录是 worker 会话的 primary cwd，其余目录仍必须落在 feature scope 内。
	Cwd       []string `json:"cwd,omitempty"`
	DependsOn []string `json:"depends_on,omitempty"`
	// Review 声明该任务流程是否包含 review 节点；nil 等价 true（归一化时省略，
	// 保持存量 manifest 指纹不变）。
	Review *bool `json:"review,omitempty"`
}

// ReviewEnabled 报告该任务流程是否包含 review 节点。
func (t ManifestTask) ReviewEnabled() bool { return t.Review == nil || *t.Review }

// PromptOrTitle returns the explicit prompt or falls back to the task title.
func (t ManifestTask) PromptOrTitle() string {
	if strings.TrimSpace(t.Prompt) != "" {
		return strings.TrimSpace(t.Prompt)
	}
	return strings.TrimSpace(t.Title)
}

// Manifest 是一次导入的权威输入：feature 标题 + feature 级 cwd 授权 scope + 任务清单。
type Manifest struct {
	Title  string `json:"title"`
	Source string `json:"source,omitempty"`
	// Cwd 是 feature 的授权工作目录 scope（绝对目录，多个目录保持主目录在首位）。
	// 每个 task 的 Cwd 不得超出这个 scope。
	Cwd   []string       `json:"cwd,omitempty"`
	Tasks []ManifestTask `json:"tasks"`
}

// ManifestOptions 控制校验时依赖的外部判定。
type ManifestOptions struct {
	// WorkerAllowed 校验 manifest 里显式声明的 worker 是否已配置；nil = 跳过。
	WorkerAllowed func(name string) bool
}

// ParseManifest 解析 manifest JSON。
func ParseManifest(data []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("manifest: parse: %w", err)
	}
	return m, nil
}

// normalizeManifest 归一化：去首尾空白、默认 kind、依赖去重排序。归一化后的
// 形态就是指纹与落盘依据 —— 同一内容不同空白必须得到同一指纹。
func normalizeManifest(m Manifest) Manifest {
	out := Manifest{
		Title:  strings.TrimSpace(m.Title),
		Source: strings.TrimSpace(m.Source),
		Cwd:    normalizeCwdList(m.Cwd),
		Tasks:  make([]ManifestTask, len(m.Tasks)),
	}
	for i, t := range m.Tasks {
		nt := ManifestTask{
			Key:    strings.TrimSpace(t.Key),
			Title:  strings.TrimSpace(t.Title),
			Prompt: strings.TrimSpace(t.Prompt),
			Worker: strings.TrimSpace(t.Worker),
			Kind:   task.Kind(strings.TrimSpace(string(t.Kind))),
			Cwd:    normalizeCwdList(t.Cwd),
		}
		if nt.Kind == "" {
			nt.Kind = task.KindCode
		}
		if t.Review != nil && !*t.Review {
			disabled := false
			nt.Review = &disabled
		}
		if len(t.DependsOn) > 0 {
			seen := make(map[string]bool, len(t.DependsOn))
			deps := make([]string, 0, len(t.DependsOn))
			for _, d := range t.DependsOn {
				d = strings.TrimSpace(d)
				if d == "" || seen[d] {
					continue
				}
				seen[d] = true
				deps = append(deps, d)
			}
			sort.Strings(deps)
			nt.DependsOn = deps
		}
		out.Tasks[i] = nt
	}
	return out
}

// normalizeCwdList 去空白、Lexical clean、去重并保序（首位是 primary cwd，不能排序）。
func normalizeCwdList(list []string) []string {
	if len(list) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(list))
	out := make([]string, 0, len(list))
	for _, raw := range list {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		cleaned := filepath.Clean(raw)
		if seen[cleaned] {
			continue
		}
		seen[cleaned] = true
		out = append(out, cleaned)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// cwdWithinRoot 报告 cleaned 路径是否等于 root 或在其子树下（纯 lexical）。
func cwdWithinRoot(path, root string) bool {
	if path == root {
		return true
	}
	prefix := root
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	return strings.HasPrefix(path, prefix)
}

// Fingerprint 对归一化 manifest 求 SHA-256，作为导入幂等键。
func Fingerprint(m Manifest) string {
	norm := normalizeManifest(m)
	data, _ := json.Marshal(norm)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ValidateManifest 先校验后落盘：返回归一化 manifest，失败整单拒绝并定位首个
// 错误（任务 key/索引 + 字段原因）。
func ValidateManifest(m Manifest, opts ManifestOptions) (Manifest, error) {
	n := normalizeManifest(m)
	if n.Title == "" {
		return Manifest{}, fmt.Errorf("manifest: title is required")
	}
	if len(n.Tasks) == 0 {
		return Manifest{}, fmt.Errorf("manifest: tasks is required")
	}
	if len(n.Tasks) > MaxManifestTasks {
		return Manifest{}, fmt.Errorf("manifest: too many tasks (%d > %d)", len(n.Tasks), MaxManifestTasks)
	}
	if len(n.Cwd) == 0 {
		return Manifest{}, fmt.Errorf("manifest: cwd is required")
	}
	for i, dir := range n.Cwd {
		if !filepath.IsAbs(dir) {
			return Manifest{}, fmt.Errorf("manifest: cwd[%d]: must be an absolute directory path, got %q", i, dir)
		}
	}

	seen := make(map[string]bool, len(n.Tasks))
	for i, t := range n.Tasks {
		if t.Key == "" {
			return Manifest{}, fmt.Errorf("manifest: tasks[%d]: key is required", i)
		}
		if seen[t.Key] {
			return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): duplicate key %q", i, t.Key, t.Key)
		}
		seen[t.Key] = true
		if t.Title == "" {
			return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): title is required", i, t.Key)
		}
		if !task.ValidKind(t.Kind) {
			return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): invalid kind %q (code|general)", i, t.Key, t.Kind)
		}
		for j, dir := range t.Cwd {
			if !filepath.IsAbs(dir) {
				return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): cwd[%d] must be an absolute directory path, got %q", i, t.Key, j, dir)
			}
			if !withinAnyCwd(dir, n.Cwd) {
				return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): cwd %q is outside feature cwd scope", i, t.Key, dir)
			}
		}
		for _, d := range t.DependsOn {
			if d == t.Key {
				return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): depends_on cannot include itself", i, t.Key)
			}
		}
		if opts.WorkerAllowed != nil && t.Worker != "" && !opts.WorkerAllowed(t.Worker) {
			return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): worker %q is not configured", i, t.Key, t.Worker)
		}
	}
	for i, t := range n.Tasks {
		for _, d := range t.DependsOn {
			if !seen[d] {
				return Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): depends_on references unknown task %q", i, t.Key, d)
			}
		}
	}
	if cycle := findCycle(n.Tasks); len(cycle) > 0 {
		return Manifest{}, fmt.Errorf("manifest: dependency cycle: %s", strings.Join(cycle, " -> "))
	}
	return n, nil
}

func withinAnyCwd(dir string, scope []string) bool {
	for _, root := range scope {
		if cwdWithinRoot(dir, root) {
			return true
		}
	}
	return false
}

func findCycle(tasks []ManifestTask) []string {
	byKey := make(map[string]ManifestTask, len(tasks))
	order := make([]string, 0, len(tasks))
	for _, t := range tasks {
		byKey[t.Key] = t
		order = append(order, t.Key)
	}
	const (
		unvisited = 0
		visiting  = 1
		done      = 2
	)
	state := make(map[string]int, len(tasks))
	var stack, cycle []string
	var dfs func(key string) bool
	dfs = func(key string) bool {
		state[key] = visiting
		stack = append(stack, key)
		for _, dep := range byKey[key].DependsOn {
			switch state[dep] {
			case unvisited:
				if dfs(dep) {
					return true
				}
			case visiting:
				start := 0
				for i, s := range stack {
					if s == dep {
						start = i
						break
					}
				}
				cycle = append(append([]string(nil), stack[start:]...), dep)
				return true
			}
		}
		stack = stack[:len(stack)-1]
		state[key] = done
		return false
	}
	for _, key := range order {
		if state[key] == unvisited && dfs(key) {
			return cycle
		}
	}
	return nil
}

var (
	mdHeadingRe = regexp.MustCompile(`^#\s+(.*)$`)
	mdTaskRe    = regexp.MustCompile(`^-\s+\[ \]\s+(T\d+)\b\s*(.*)$`)
	mdMarkerRe  = regexp.MustCompile(`^\[[A-Za-z0-9/_]+\]\s*`)
)

// ParseTasksMarkdown 从 spec-kit tasks.md 提取未完成复选框行为**无依赖草稿**。
// 依赖信息藏在人类正文里，机器猜依赖 = 编造调度约束：draft 的 depends_on 全空，
// 必须由预览/manifest 补齐；`- [x]` 已完成的历史行不提取。
func ParseTasksMarkdown(content string) Manifest {
	m := Manifest{}
	for _, raw := range strings.Split(content, "\n") {
		line := strings.TrimRight(raw, "\r")
		if m.Title == "" {
			if sm := mdHeadingRe.FindStringSubmatch(line); sm != nil {
				m.Title = strings.TrimSpace(sm[1])
				continue
			}
		}
		sm := mdTaskRe.FindStringSubmatch(line)
		if sm == nil {
			continue
		}
		title := sm[2]
		for {
			trimmed := mdMarkerRe.ReplaceAllString(title, "")
			if trimmed == title {
				break
			}
			title = trimmed
		}
		m.Tasks = append(m.Tasks, ManifestTask{
			Key:   sm[1],
			Title: strings.TrimSpace(title),
		})
	}
	return m
}
