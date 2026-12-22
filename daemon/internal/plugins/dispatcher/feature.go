package dispatcher

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const maxFeatureManifestBytes = 1 << 20

func (p *DispatcherPlugin) handleFeature(ctx *model.Context) error {
	args := ctx.Args
	if len(args) == 0 || args[0] == "help" {
		ctx.Writer("用法:\n  /feature import <manifest.json|tasks.md> [--dry-run] [--confirm] [--request-key <key>]\n  /feature ls\n  /feature show <feature_id>\n  /feature cascade <feature_id> <task_key> [--confirm]\n  /feature detach <feature_id> <task_key> <upstream_key> [--confirm]\n")
		return nil
	}
	switch args[0] {
	case "import":
		return p.handleFeatureImport(ctx, args[1:])
	case "ls":
		return p.handleFeatureList(ctx, args[1:])
	case "show":
		return p.handleFeatureShow(ctx, args[1:])
	case "cascade":
		return p.handleFeatureCascade(ctx, args[1:])
	case "detach":
		return p.handleFeatureDetach(ctx, args[1:])
	default:
		ctx.Writer("未知子命令；使用 /feature help 查看用法。\n")
		return nil
	}
}

func (p *DispatcherPlugin) handleFeatureImport(ctx *model.Context, args []string) error {
	path, confirm, requestKey, err := parseFeatureImportArgs(args)
	if err != nil {
		ctx.Writer("✘ " + err.Error() + "\n")
		return nil
	}
	manifest, err := readFeatureManifest(path)
	if err != nil {
		ctx.Writer("✘ " + err.Error() + "\n")
		return nil
	}
	if manifest.Source == "" {
		manifest.Source = path
	}
	manifest, err = dispatch.ValidateManifest(manifest, dispatch.ManifestOptions{
		WorkerAllowed: func(name string) bool {
			_, ok := p.cfg.Dispatch.Worker(name)
			return ok
		},
	})
	if err != nil {
		ctx.Writer("✘ " + err.Error() + "\n")
		return nil
	}
	resolved, err := p.resolveManifestWorkers(manifest, ctx.Writer)
	if err != nil {
		ctx.Writer("✘ " + err.Error() + "\n")
		return nil
	}
	preview := featureImportPreview(resolved)
	if !confirm {
		ctx.Writer(preview)
		ctx.Writer("确认导入请再次执行并附加 --confirm。\n")
		return nil
	}
	if requestKey == "" {
		requestKey = "manifest-" + dispatch.Fingerprint(resolved)
	}
	feature, created, err := p.importFeature(resolved, requestKey, ctx.Session.Username)
	if err != nil {
		ctx.Writer("✘ " + err.Error() + "\n")
		return nil
	}
	if created {
		p.audit("feature_create", feature.ID, feature.Fingerprint)
		p.requestFeatureTick()
		ctx.Writer(fmt.Sprintf("✔ Feature %s 已创建（%d tasks）\n", feature.ID, len(feature.Tasks)))
	} else {
		ctx.Writer(fmt.Sprintf("ℹ Feature %s 已存在（幂等重试）\n", feature.ID))
	}
	return nil
}

func parseFeatureImportArgs(args []string) (path string, confirm bool, requestKey string, err error) {
	if len(args) == 0 {
		return "", false, "", fmt.Errorf("用法: /feature import <manifest.json|tasks.md> [--dry-run] [--confirm] [--request-key <key>]")
	}
	path = args[0]
	for i := 1; i < len(args); i++ {
		switch args[i] {
		case "--dry-run":
			confirm = false
		case "--confirm":
			confirm = true
		case "--request-key":
			if i+1 >= len(args) || strings.TrimSpace(args[i+1]) == "" {
				return "", false, "", fmt.Errorf("--request-key requires a value")
			}
			i++
			requestKey = strings.TrimSpace(args[i])
		default:
			return "", false, "", fmt.Errorf("unknown import option %q", args[i])
		}
	}
	return path, confirm, requestKey, nil
}

func readFeatureManifest(path string) (taskManifest dispatch.Manifest, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return dispatch.Manifest{}, fmt.Errorf("open manifest %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return dispatch.Manifest{}, fmt.Errorf("manifest %q is not a regular file", path)
	}
	if info.Size() > maxFeatureManifestBytes {
		return dispatch.Manifest{}, fmt.Errorf("manifest exceeds %d bytes", maxFeatureManifestBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return dispatch.Manifest{}, fmt.Errorf("read manifest %q: %w", path, err)
	}
	if strings.EqualFold(filepath.Ext(path), ".md") {
		return dispatch.ParseTasksMarkdown(string(data)), nil
	}
	manifest, err := dispatch.ParseManifest(data)
	if err != nil {
		return dispatch.Manifest{}, err
	}
	return manifest, nil
}

func (p *DispatcherPlugin) resolveManifestWorkers(m dispatch.Manifest, write func(string)) (dispatch.Manifest, error) {
	resolved := m
	resolved.Tasks = append([]dispatch.ManifestTask(nil), m.Tasks...)
	for i, definition := range resolved.Tasks {
		if definition.Worker != "" {
			continue
		}
		worker, ok := p.resolveWorker("", definition.PromptOrTitle(), write)
		if !ok {
			return dispatch.Manifest{}, fmt.Errorf("manifest: tasks[%d] (%s): cannot resolve a worker", i, definition.Key)
		}
		resolved.Tasks[i].Worker = worker
	}
	return resolved, nil
}

func featureImportPreview(m dispatch.Manifest) string {
	edges := 0
	ready := 0
	for _, definition := range m.Tasks {
		edges += len(definition.DependsOn)
		if len(definition.DependsOn) == 0 {
			ready++
		}
	}
	blocked := len(m.Tasks) - ready
	return fmt.Sprintf("Feature import 预览：%s\n%d tasks · %d dependencies（依赖边）\nready: %d · blocked: %d\n\n", m.Title, len(m.Tasks), edges, ready, blocked)
}

func (p *DispatcherPlugin) importFeature(m dispatch.Manifest, requestKey, actor string) (task.Feature, bool, error) {
	fingerprint := dispatch.Fingerprint(m)
	if existing, ok := p.featureStore.FindByRequestKey(requestKey); ok {
		if existing.Fingerprint != fingerprint {
			return task.Feature{}, false, errors.New("idempotency_conflict: request key was used with different manifest content")
		}
		if err := p.finishFeatureImport(&existing); err != nil {
			return task.Feature{}, false, err
		}
		return existing, false, nil
	}
	if existing, ok := p.featureStore.FindByFingerprint(fingerprint); ok {
		if err := p.finishFeatureImport(&existing); err != nil {
			return task.Feature{}, false, err
		}
		return existing, false, nil
	}

	cwd, err := os.Getwd()
	if err != nil {
		return task.Feature{}, false, fmt.Errorf("resolve feature workspace: %w", err)
	}
	now := time.Now().UTC()
	feature := task.Feature{
		ID:          task.NewFeatureID(),
		Title:       m.Title,
		Source:      m.Source,
		Fingerprint: fingerprint,
		RequestKey:  requestKey,
		CreatedBy:   actor,
		Tasks:       make(map[string]string, len(m.Tasks)),
		ImportState: "importing",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	for _, definition := range m.Tasks {
		id := featureTaskIDFor(feature.ID, definition.Key)
		feature.Keys = append(feature.Keys, definition.Key)
		feature.Tasks[definition.Key] = id
		feature.Manifest = append(feature.Manifest, task.FeatureTask{
			Key: definition.Key, Title: definition.Title, Prompt: definition.PromptOrTitle(),
			Worker: definition.Worker, Kind: definition.Kind, Repo: cwd,
			DependsOn: append([]string(nil), definition.DependsOn...),
		})
	}
	if err := p.featureStore.Add(&feature); err != nil {
		return task.Feature{}, false, fmt.Errorf("persist feature import intent: %w", err)
	}
	if err := p.finishFeatureImport(&feature); err != nil {
		return task.Feature{}, false, err
	}
	return feature, true, nil
}

func featureTaskIDFor(featureID, key string) string {
	sum := sha256.Sum256([]byte(featureID + "\x00" + key))
	return "task_" + hex.EncodeToString(sum[:8])
}

func (p *DispatcherPlugin) finishFeatureImport(feature *task.Feature) error {
	if feature.ImportState == "complete" {
		return nil
	}
	for _, definition := range feature.Manifest {
		id := feature.Tasks[definition.Key]
		if existing, ok := p.store.Get(id); ok {
			if existing.FeatureID != feature.ID || existing.Key != definition.Key {
				return fmt.Errorf("feature %s: task id %s conflicts with another record", feature.ID, id)
			}
			continue
		}
		tk := &task.Task{
			ID: id, Source: "feature", FeatureID: feature.ID, Key: definition.Key,
			DependsOn: append([]string(nil), definition.DependsOn...), Kind: definition.Kind,
			Prompt: definition.Prompt, Repo: definition.Repo, Worker: definition.Worker,
			Status: task.StatusQueued, CreatedAt: feature.CreatedAt, UpdatedAt: feature.CreatedAt,
		}
		if err := p.store.Add(tk); err != nil {
			return fmt.Errorf("feature %s: persist task %s: %w", feature.ID, definition.Key, err)
		}
	}
	featureTasks := p.tasksForFeature(*feature)
	blocked := dispatch.PlanTick(featureTasks, 0, len(featureTasks)).Blocked
	blockedByID := make(map[string]string, len(blocked))
	for _, item := range blocked {
		blockedByID[item.TaskID] = item.Reason
	}
	for i := range featureTasks {
		tk := featureTasks[i]
		if tk.BlockedReason == blockedByID[tk.ID] {
			continue
		}
		tk.BlockedReason = blockedByID[tk.ID]
		if err := p.store.Update(&tk); err != nil {
			return fmt.Errorf("feature %s: persist blocked state for %s: %w", feature.ID, tk.Key, err)
		}
	}
	feature.ImportState = "complete"
	feature.UpdatedAt = time.Now().UTC()
	if err := p.featureStore.Update(feature); err != nil {
		return fmt.Errorf("feature %s: complete import: %w", feature.ID, err)
	}
	return nil
}

func (p *DispatcherPlugin) resumeFeatureImports() {
	for _, feature := range p.featureStore.List() {
		if feature.ImportState != "complete" {
			if err := p.finishFeatureImport(&feature); err != nil {
				slog.Error("dispatcher: resume feature import", "feature", feature.ID, "error", err)
			}
		}
	}
}

func (p *DispatcherPlugin) tasksForFeature(feature task.Feature) []task.Task {
	out := make([]task.Task, 0, len(feature.Tasks))
	for _, key := range feature.Keys {
		id := feature.Tasks[key]
		if tk, ok := p.store.Get(id); ok {
			out = append(out, tk)
		}
	}
	return out
}

func (p *DispatcherPlugin) handleFeatureList(ctx *model.Context, args []string) error {
	if len(args) != 0 {
		ctx.Writer("用法: /feature ls\n")
		return nil
	}
	features := p.featureStore.List()
	sort.SliceStable(features, func(i, j int) bool { return features[i].UpdatedAt.After(features[j].UpdatedAt) })
	if len(features) == 0 {
		ctx.Writer("(no features)\n")
		return nil
	}
	for _, feature := range features {
		counts := dispatch.Rollup(p.tasksForFeature(feature))
		status := dispatch.FeatureStatus(feature, counts)
		ctx.Writer(fmt.Sprintf("%s  %-28s  %s  %d/%d done · %d review · %d running · %d pending\n",
			feature.ID, truncate(feature.Title, 28), status, counts.Done, counts.Total, counts.Review, counts.Running, counts.Pending))
	}
	return nil
}

func (p *DispatcherPlugin) handleFeatureShow(ctx *model.Context, args []string) error {
	if len(args) != 1 {
		ctx.Writer("用法: /feature show <feature_id>\n")
		return nil
	}
	feature, ok := p.featureStore.Get(args[0])
	if !ok {
		ctx.Writer(fmt.Sprintf("✘ Feature %s 不存在\n", args[0]))
		return nil
	}
	counts := dispatch.Rollup(p.tasksForFeature(feature))
	ctx.Writer(fmt.Sprintf("%s · %s · %s (%d/%d done, %d review, %d running, %d pending)\n",
		feature.ID, feature.Title, dispatch.FeatureStatus(feature, counts), counts.Done, counts.Total, counts.Review, counts.Running, counts.Pending))
	for _, tk := range dispatch.DependencyOrder(p.tasksForFeature(feature)) {
		deps := "-"
		if len(tk.DependsOn) > 0 {
			deps = strings.Join(tk.DependsOn, ",")
		}
		ctx.Writer(fmt.Sprintf("%s %-24s %-16s worker=%s deps=%s", tk.Key, truncate(tk.Prompt, 24), tk.Status, tk.Worker, deps))
		if tk.BlockedReason != "" {
			ctx.Writer(" blocked=" + tk.BlockedReason)
		}
		ctx.Writer("\n")
	}
	if feature.ImportState != "complete" {
		ctx.Writer("⚠ import recovery pending\n")
	}
	return nil
}

func (p *DispatcherPlugin) handleFeatureCascade(ctx *model.Context, args []string) error {
	if len(args) < 2 || len(args) > 3 || (len(args) == 3 && args[2] != "--confirm") {
		ctx.Writer("用法: /feature cascade <feature_id> <task_key> [--confirm]\n")
		return nil
	}
	p.featureCascade(args[0], args[1], len(args) == 3, ctx.Writer)
	return nil
}

func (p *DispatcherPlugin) handleFeatureDetach(ctx *model.Context, args []string) error {
	if len(args) < 3 || len(args) > 4 || (len(args) == 4 && args[3] != "--confirm") {
		ctx.Writer("用法: /feature detach <feature_id> <task_key> <upstream_key> [--confirm]\n")
		return nil
	}
	p.featureDetach(args[0], args[1], args[2], len(args) == 4, ctx.Writer)
	return nil
}
