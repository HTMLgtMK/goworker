package dispatcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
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
		ctx.Writer("用法:\n  /orchestration import <manifest.json|tasks.md> [--dry-run] [--confirm] [--request-key <key>]\n  /orchestration ls\n  /orchestration show <feature_id>\n  /orchestration workers\n  /orchestration finalize <feature_id> [--confirm]\n  /orchestration cascade <feature_id> <task_key> [--confirm]\n  /orchestration detach <feature_id> <task_key> <upstream_key> [--confirm]\n")
		return nil
	}
	switch args[0] {
	case "workers":
		if len(args) != 1 {
			ctx.Writer("用法: /orchestration workers\\n")
			return nil
		}
		return p.handleWorkers(ctx)
	case "import":
		return p.handleFeatureImport(ctx, args[1:])
	case "ls":
		return p.handleFeatureList(ctx, args[1:])
	case "show":
		return p.handleFeatureShow(ctx, args[1:])
	case "finalize":
		return p.handleFeatureFinalize(ctx, args[1:])
	case "cascade":
		return p.handleFeatureCascade(ctx, args[1:])
	case "detach":
		return p.handleFeatureDetach(ctx, args[1:])
	default:
		ctx.Writer("未知子命令；使用 /orchestration help 查看用法。\n")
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
			_, ok := p.cfg.Orchestration.Worker(name)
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
		return "", false, "", fmt.Errorf("用法: /orchestration import <manifest.json|tasks.md> [--dry-run] [--confirm] [--request-key <key>]")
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

func (p *DispatcherPlugin) featureTaskOwned(child task.Task) bool {
	if child.FeatureID == "" || child.Key == "" {
		return false
	}
	feature, ok := p.featureStore.Get(child.FeatureID)
	return ok && feature.Tasks[child.Key] == child.ID
}

func truncate(value string, maxRunes int) string {
	runes := []rune(value)
	if len(runes) <= maxRunes {
		return value
	}
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-1]) + "…"
}

func (p *DispatcherPlugin) handleFeatureList(ctx *model.Context, args []string) error {
	if len(args) != 0 {
		ctx.Writer("用法: /orchestration ls\n")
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
		ctx.Writer("用法: /orchestration show <feature_id>\n")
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

func (p *DispatcherPlugin) handleFeatureFinalize(ctx *model.Context, args []string) error {
	if len(args) < 1 || len(args) > 2 || (len(args) == 2 && args[1] != "--confirm") {
		ctx.Writer("用法: /orchestration finalize <feature_id> [--confirm]\n")
		return nil
	}
	feature, ok := p.featureStore.Get(args[0])
	if !ok {
		ctx.Writer(fmt.Sprintf("✘ Feature %s 不存在\n", args[0]))
		return nil
	}
	confirm := len(args) == 2
	tasks := p.tasksForFeature(feature)
	wasFinalized := feature.Finalize != nil
	if !featureTaskSetComplete(feature, tasks) {
		ctx.Writer("✘ feature task set 未完整恢复，不能收尾\n")
		return nil
	}
	if feature.Finalize == nil {
		if len(tasks) == 0 {
			ctx.Writer("✘ feature 没有任务，不能收尾\n")
			return nil
		}
		for _, child := range tasks {
			if !child.Status.Terminal() {
				ctx.Writer(fmt.Sprintf("收尾门未开启：任务 %s 仍处于 %s（需要全部到达终态）\n", child.Key, child.Status))
				return nil
			}
		}
		modules, aggregate, err := aggregateFeatureDiff(ctx.Ctx, tasks)
		if err != nil {
			ctx.Writer(fmt.Sprintf("✘ 聚合 diff 失败：%v\n", err))
			return nil
		}
		status := featureFinalizeStatus(tasks)
		ctx.Writer(fmt.Sprintf("收尾预览：%s · %s\n%s", feature.ID, status, formatFeatureDiff(modules, aggregate)))
		if !confirm {
			ctx.Writer("确认收尾请附加 --confirm。\n")
			return nil
		}
		feature.Finalize = &task.FeatureFinalize{
			Actor: ctx.Session.Username, Status: status, AggregateStat: aggregate, At: time.Now().UTC(),
		}
		if err := p.featureStore.Update(&feature); err != nil {
			ctx.Writer(fmt.Sprintf("✘ 保存收尾结果失败：%v\n", err))
			return nil
		}
	}
	if !confirm {
		ctx.Writer(fmt.Sprintf("Feature %s 已判定为 %s；待清理 %d 项。重试请附加 --confirm。\n",
			feature.ID, feature.Finalize.Status, len(feature.Finalize.PendingCleanup)))
		return nil
	}
	cleanupErr := p.retryFeatureCleanup(ctx.Ctx, &feature)
	cleanupStatus := "cleaned"
	if cleanupErr != nil {
		cleanupStatus = "pending"
	}
	attempt := "initial"
	if wasFinalized {
		attempt = "retry"
	}
	p.audit("feature_finalize", feature.ID, fmt.Sprintf("%s attempt=%s cleanup=%s pending=%d",
		feature.Finalize.Status, attempt, cleanupStatus, len(feature.Finalize.PendingCleanup)))
	if cleanupErr != nil {
		ctx.Writer(fmt.Sprintf("✘ 收尾已记录，cleanup 仍待重试：%v\n", cleanupErr))
		return nil
	}
	ctx.Writer(fmt.Sprintf("✔ Feature %s 收尾为 %s；cleanup=%t\n", feature.ID, feature.Finalize.Status, feature.Finalize.Cleaned))
	return nil
}

type featureDiffModule struct {
	Name     string `json:"name"`
	DiffStat string `json:"diff_stat"`
}

func featureTaskSetComplete(feature task.Feature, tasks []task.Task) bool {
	if feature.ImportState != "complete" || len(tasks) != len(feature.Keys) {
		return false
	}
	byID := make(map[string]task.Task, len(tasks))
	for _, child := range tasks {
		byID[child.ID] = child
	}
	for _, key := range feature.Keys {
		child, ok := byID[feature.Tasks[key]]
		if !ok || child.FeatureID != feature.ID || child.Key != key {
			return false
		}
	}
	return true
}

func featureFinalizeStatus(tasks []task.Task) string {
	for _, child := range tasks {
		if child.Status != task.StatusDone {
			return "closed_partial"
		}
	}
	return "done"
}

func aggregateFeatureDiff(ctx context.Context, tasks []task.Task) ([]featureDiffModule, string, error) {
	bases := make(map[string][]string)
	for _, child := range tasks {
		if child.Kind != task.KindCode || child.Repo == "" || child.BaseCommit == "" {
			continue
		}
		bases[child.Repo] = append(bases[child.Repo], child.BaseCommit)
	}
	repos := make([]string, 0, len(bases))
	for repo := range bases {
		repos = append(repos, repo)
	}
	sort.Strings(repos)
	modules := make([]featureDiffModule, 0, len(repos))
	stats := make([]string, 0, len(repos))
	for _, repo := range repos {
		base, err := earliestFeatureBase(ctx, repo, bases[repo])
		if err != nil {
			return nil, "", err
		}
		stat, err := dispatch.CollectDiffStat(ctx, repo, base)
		if err != nil {
			return nil, "", fmt.Errorf("diff %s from %s: %w", repo, base, err)
		}
		modules = append(modules, featureDiffModule{Name: filepath.Base(repo), DiffStat: stat})
		if stat != "" {
			stats = append(stats, stat)
		}
	}
	return modules, strings.Join(stats, "\n"), nil
}

func earliestFeatureBase(ctx context.Context, repo string, candidates []string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "-C", repo, "rev-list", "--reverse", "HEAD")
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("list commits in %s: %w", repo, err)
	}
	positions := make(map[string]int)
	for i, commit := range strings.Fields(string(out)) {
		positions[commit] = i
	}
	base := ""
	position := int(^uint(0) >> 1)
	for _, candidate := range candidates {
		if candidatePosition, ok := positions[candidate]; ok && candidatePosition < position {
			base, position = candidate, candidatePosition
		}
	}
	if base == "" {
		return "", fmt.Errorf("none of the feature base commits is reachable from HEAD in %s", repo)
	}
	return base, nil
}

func formatFeatureDiff(modules []featureDiffModule, aggregate string) string {
	if len(modules) == 0 {
		return "无代码任务，聚合 diff 为空。\n"
	}
	if aggregate == "" {
		return "聚合 diff：0 files changed\n"
	}
	return "聚合 diff：\n" + aggregate + "\n"
}

func (p *DispatcherPlugin) retryFeatureCleanup(ctx context.Context, feature *task.Feature) error {
	pending := make([]string, 0)
	var firstErr error
	for _, child := range p.tasksForFeature(*feature) {
		if child.Kind != task.KindCode || (child.Worktree == "" && child.Branch == "") {
			continue
		}
		if err := cleanupFeatureTask(ctx, child); err != nil {
			pending = append(pending, child.ID)
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", child.Key, err)
			}
		}
	}
	feature.Finalize.Cleaned = len(pending) == 0
	feature.Finalize.PendingCleanup = pending
	feature.Finalize.At = time.Now().UTC()
	if err := p.featureStore.Update(feature); err != nil {
		return fmt.Errorf("persist cleanup result: %w", err)
	}
	return firstErr
}

func cleanupFeatureTask(ctx context.Context, child task.Task) error {
	if child.Worktree != "" {
		if _, err := os.Stat(child.Worktree); err == nil {
			return dispatch.RemoveWorktree(ctx, child.Repo, child.Worktree, child.Branch, child.Branch != "")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if child.Branch == "" {
		return nil
	}
	ref := "refs/heads/" + child.Branch
	check := exec.CommandContext(ctx, "git", "-C", child.Repo, "show-ref", "--verify", "--quiet", ref)
	if err := check.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return nil
		}
		return fmt.Errorf("check branch %s: %w", child.Branch, err)
	}
	cmd := exec.CommandContext(ctx, "git", "-C", child.Repo, "branch", "-D", child.Branch)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("delete branch %s: %w: %s", child.Branch, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (p *DispatcherPlugin) handleFeatureCascade(ctx *model.Context, args []string) error {
	if len(args) < 2 || len(args) > 3 || (len(args) == 3 && args[2] != "--confirm") {
		ctx.Writer("用法: /orchestration cascade <feature_id> <task_key> [--confirm]\n")
		return nil
	}
	p.featureCascade(args[0], args[1], len(args) == 3, ctx.Writer)
	return nil
}

func (p *DispatcherPlugin) handleFeatureDetach(ctx *model.Context, args []string) error {
	if len(args) < 3 || len(args) > 4 || (len(args) == 4 && args[3] != "--confirm") {
		ctx.Writer("用法: /orchestration detach <feature_id> <task_key> <upstream_key> [--confirm]\n")
		return nil
	}
	p.featureDetach(args[0], args[1], args[2], len(args) == 4, ctx.Writer)
	return nil
}
