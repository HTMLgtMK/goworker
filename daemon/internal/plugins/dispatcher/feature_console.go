package dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

type featureListDTO struct {
	ID        string                 `json:"id"`
	Title     string                 `json:"title"`
	Status    string                 `json:"status"`
	Counts    dispatch.FeatureCounts `json:"counts"`
	UpdatedAt string                 `json:"updated_at"`
}

type featureListUpdate struct {
	SessionUpdate string           `json:"sessionUpdate"`
	Version       int              `json:"version"`
	Features      []featureListDTO `json:"features"`
}

type interactionSummaryDTO struct {
	ID      string                 `json:"id"`
	Type    task.InteractionType   `json:"type"`
	Status  task.InteractionStatus `json:"status"`
	Payload json.RawMessage        `json:"payload,omitempty"`
}

type featureTaskDTO struct {
	Key                 string                  `json:"key"`
	TaskID              string                  `json:"task_id"`
	Title               string                  `json:"title"`
	Status              task.Status             `json:"status"`
	Worker              string                  `json:"worker"`
	Kind                task.Kind               `json:"kind"`
	Cwd                 []string                `json:"cwd,omitempty"`
	DependsOn           []string                `json:"depends_on"`
	Commits             []string                `json:"commits"`
	DiffStat            string                  `json:"diff_stat"`
	BlockedReason       string                  `json:"blocked_reason"`
	CurrentExecutionID  string                  `json:"current_execution_id,omitempty"`
	PendingInteractions []interactionSummaryDTO `json:"pending_interactions,omitempty"`
	AllowedActions      []string                `json:"allowed_actions"`
}

type orchestrationActionRequest struct {
	FeatureID   string `json:"feature_id"`
	Action      string `json:"action"`
	TaskKey     string `json:"task_key,omitempty"`
	UpstreamKey string `json:"upstream_key,omitempty"`
	RequestID   string `json:"request_id,omitempty"`
}

type featureFinalizeDTO struct {
	Ready          bool     `json:"ready"`
	Status         string   `json:"status"`
	AggregateStat  string   `json:"aggregate_stat,omitempty"`
	Cleaned        bool     `json:"cleaned,omitempty"`
	PendingCleanup []string `json:"pending_cleanup,omitempty"`
}

type featureConsoleDTO struct {
	ID             string                 `json:"id"`
	Title          string                 `json:"title"`
	Source         string                 `json:"source,omitempty"`
	Cwd            []string               `json:"cwd,omitempty"`
	Status         string                 `json:"status"`
	Counts         dispatch.FeatureCounts `json:"counts"`
	Tasks          []featureTaskDTO       `json:"tasks"`
	DAG            [][2]string            `json:"dag"`
	AllowedActions []string               `json:"allowed_actions"`
	Finalize       featureFinalizeDTO     `json:"finalize"`
}

type featureConsoleUpdate struct {
	SessionUpdate string            `json:"sessionUpdate"`
	Version       int               `json:"version"`
	Feature       featureConsoleDTO `json:"feature"`
}

type featureDiffUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	Version       int    `json:"version"`
	State         string `json:"state"`
	Modules       []any  `json:"modules"`
	Reason        string `json:"reason,omitempty"`
}

func (h *acpIngress) consoleFeatures(sessionID, args string, rep dispatch.Reporter) (string, error) {
	if args != "" {
		return "", statusError("usage: --console/features")
	}
	features := h.plugin.featureStore.List()
	sort.SliceStable(features, func(i, j int) bool {
		return featureUpdatedAt(features[i], h.plugin.tasksForFeature(features[i])).After(
			featureUpdatedAt(features[j], h.plugin.tasksForFeature(features[j])))
	})
	result := featureListUpdate{SessionUpdate: "goworker_feature_list", Version: 1, Features: make([]featureListDTO, 0, len(features))}
	for _, feature := range features {
		tasks := h.plugin.tasksForFeature(feature)
		counts := dispatch.Rollup(tasks, h.plugin.interactionsForFeature(feature))
		result.Features = append(result.Features, featureListDTO{
			ID: feature.ID, Title: feature.Title, Status: dispatch.FeatureStatus(feature, counts),
			Counts: counts, UpdatedAt: formatConsoleTime(featureUpdatedAt(feature, tasks)),
		})
	}
	return h.writeFeatureConsoleUpdate(sessionID, rep, result)
}

func (h *acpIngress) consoleFeature(sessionID, args string, rep dispatch.Reporter) (string, error) {
	parts := strings.Fields(args)
	if len(parts) != 1 {
		return "", statusError("usage: --console/feature <feature_id>")
	}
	feature, ok := h.plugin.featureStore.Get(parts[0])
	if !ok {
		return "", statusError(fmt.Sprintf("feature %q not found", parts[0]))
	}
	tasks := dispatch.DependencyOrder(h.plugin.tasksForFeature(feature))
	counts := dispatch.Rollup(tasks, h.plugin.interactionsForFeature(feature))
	titles := make(map[string]string, len(feature.Manifest))
	for _, definition := range feature.Manifest {
		titles[definition.Key] = definition.Title
	}
	result := featureConsoleDTO{
		ID: feature.ID, Title: feature.Title, Source: feature.Source, Cwd: append([]string(nil), feature.Cwd...),
		Status: dispatch.FeatureStatus(feature, counts), Counts: counts,
		Tasks: make([]featureTaskDTO, 0, len(tasks)), DAG: make([][2]string, 0),
		AllowedActions: h.featureActions(sessionID, feature, tasks), Finalize: featureFinalizeProjection(feature, tasks),
	}
	for _, tk := range tasks {
		var pending []interactionSummaryDTO
		for _, item := range h.plugin.interactionsM.PendingByTask(tk.ID) {
			pending = append(pending, interactionSummaryDTO{ID: item.ID, Type: item.Type, Status: item.Status, Payload: item.Payload})
		}
		result.Tasks = append(result.Tasks, featureTaskDTO{
			Key: tk.Key, TaskID: tk.ID, Title: titles[tk.Key], Status: tk.Status,
			Worker: tk.Worker, Kind: tk.Kind, Cwd: append([]string(nil), tk.Cwd...),
			DependsOn: append([]string{}, tk.DependsOn...),
			Commits:   append([]string{}, tk.Commits...), DiffStat: tk.DiffStat, BlockedReason: tk.BlockedReason,
			CurrentExecutionID: tk.CurrentExecutionID, PendingInteractions: pending,
			AllowedActions: h.featureTaskActions(sessionID, feature, tk, tasks),
		})
		for _, dependency := range tk.DependsOn {
			result.DAG = append(result.DAG, [2]string{dependency, tk.Key})
		}
	}
	return h.writeFeatureConsoleUpdate(sessionID, rep, featureConsoleUpdate{
		SessionUpdate: "goworker_feature_console", Version: 1, Feature: result,
	})
}

func (h *acpIngress) consoleFeatureDiff(sessionID, args string, rep dispatch.Reporter) (string, error) {
	parts := strings.Fields(args)
	if len(parts) != 1 {
		return "", statusError("usage: --console/feature-diff <feature_id>")
	}
	feature, ok := h.plugin.featureStore.Get(parts[0])
	if !ok {
		return "", statusError(fmt.Sprintf("feature %q not found", parts[0]))
	}
	featureTasks := h.plugin.tasksForFeature(feature)
	if !featureTaskSetComplete(feature, featureTasks) {
		return "", statusError("feature task set is incomplete")
	}
	for _, tk := range featureTasks {
		if !tk.Status.Terminal() {
			return h.writeFeatureConsoleUpdate(sessionID, rep, featureDiffUpdate{
				SessionUpdate: "goworker_feature_diff", Version: 1, State: "pending", Modules: []any{}, Reason: "feature has active tasks",
			})
		}
	}
	if feature.Finalize != nil {
		modules := []any{}
		if feature.Finalize.AggregateStat != "" {
			modules = append(modules, featureDiffModule{Name: "aggregate", DiffStat: feature.Finalize.AggregateStat})
		}
		return h.writeFeatureConsoleUpdate(sessionID, rep, featureDiffUpdate{
			SessionUpdate: "goworker_feature_diff", Version: 1, State: "ready", Modules: modules,
		})
	}
	modules, _, err := aggregateFeatureDiff(context.Background(), featureTasks)
	if err != nil {
		return "", statusError(fmt.Sprintf("aggregate feature diff: %v", err))
	}
	result := make([]any, 0, len(modules))
	for _, module := range modules {
		result = append(result, module)
	}
	return h.writeFeatureConsoleUpdate(sessionID, rep, featureDiffUpdate{
		SessionUpdate: "goworker_feature_diff", Version: 1, State: "ready", Modules: result,
	})
}

func (h *acpIngress) featureActions(sessionID string, feature task.Feature, tasks []task.Task) []string {
	if h.role(sessionID) != "operator" || !featureTaskSetComplete(feature, tasks) {
		return []string{}
	}
	for _, child := range tasks {
		if !child.Status.Terminal() {
			return []string{}
		}
	}
	return []string{"finalize"}
}

func (h *acpIngress) featureTaskActions(sessionID string, feature task.Feature, child task.Task, tasks []task.Task) []string {
	if h.role(sessionID) != "operator" || child.FeatureID != feature.ID || feature.Tasks[child.Key] != child.ID {
		return []string{}
	}
	actions := make([]string, 0, 4)
	if _, pending := h.plugin.pendingReview(child.ID); pending {
		actions = append(actions, "resolve", "reject")
	}
	if !child.Status.Terminal() {
		actions = append(actions, "cancel")
	}
	if child.Status == task.StatusFailed || child.Status == task.StatusCancelled {
		if len(dispatch.CascadeClosure(tasks, child.Key)) > 0 {
			actions = append(actions, "cascade")
		}
	}
	if child.Status == task.StatusQueued && len(child.DependsOn) > 0 {
		actions = append(actions, "detach")
	}
	return actions
}

func (h *acpIngress) orchestrationAction(ctx context.Context, sessionID, payload string, rep dispatch.Reporter) (string, error) {
	if h.role(sessionID) != "operator" {
		return "", statusError("operator role required")
	}
	var request orchestrationActionRequest
	if err := json.Unmarshal([]byte(payload), &request); err != nil {
		return "", statusError("invalid orchestration action JSON")
	}
	if strings.TrimSpace(request.FeatureID) == "" {
		return "", statusError("feature_id is required")
	}
	feature, ok := h.plugin.featureStore.Get(request.FeatureID)
	if !ok {
		return "", statusError(fmt.Sprintf("feature %q not found", request.FeatureID))
	}
	tasks := h.plugin.tasksForFeature(feature)
	write := func(message string) { rep.MessageChunk(sessionID, message) }
	if request.Action == "finalize" {
		if !isAllowedAction(h.featureActions(sessionID, feature, tasks), request.Action) {
			return "", statusError("finalize is not allowed for this feature")
		}
		result := h.plugin.finalizeFeature(ctx, "ACP operator", feature.ID, true)
		formatFeatureFinalize(result, write)
		if !result.OK || !result.Recorded {
			return "", statusError(fmt.Sprintf("finalize failed: %s", result.Error))
		}
		return protocol.StopEndTurn, nil
	}

	taskID, ok := feature.Tasks[request.TaskKey]
	if request.TaskKey == "" || !ok {
		return "", statusError("task_key must identify a task in feature_id")
	}
	child, ok := h.plugin.store.Get(taskID)
	if !ok || child.FeatureID != feature.ID || child.Key != request.TaskKey {
		return "", statusError("task ownership does not match feature snapshot")
	}
	if !isAllowedAction(h.featureTaskActions(sessionID, feature, child, tasks), request.Action) {
		return "", statusError(fmt.Sprintf("action %q is not allowed for feature task %q", request.Action, request.TaskKey))
	}

	switch request.Action {
	case "resolve":
		h.plugin.doResolve(ctx, child.ID, request.RequestID, write)
	case "reject":
		h.plugin.doReject(ctx, child.ID, request.RequestID, write)
	case "cancel":
		h.plugin.doCancel(ctx, child.ID, write)
	case "cascade":
		result := h.plugin.cascadeFeature(feature.ID, child.Key, true)
		formatCascadeResult(result, write)
		if !result.OK || !result.Applied {
			return "", statusError(fmt.Sprintf("cascade failed: %s", result.Error))
		}
	case "detach":
		if request.UpstreamKey == "" {
			return "", statusError("upstream_key is required for detach")
		}
		result := h.plugin.detachFeature(feature.ID, child.Key, request.UpstreamKey, true)
		formatDetachResult(result, write)
		if !result.OK || !result.Applied {
			return "", statusError(fmt.Sprintf("detach failed: %s", result.Error))
		}
	default:
		return "", statusError(fmt.Sprintf("unsupported orchestration action %q", request.Action))
	}
	return protocol.StopEndTurn, nil
}

func isAllowedAction(actions []string, action string) bool {
	for _, candidate := range actions {
		if candidate == action {
			return true
		}
	}
	return false
}

func featureFinalizeProjection(feature task.Feature, tasks []task.Task) featureFinalizeDTO {
	if feature.Finalize != nil {
		return featureFinalizeDTO{
			Ready: true, Status: string(feature.Finalize.Status), AggregateStat: feature.Finalize.AggregateStat,
			Cleaned: feature.Finalize.Cleaned, PendingCleanup: append([]string(nil), feature.Finalize.PendingCleanup...),
		}
	}
	ready := featureTaskSetComplete(feature, tasks)
	for _, tk := range tasks {
		if !tk.Status.Terminal() {
			ready = false
			break
		}
	}
	return featureFinalizeDTO{Ready: ready, Status: "pending"}
}

func featureUpdatedAt(feature task.Feature, tasks []task.Task) time.Time {
	updated := feature.UpdatedAt
	for _, tk := range tasks {
		if tk.UpdatedAt.After(updated) {
			updated = tk.UpdatedAt
		}
	}
	return updated
}

func (h *acpIngress) writeFeatureConsoleUpdate(sessionID string, rep dispatch.Reporter, update any) (string, error) {
	data, err := json.Marshal(update)
	if err != nil {
		return "", statusError(fmt.Sprintf("encode feature console: %v", err))
	}
	rep.Update(sessionID, protocol.SessionUpdateBody{Raw: data})
	return protocol.StopEndTurn, nil
}
