package dispatcher

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

var (
	featureListSchema     = json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)
	featureShowSchema     = json.RawMessage(`{"type":"object","properties":{"feature_id":{"type":"string","description":"Feature ID"}},"required":["feature_id"],"additionalProperties":false}`)
	featureWorkersSchema  = json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)
	featureManifestSchema = json.RawMessage(`{"type":"object","properties":{"title":{"type":"string"},"source":{"type":"string"},"cwd":{"type":"array","minItems":1,"items":{"type":"string"},"description":"Authorized workspace directory scope; absolute existing directories. Omit to use /tmp. Task cwd must stay inside this scope."},"tasks":{"type":"array","maxItems":100,"items":{"type":"object","properties":{"key":{"type":"string"},"title":{"type":"string"},"prompt":{"type":"string"},"worker":{"type":"string"},"kind":{"type":"string","enum":["code","general"]},"cwd":{"type":"array","minItems":1,"items":{"type":"string"},"description":"Task working directories, each inside feature cwd scope; first is the primary session cwd. Omit to inherit feature cwd."},"depends_on":{"type":"array","items":{"type":"string"}},"review":{"type":"boolean"}},"required":["key","title"],"additionalProperties":false}}},"required":["title","tasks"],"additionalProperties":false}`)
)

func (p *DispatcherPlugin) registerFeatureAgentTools(h *model.Hub) error {
	if h == nil || h.RegisterTool == nil {
		return fmt.Errorf("orchestration: tool registration is unavailable")
	}
	tools := []model.Tool{
		{
			Name:        "feature_list",
			Description: "List Features and their task rollups. This is read-only.",
			Schema:      featureListSchema,
			Handler:     p.agentFeatureList,
		},
		{
			Name:        "feature_show",
			Description: "Show a Feature and its owned child tasks. This is read-only.",
			Schema:      featureShowSchema,
			Handler:     p.agentFeatureShow,
		},
		{
			Name:        "feature_workers",
			Description: "List configured orchestration worker names and capacity. This is read-only.",
			Schema:      featureWorkersSchema,
			Handler:     p.agentFeatureWorkers,
		},
		{
			Name:        "feature_preview",
			Description: "Validate a Feature manifest and preview its dependency and worker plan without writing anything.",
			Schema:      json.RawMessage(`{"type":"object","properties":{"manifest":` + string(featureManifestSchema) + `},"required":["manifest"],"additionalProperties":false}`),
			Handler:     p.agentFeaturePreview,
		},
		{
			Name:        "feature_import",
			Description: "Import a validated Feature manifest to dispatch its tasks. Follows the session tool approval policy (Auto: automatic reviewer; Manual/Accept Edits: human confirmation as configured).",
			Schema:      json.RawMessage(`{"type":"object","properties":{"manifest":` + string(featureManifestSchema) + `,"request_key":{"type":"string","maxLength":128}},"required":["manifest"],"additionalProperties":false}`),
			// 不设 permission_policy=always_hitl：Auto 审批模式下安全引擎无法向人确认，
			// force_human_auto_denied 会把派发直接硬拒；常规 metadata 让 Auto 走 reviewer、
			// Manual 走人工确认卡片。
			Metadata: map[string]string{
				"risk_level":          "critical",
				"requires_permission": "true",
			},
			Handler: p.agentFeatureImport,
		},
	}
	for _, tool := range tools {
		if err := h.RegisterTool(tool); err != nil {
			return fmt.Errorf("orchestration: register tool %s: %w", tool.Name, err)
		}
	}
	return nil
}

type featureAgentSummary struct {
	ID     string                 `json:"id"`
	Title  string                 `json:"title"`
	Status string                 `json:"status"`
	Counts dispatch.FeatureCounts `json:"counts"`
}

func (p *DispatcherPlugin) agentFeatureList(_ *model.Context, params []byte) (any, error) {
	var request struct{}
	if err := decodeFeatureToolParams(params, &request); err != nil {
		return nil, fmt.Errorf("feature_list: %w", err)
	}
	features := p.featureStore.List()
	sort.SliceStable(features, func(i, j int) bool { return features[i].UpdatedAt.After(features[j].UpdatedAt) })
	out := make([]featureAgentSummary, 0, len(features))
	for _, feature := range features {
		counts := p.featureCounts(feature)
		out = append(out, featureAgentSummary{
			ID: feature.ID, Title: feature.Title, Status: dispatch.FeatureStatus(feature, counts), Counts: counts,
		})
	}
	return out, nil
}

type featureAgentShowRequest struct {
	FeatureID string `json:"feature_id"`
}

type featureAgentDetail struct {
	Feature task.Feature           `json:"feature"`
	Status  string                 `json:"status"`
	Counts  dispatch.FeatureCounts `json:"counts"`
	Tasks   []task.Task            `json:"tasks"`
}

func (p *DispatcherPlugin) agentFeatureShow(_ *model.Context, params []byte) (any, error) {
	var request featureAgentShowRequest
	if err := decodeFeatureToolParams(params, &request); err != nil {
		return nil, fmt.Errorf("feature_show: %w", err)
	}
	if request.FeatureID == "" {
		return nil, fmt.Errorf("feature_show: feature_id is required")
	}
	feature, ok := p.featureStore.Get(request.FeatureID)
	if !ok {
		return nil, fmt.Errorf("feature_show: Feature %q does not exist", request.FeatureID)
	}
	tasks := p.tasksForFeature(feature)
	counts := p.featureCounts(feature)
	return featureAgentDetail{
		Feature: feature, Status: dispatch.FeatureStatus(feature, counts), Counts: counts,
		Tasks: dispatch.DependencyOrder(tasks),
	}, nil
}

func (p *DispatcherPlugin) agentFeatureWorkers(_ *model.Context, params []byte) (any, error) {
	var request struct{}
	if err := decodeFeatureToolParams(params, &request); err != nil {
		return nil, fmt.Errorf("feature_workers: %w", err)
	}
	defaultWorker, _ := p.cfg.Orchestration.ResolveDefaultWorker()
	workers := make([]string, 0, len(p.cfg.Orchestration.Workers))
	for _, worker := range p.cfg.Orchestration.Workers {
		workers = append(workers, worker.Name)
	}
	return struct {
		MaxParallel   int      `json:"max_parallel"`
		DefaultWorker string   `json:"default_worker"`
		Workers       []string `json:"workers"`
	}{MaxParallel: orOne(p.cfg.Orchestration.MaxParallel), DefaultWorker: defaultWorker, Workers: workers}, nil
}

type featureManifestAgentRequest struct {
	Manifest dispatch.Manifest `json:"manifest"`
}

type featureImportAgentRequest struct {
	Manifest   dispatch.Manifest `json:"manifest"`
	RequestKey string            `json:"request_key,omitempty"`
}

type featureAgentPreview struct {
	Title           string            `json:"title"`
	TaskCount       int               `json:"task_count"`
	DependencyCount int               `json:"dependency_count"`
	ReadyCount      int               `json:"ready_count"`
	BlockedCount    int               `json:"blocked_count"`
	Fingerprint     string            `json:"fingerprint"`
	ResolvedWorkers map[string]string `json:"resolved_workers"`
}

func (p *DispatcherPlugin) agentFeaturePreview(_ *model.Context, params []byte) (any, error) {
	var request featureManifestAgentRequest
	if err := decodeFeatureToolParams(params, &request); err != nil {
		return nil, fmt.Errorf("feature_preview: %w", err)
	}
	manifest, err := p.validateAgentManifest(request.Manifest)
	if err != nil {
		return nil, fmt.Errorf("feature_preview: %w", err)
	}
	return previewAgentManifest(manifest), nil
}

func previewAgentManifest(manifest dispatch.Manifest) featureAgentPreview {
	dependencies, ready := 0, 0
	workers := make(map[string]string, len(manifest.Tasks))
	for _, definition := range manifest.Tasks {
		dependencies += len(definition.DependsOn)
		if len(definition.DependsOn) == 0 {
			ready++
		}
		workers[definition.Key] = definition.Worker
	}
	return featureAgentPreview{
		Title: manifest.Title, TaskCount: len(manifest.Tasks), DependencyCount: dependencies,
		ReadyCount: ready, BlockedCount: len(manifest.Tasks) - ready,
		Fingerprint: dispatch.Fingerprint(manifest), ResolvedWorkers: workers,
	}
}

func (p *DispatcherPlugin) agentFeatureImport(ctx *model.Context, params []byte) (any, error) {
	var request featureImportAgentRequest
	if err := decodeFeatureToolParams(params, &request); err != nil {
		return nil, fmt.Errorf("feature_import: %w", err)
	}
	manifest, err := p.validateAgentManifest(request.Manifest)
	if err != nil {
		return nil, fmt.Errorf("feature_import: %w", err)
	}
	requestKey := strings.TrimSpace(request.RequestKey)
	if len(requestKey) > 128 {
		return nil, fmt.Errorf("feature_import: request_key exceeds 128 bytes")
	}
	if requestKey == "" {
		requestKey = "agent-" + dispatch.Fingerprint(manifest)
	}
	actor := "agent"
	if ctx != nil && ctx.Session.Username != "" {
		actor = ctx.Session.Username
	}
	feature, created, err := p.importFeature(manifest, requestKey, actor)
	if err != nil {
		return nil, fmt.Errorf("feature_import: %w", err)
	}
	if created {
		p.audit("feature_create", feature.ID, feature.Fingerprint)
		p.requestFeatureTick()
	}
	return struct {
		ID          string `json:"id"`
		Title       string `json:"title"`
		Fingerprint string `json:"fingerprint"`
		Created     bool   `json:"created"`
	}{ID: feature.ID, Title: feature.Title, Fingerprint: feature.Fingerprint, Created: created}, nil
}

func (p *DispatcherPlugin) validateAgentManifest(manifest dispatch.Manifest) (dispatch.Manifest, error) {
	if manifest.Source == "" {
		manifest.Source = "agent"
	}
	manifest = defaultManifestCwd(manifest)
	validated, err := dispatch.ValidateManifest(manifest, dispatch.ManifestOptions{
		WorkerAllowed: func(name string) bool {
			_, ok := p.cfg.Orchestration.Worker(name)
			return ok
		},
	})
	if err != nil {
		return dispatch.Manifest{}, err
	}
	authorized, err := p.authorizeManifestCwd(validated)
	if err != nil {
		return dispatch.Manifest{}, err
	}
	return p.resolveManifestWorkers(authorized, func(string) {})
}

func decodeFeatureToolParams(data []byte, target any) error {
	if len(data) == 0 || len(data) > maxFeatureManifestBytes {
		return fmt.Errorf("parameters must be between 1 and %d bytes", maxFeatureManifestBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode parameters: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("decode parameters: multiple JSON values")
		}
		return fmt.Errorf("decode parameters: trailing data: %w", err)
	}
	return nil
}
