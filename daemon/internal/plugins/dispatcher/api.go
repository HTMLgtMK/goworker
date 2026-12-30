package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const maxAPIBodyBytes = 1 << 20

// apiHandler 暴露 Feature / Task / Execution / Interaction 的 REST + SSE 接口。
// 这是已确定的目标协议形态；第一阶段 ACP 等价接口（console catalog/action）并行可用。
func (p *DispatcherPlugin) apiHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/features/import", p.apiFeatureImport)
	mux.HandleFunc("GET /api/features", p.apiFeatureList)
	mux.HandleFunc("GET /api/features/{featureId}", p.apiFeatureGet)
	mux.HandleFunc("POST /api/features/{featureId}/finalize", p.apiFeatureFinalize)
	mux.HandleFunc("POST /api/features/{featureId}/tasks/{taskKey}/cascade", p.apiFeatureCascade)
	mux.HandleFunc("POST /api/features/{featureId}/tasks/{taskKey}/detach", p.apiFeatureDetach)
	mux.HandleFunc("POST /api/tasks", p.apiTaskCreate)
	mux.HandleFunc("GET /api/tasks", p.apiTaskList)
	mux.HandleFunc("GET /api/tasks/{taskId}", p.apiTaskGet)
	mux.HandleFunc("POST /api/tasks/{taskId}/cancel", p.apiTaskCancel)
	mux.HandleFunc("GET /api/tasks/{taskId}/executions", p.apiTaskExecutions)
	mux.HandleFunc("GET /api/executions/{executionId}", p.apiExecutionGet)
	mux.HandleFunc("POST /api/executions/{executionId}/retry", p.apiExecutionRetry)
	mux.HandleFunc("GET /api/tasks/{taskId}/interactions", p.apiTaskInteractions)
	mux.HandleFunc("GET /api/interactions/{interactionId}", p.apiInteractionGet)
	mux.HandleFunc("POST /api/interactions/{interactionId}/resolve", func(w http.ResponseWriter, r *http.Request) {
		p.apiInteractionSettle(w, r, task.InteractionResolved)
	})
	mux.HandleFunc("POST /api/interactions/{interactionId}/reject", func(w http.ResponseWriter, r *http.Request) {
		p.apiInteractionSettle(w, r, task.InteractionRejected)
	})
	mux.HandleFunc("GET /api/events", p.apiEvents)
	return mux
}

func writeAPIJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeAPIError(w http.ResponseWriter, status int, message string) {
	writeAPIJSON(w, status, map[string]any{"error": message})
}

func decodeAPIJSON(r *http.Request, target any) error {
	if r.Body == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxAPIBodyBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxAPIBodyBytes {
		return fmt.Errorf("request body exceeds %d bytes", maxAPIBodyBytes)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode request: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("decode request: multiple JSON values")
		}
		return fmt.Errorf("decode request: trailing data: %w", err)
	}
	return nil
}

type apiPendingInteraction struct {
	ID      string                 `json:"id"`
	Type    task.InteractionType   `json:"type"`
	Status  task.InteractionStatus `json:"status"`
	Payload json.RawMessage        `json:"payload,omitempty"`
}

type apiTaskDTO struct {
	ID                  string                  `json:"id"`
	FeatureID           string                  `json:"featureId,omitempty"`
	TaskKey             string                  `json:"taskKey,omitempty"`
	Title               string                  `json:"title,omitempty"`
	Prompt              string                  `json:"prompt"`
	Kind                task.Kind               `json:"kind"`
	Worker              string                  `json:"worker"`
	Status              task.Status             `json:"status"`
	CurrentExecutionID  string                  `json:"currentExecutionId,omitempty"`
	DisplayStatus       string                  `json:"displayStatus"`
	PendingInteractions []apiPendingInteraction `json:"pendingInteractions"`
	DependsOn           []string                `json:"dependsOn,omitempty"`
	BlockedReason       string                  `json:"blockedReason,omitempty"`
	DiffStat            string                  `json:"diffStat,omitempty"`
	Commits             []string                `json:"commits,omitempty"`
	Repo                string                  `json:"repo,omitempty"`
	Worktree            string                  `json:"worktree,omitempty"`
	Branch              string                  `json:"branch,omitempty"`
	Error               string                  `json:"error,omitempty"`
	ErrorCode           string                  `json:"errorCode,omitempty"`
	CreatedAt           time.Time               `json:"createdAt"`
	UpdatedAt           time.Time               `json:"updatedAt"`
	CompletedAt         *time.Time              `json:"completedAt,omitempty"`
}

func (p *DispatcherPlugin) taskDTO(t task.Task) apiTaskDTO {
	pending := p.interactionsM.PendingByTask(t.ID)
	refs := make([]apiPendingInteraction, 0, len(pending))
	for _, item := range pending {
		refs = append(refs, apiPendingInteraction{ID: item.ID, Type: item.Type, Status: item.Status, Payload: item.Payload})
	}
	var execPtr *task.Execution
	if t.CurrentExecutionID != "" {
		if exec, ok := p.orch.Executions().Get(t.CurrentExecutionID); ok {
			execPtr = &exec
		}
	}
	dto := apiTaskDTO{
		ID: t.ID, FeatureID: t.FeatureID, TaskKey: t.Key, Prompt: t.Prompt, Kind: t.Kind, Worker: t.Worker,
		Status: t.Status, CurrentExecutionID: t.CurrentExecutionID,
		DisplayStatus:       task.DisplayStatus(t, execPtr, pending),
		PendingInteractions: refs,
		DependsOn:           append([]string(nil), t.DependsOn...),
		BlockedReason:       t.BlockedReason, DiffStat: t.DiffStat,
		Commits: append([]string(nil), t.Commits...),
		Repo:    t.Repo, Worktree: t.Worktree, Branch: t.Branch,
		Error: t.Error, ErrorCode: t.ErrorCode,
		CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt,
	}
	if !t.CompletedAt.IsZero() {
		completed := t.CompletedAt
		dto.CompletedAt = &completed
	}
	return dto
}

type apiFeatureTaskDTO struct {
	Key                 string                  `json:"key"`
	TaskID              string                  `json:"task_id"`
	Title               string                  `json:"title"`
	Status              task.Status             `json:"status"`
	DisplayStatus       string                  `json:"display_status"`
	Worker              string                  `json:"worker"`
	Kind                task.Kind               `json:"kind"`
	DependsOn           []string                `json:"depends_on"`
	Review              bool                    `json:"review"`
	Commits             []string                `json:"commits"`
	DiffStat            string                  `json:"diff_stat"`
	BlockedReason       string                  `json:"blocked_reason"`
	CurrentExecutionID  string                  `json:"current_execution_id,omitempty"`
	PendingInteractions []apiPendingInteraction `json:"pending_interactions"`
}

type apiFeatureDTO struct {
	ID          string                 `json:"id"`
	Title       string                 `json:"title"`
	Source      string                 `json:"source,omitempty"`
	Fingerprint string                 `json:"fingerprint"`
	Status      string                 `json:"status"`
	Counts      dispatch.FeatureCounts `json:"counts"`
	ImportState string                 `json:"import_state"`
	Tasks       []apiFeatureTaskDTO    `json:"tasks"`
	DAG         [][2]string            `json:"dag"`
	Finalize    *task.FeatureFinalize  `json:"finalize,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	UpdatedAt   time.Time              `json:"updated_at"`
}

func (p *DispatcherPlugin) featureDTO(feature task.Feature) apiFeatureDTO {
	tasks := dispatch.DependencyOrder(p.tasksForFeature(feature))
	counts := p.featureCounts(feature)
	defs := make(map[string]task.FeatureTask, len(feature.Manifest))
	for _, def := range feature.Manifest {
		defs[def.Key] = def
	}
	dto := apiFeatureDTO{
		ID: feature.ID, Title: feature.Title, Source: feature.Source, Fingerprint: feature.Fingerprint,
		Status: dispatch.FeatureStatus(feature, counts), Counts: counts,
		ImportState: feature.ImportState, Finalize: feature.Finalize,
		CreatedAt: feature.CreatedAt, UpdatedAt: feature.UpdatedAt,
		Tasks: make([]apiFeatureTaskDTO, 0, len(tasks)), DAG: make([][2]string, 0),
	}
	for _, tk := range tasks {
		title := defs[tk.Key].Title
		review := true
		if def, ok := defs[tk.Key]; ok {
			review = def.ReviewEnabled()
		}
		pending := p.interactionsM.PendingByTask(tk.ID)
		refs := make([]apiPendingInteraction, 0, len(pending))
		for _, item := range pending {
			refs = append(refs, apiPendingInteraction{ID: item.ID, Type: item.Type, Status: item.Status, Payload: item.Payload})
		}
		var execPtr *task.Execution
		if tk.CurrentExecutionID != "" {
			if exec, ok := p.orch.Executions().Get(tk.CurrentExecutionID); ok {
				execPtr = &exec
			}
		}
		dto.Tasks = append(dto.Tasks, apiFeatureTaskDTO{
			Key: tk.Key, TaskID: tk.ID, Title: title, Status: tk.Status,
			DisplayStatus: task.DisplayStatus(tk, execPtr, pending), Worker: tk.Worker, Kind: tk.Kind,
			DependsOn: append([]string{}, tk.DependsOn...), Review: review,
			Commits: append([]string{}, tk.Commits...), DiffStat: tk.DiffStat, BlockedReason: tk.BlockedReason,
			CurrentExecutionID: tk.CurrentExecutionID, PendingInteractions: refs,
		})
		for _, dep := range tk.DependsOn {
			dto.DAG = append(dto.DAG, [2]string{dep, tk.Key})
		}
	}
	return dto
}

type apiFeatureImportRequest struct {
	Manifest   dispatch.Manifest `json:"manifest"`
	RequestKey string            `json:"request_key,omitempty"`
	DryRun     bool              `json:"dry_run,omitempty"`
}

func (p *DispatcherPlugin) apiFeatureImport(w http.ResponseWriter, r *http.Request) {
	var req apiFeatureImportRequest
	if err := decodeAPIJSON(r, &req); err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	manifest := req.Manifest
	if manifest.Source == "" {
		manifest.Source = "rest"
	}
	manifest = defaultManifestCwd(manifest)
	validated, err := dispatch.ValidateManifest(manifest, dispatch.ManifestOptions{
		WorkerAllowed: func(name string) bool {
			_, ok := p.cfg.Orchestration.Worker(name)
			return ok
		},
	})
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	validated, err = p.authorizeManifestCwd(validated)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	resolved, err := p.resolveManifestWorkers(validated, func(string) {})
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.DryRun {
		dependencies, ready := 0, 0
		for _, definition := range resolved.Tasks {
			dependencies += len(definition.DependsOn)
			if len(definition.DependsOn) == 0 {
				ready++
			}
		}
		writeAPIJSON(w, http.StatusOK, map[string]any{
			"title": resolved.Title, "task_count": len(resolved.Tasks), "dependency_count": dependencies,
			"ready_count": ready, "blocked_count": len(resolved.Tasks) - ready,
			"fingerprint": dispatch.Fingerprint(resolved),
		})
		return
	}
	requestKey := strings.TrimSpace(req.RequestKey)
	if requestKey == "" {
		requestKey = "manifest-" + dispatch.Fingerprint(resolved)
	}
	feature, created, err := p.importFeature(resolved, requestKey, "rest")
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "idempotency_conflict") {
			status = http.StatusConflict
		}
		writeAPIError(w, status, err.Error())
		return
	}
	if created {
		p.audit("feature_create", feature.ID, feature.Fingerprint)
		p.requestFeatureTick()
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeAPIJSON(w, status, map[string]any{"created": created, "feature": p.featureDTO(feature)})
}

func (p *DispatcherPlugin) apiFeatureList(w http.ResponseWriter, _ *http.Request) {
	features := p.featureStore.List()
	sort.SliceStable(features, func(i, j int) bool { return features[i].UpdatedAt.After(features[j].UpdatedAt) })
	out := make([]apiFeatureDTO, 0, len(features))
	for _, feature := range features {
		out = append(out, p.featureDTO(feature))
	}
	writeAPIJSON(w, http.StatusOK, out)
}

func (p *DispatcherPlugin) apiFeatureGet(w http.ResponseWriter, r *http.Request) {
	feature, ok := p.featureStore.Get(r.PathValue("featureId"))
	if !ok {
		writeAPIError(w, http.StatusNotFound, "feature not found")
		return
	}
	writeAPIJSON(w, http.StatusOK, p.featureDTO(feature))
}

func (p *DispatcherPlugin) runFeatureCLI(ctx context.Context, args ...string) (string, error) {
	var out strings.Builder
	cmd := model.NewContext(ctx, func(s string) { out.WriteString(s) }, nil, args)
	err := p.handleFeature(cmd)
	return out.String(), err
}

func (p *DispatcherPlugin) apiFeatureFinalize(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("featureId")
	if _, ok := p.featureStore.Get(id); !ok {
		writeAPIError(w, http.StatusNotFound, "feature not found")
		return
	}
	result := p.finalizeFeature(r.Context(), "rest", id, true)
	if !result.OK || !result.Recorded {
		writeAPIJSON(w, http.StatusConflict, map[string]any{"result": result})
		return
	}
	feature, _ := p.featureStore.Get(id)
	writeAPIJSON(w, http.StatusOK, map[string]any{"result": result, "feature": p.featureDTO(feature)})
}

func (p *DispatcherPlugin) apiFeatureCascade(w http.ResponseWriter, r *http.Request) {
	featureID := r.PathValue("featureId")
	taskKey := r.PathValue("taskKey")
	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "feature not found")
		return
	}
	if _, ok := feature.Tasks[taskKey]; !ok {
		writeAPIError(w, http.StatusNotFound, "feature task not found")
		return
	}
	result := p.cascadeFeature(featureID, taskKey, true)
	if !result.OK || !result.Applied {
		writeAPIJSON(w, http.StatusConflict, map[string]any{"result": result})
		return
	}
	writeAPIJSON(w, http.StatusOK, map[string]any{"result": result, "feature": p.featureDTO(feature)})
}

type apiFeatureDetachRequest struct {
	UpstreamKey string `json:"upstream_key"`
}

func (p *DispatcherPlugin) apiFeatureDetach(w http.ResponseWriter, r *http.Request) {
	featureID := r.PathValue("featureId")
	taskKey := r.PathValue("taskKey")
	var req apiFeatureDetachRequest
	if err := decodeAPIJSON(r, &req); err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.UpstreamKey) == "" {
		writeAPIError(w, http.StatusBadRequest, "upstream_key is required")
		return
	}
	feature, ok := p.featureStore.Get(featureID)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "feature not found")
		return
	}
	if _, ok := feature.Tasks[taskKey]; !ok {
		writeAPIError(w, http.StatusNotFound, "feature task not found")
		return
	}
	result := p.detachFeature(featureID, taskKey, req.UpstreamKey, true)
	if !result.OK || !result.Applied {
		writeAPIJSON(w, http.StatusConflict, map[string]any{"result": result})
		return
	}
	fresh, _ := p.featureStore.Get(featureID)
	writeAPIJSON(w, http.StatusOK, map[string]any{"result": result, "feature": p.featureDTO(fresh)})
}

type apiTaskCreateRequest struct {
	ID     string    `json:"id,omitempty"`
	Prompt string    `json:"prompt"`
	Kind   task.Kind `json:"kind,omitempty"`
	Repo   string    `json:"repo,omitempty"`
	Worker string    `json:"worker,omitempty"`
	Source string    `json:"source,omitempty"`
}

func (p *DispatcherPlugin) apiTaskCreate(w http.ResponseWriter, r *http.Request) {
	var req apiTaskCreateRequest
	if err := decodeAPIJSON(r, &req); err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeAPIError(w, http.StatusBadRequest, "prompt is required")
		return
	}
	kind := req.Kind
	if kind == "" {
		kind = task.KindGeneral
	}
	if !task.ValidKind(kind) {
		writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("invalid kind %q", kind))
		return
	}
	id := strings.TrimSpace(req.ID)
	if id == "" {
		id = task.NewID()
	}
	if _, exists := p.store.Get(id); exists {
		writeAPIError(w, http.StatusConflict, "task id already exists")
		return
	}
	worker := strings.TrimSpace(req.Worker)
	if worker == "" {
		if name, err := p.cfg.Orchestration.ResolveDefaultWorker(); err == nil {
			worker = name
		}
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = "rest"
	}
	now := time.Now()
	tk := &task.Task{
		ID: id, Source: source, Kind: kind, Prompt: req.Prompt, Repo: req.Repo, Worker: worker,
		Status: task.StatusCreated, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.orch.Tasks().Save(tk); err != nil {
		writeAPIError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := tk.Queue(); err != nil {
		writeAPIError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := p.orch.Tasks().Save(tk); err != nil {
		writeAPIError(w, http.StatusInternalServerError, err.Error())
		return
	}
	p.requestFeatureTick()
	stored, _ := p.store.Get(id)
	writeAPIJSON(w, http.StatusCreated, p.taskDTO(stored))
}

func (p *DispatcherPlugin) apiTaskList(w http.ResponseWriter, r *http.Request) {
	featureFilter := r.URL.Query().Get("feature_id")
	tasks := p.store.List()
	out := make([]apiTaskDTO, 0, len(tasks))
	for _, tk := range tasks {
		if featureFilter != "" && tk.FeatureID != featureFilter {
			continue
		}
		out = append(out, p.taskDTO(tk))
	}
	writeAPIJSON(w, http.StatusOK, out)
}

func (p *DispatcherPlugin) apiTaskGet(w http.ResponseWriter, r *http.Request) {
	tk, ok := p.store.Get(r.PathValue("taskId"))
	if !ok {
		writeAPIError(w, http.StatusNotFound, "task not found")
		return
	}
	writeAPIJSON(w, http.StatusOK, p.taskDTO(tk))
}

func (p *DispatcherPlugin) apiTaskCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("taskId")
	current, ok := p.store.Get(id)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "task not found")
		return
	}
	if current.Status.Terminal() {
		writeAPIError(w, http.StatusConflict, fmt.Sprintf("task %s is already terminal (%s)", id, current.Status))
		return
	}
	var out strings.Builder
	p.doCancel(r.Context(), id, func(s string) { out.WriteString(s) })
	output := out.String()
	tk, _ := p.store.Get(id)
	status := http.StatusOK
	if tk.Status != task.StatusCancelled && strings.HasPrefix(strings.TrimSpace(output), "✘") {
		status = http.StatusConflict
	}
	writeAPIJSON(w, status, map[string]any{"output": output, "task": p.taskDTO(tk)})
}

func (p *DispatcherPlugin) apiTaskExecutions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("taskId")
	if _, ok := p.store.Get(id); !ok {
		writeAPIError(w, http.StatusNotFound, "task not found")
		return
	}
	executions := p.orch.Executions().ListByTask(id)
	if executions == nil {
		executions = []task.Execution{}
	}
	writeAPIJSON(w, http.StatusOK, executions)
}

func (p *DispatcherPlugin) apiExecutionGet(w http.ResponseWriter, r *http.Request) {
	exec, ok := p.orch.Executions().Get(r.PathValue("executionId"))
	if !ok {
		writeAPIError(w, http.StatusNotFound, "execution not found")
		return
	}
	writeAPIJSON(w, http.StatusOK, exec)
}

func (p *DispatcherPlugin) apiExecutionRetry(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("executionId")
	exec, ok := p.orch.Executions().Get(execID)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "execution not found")
		return
	}
	if !exec.Status.Terminal() {
		writeAPIError(w, http.StatusConflict, fmt.Sprintf("execution %s is %s; only terminal executions can be retried", execID, exec.Status))
		return
	}
	tk, ok := p.store.Get(exec.TaskID)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "task not found")
		return
	}
	if tk.Status.Terminal() {
		writeAPIError(w, http.StatusConflict, fmt.Sprintf("task %s is terminal (%s); cannot create a new execution", tk.ID, tk.Status))
		return
	}
	retry, err := p.orch.Executions().Retry(execID)
	if err != nil {
		writeAPIError(w, http.StatusConflict, err.Error())
		return
	}
	if _, err := p.orch.Tasks().SwitchExecution(tk.ID, retry.ID); err != nil {
		writeAPIError(w, http.StatusConflict, err.Error())
		return
	}
	p.requestFeatureTick()
	fresh, _ := p.store.Get(tk.ID)
	writeAPIJSON(w, http.StatusCreated, map[string]any{"execution": retry, "task": p.taskDTO(fresh)})
}

func (p *DispatcherPlugin) apiTaskInteractions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("taskId")
	if _, ok := p.store.Get(id); !ok {
		writeAPIError(w, http.StatusNotFound, "task not found")
		return
	}
	items := p.interactionsM.ListByTask(id)
	if items == nil {
		items = []task.Interaction{}
	}
	writeAPIJSON(w, http.StatusOK, items)
}

func (p *DispatcherPlugin) apiInteractionGet(w http.ResponseWriter, r *http.Request) {
	item, ok := p.interactionsM.Get(r.PathValue("interactionId"))
	if !ok {
		writeAPIError(w, http.StatusNotFound, "interaction not found")
		return
	}
	writeAPIJSON(w, http.StatusOK, item)
}

type apiInteractionSettleRequest struct {
	RequestID string          `json:"request_id,omitempty"`
	Response  json.RawMessage `json:"response,omitempty"`
}

func (p *DispatcherPlugin) apiInteractionSettle(w http.ResponseWriter, r *http.Request, target task.InteractionStatus) {
	id := r.PathValue("interactionId")
	item, ok := p.interactionsM.Get(id)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "interaction not found")
		return
	}
	var req apiInteractionSettleRequest
	if err := decodeAPIJSON(r, &req); err != nil {
		writeAPIError(w, http.StatusBadRequest, err.Error())
		return
	}
	if item.Status != task.InteractionPending {
		// 幂等重放：同一请求标识、同一结论 → 返回当前状态
		if req.RequestID != "" && item.RequestID == req.RequestID && item.Status == target {
			p.writeInteractionState(w, http.StatusOK, id)
			return
		}
		writeAPIError(w, http.StatusConflict, fmt.Sprintf("interaction is %s, only pending interactions can be settled", item.Status))
		return
	}
	if item.Type == task.InteractionReview {
		var out strings.Builder
		if target == task.InteractionResolved {
			p.doResolve(r.Context(), item.TaskID, req.RequestID, func(s string) { out.WriteString(s) })
		} else {
			p.doReject(r.Context(), item.TaskID, req.RequestID, func(s string) { out.WriteString(s) })
		}
		current, _ := p.interactionsM.Get(id)
		if current.Status != target {
			writeAPIError(w, http.StatusConflict, out.String())
			return
		}
	} else if _, _, err := p.interactionsM.Settle(id, target, req.Response, req.RequestID); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, task.ErrInteractionTerminal) {
			status = http.StatusConflict
		}
		writeAPIError(w, status, err.Error())
		return
	}
	p.writeInteractionState(w, http.StatusOK, id)
}

func (p *DispatcherPlugin) writeInteractionState(w http.ResponseWriter, status int, interactionID string) {
	item, _ := p.interactionsM.Get(interactionID)
	var taskDTO *apiTaskDTO
	if tk, ok := p.store.Get(item.TaskID); ok {
		dto := p.taskDTO(tk)
		taskDTO = &dto
	}
	writeAPIJSON(w, status, map[string]any{"interaction": item, "task": taskDTO})
}

// apiEvents 是 SSE 事件流：支持 Last-Event-ID 断线重连（header 或 last_event_id query）。
func (p *DispatcherPlugin) apiEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeAPIError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	lastID := r.Header.Get("Last-Event-ID")
	if lastID == "" {
		lastID = r.URL.Query().Get("last_event_id")
	}
	history, signal, cancel := p.bus.Subscribe(lastID)
	defer cancel()

	writeEvent := func(evt dispatch.DomainEvent) bool {
		data, err := json.Marshal(evt)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", evt.ID, evt.Type, data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	sent := lastID
	for _, evt := range history {
		if !writeEvent(evt) {
			return
		}
		sent = evt.ID
	}
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-signal:
			for _, evt := range p.bus.EventsAfter(sent) {
				if !writeEvent(evt) {
					return
				}
				sent = evt.ID
			}
		}
	}
}
