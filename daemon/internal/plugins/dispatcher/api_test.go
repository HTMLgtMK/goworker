package dispatcher

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dispatch "github.com/tinguo/goworker/ai-dispatch"
	"github.com/tinguo/goworker/ai-dispatch/task"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
)

func newAPIServer(t *testing.T) (*DispatcherPlugin, *recordingHub, *httptest.Server) {
	t.Helper()
	p, hub := newTestPlugin(t)
	srv := httptest.NewServer(p.apiHandler())
	t.Cleanup(srv.Close)
	return p, hub, srv
}

func apiRequest(t *testing.T, method, url string, body any) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, data
}

const apiManifestTwo = `{"title":"api feature","cwd":["/tmp"],"tasks":[{"key":"T001","title":"first","worker":"fake","kind":"general"},{"key":"T002","title":"second","worker":"fake","kind":"general","depends_on":["T001"]},{"key":"T003","title":"third","worker":"fake","kind":"general","depends_on":["T001"]}]}`

func decodeManifest(t *testing.T, raw string) dispatch.Manifest {
	t.Helper()
	manifest, err := dispatch.ParseManifest([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestAPIFeatureImportListGetFinalizeCascadeDetach(t *testing.T) {
	p, _, srv := newAPIServer(t)

	// 非法清单整单拒绝并定位首个错误
	resp, body := apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest": json.RawMessage(`{"title":"bad","cwd":["/tmp"],"tasks":[{"key":"T001","title":"a","depends_on":["T001"]}]}`),
	})
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "depends_on cannot include itself") {
		t.Fatalf("invalid import = %d %s", resp.StatusCode, body)
	}
	if len(p.featureStore.List()) != 0 || len(p.store.List()) != 0 {
		t.Fatal("invalid import partially persisted")
	}

	// dry-run 预览不落盘
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest": decodeManifest(t, apiManifestTwo), "dry_run": true,
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "fingerprint") {
		t.Fatalf("dry-run = %d %s", resp.StatusCode, body)
	}
	if len(p.featureStore.List()) != 0 {
		t.Fatal("dry-run persisted feature")
	}

	// 真实导入 + 幂等
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest": decodeManifest(t, apiManifestTwo), "request_key": "rest-1",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("import = %d %s", resp.StatusCode, body)
	}
	var imported struct {
		Created bool          `json:"created"`
		Feature apiFeatureDTO `json:"feature"`
	}
	if err := json.Unmarshal(body, &imported); err != nil {
		t.Fatal(err)
	}
	if !imported.Created || imported.Feature.ID == "" || len(imported.Feature.Tasks) != 3 {
		t.Fatalf("import result = %+v", imported)
	}
	featureID := imported.Feature.ID

	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest": decodeManifest(t, apiManifestTwo), "request_key": "rest-1",
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"created":false`) {
		t.Fatalf("idempotent import = %d %s", resp.StatusCode, body)
	}
	// 同 request_key 不同指纹 → conflict
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest":    decodeManifest(t, `{"title":"changed","cwd":["/tmp"],"tasks":[{"key":"T001","title":"a","worker":"fake","kind":"general"}]}`),
		"request_key": "rest-1",
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("conflict import = %d %s", resp.StatusCode, body)
	}

	// list / get
	resp, body = apiRequest(t, "GET", srv.URL+"/api/features", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list = %d", resp.StatusCode)
	}
	var features []apiFeatureDTO
	if err := json.Unmarshal(body, &features); err != nil || len(features) != 1 || features[0].ID != featureID {
		t.Fatalf("feature list = %s err=%v", body, err)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/features/"+featureID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get = %d %s", resp.StatusCode, body)
	}
	var detail apiFeatureDTO
	if err := json.Unmarshal(body, &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Tasks) != 3 || detail.Status != "pending" {
		t.Fatalf("feature detail = %+v", detail)
	}
	for _, item := range detail.Tasks {
		if !item.Review {
			t.Fatalf("default review node must be true: %+v", item)
		}
	}

	// 未终态 finalize → 409
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/"+featureID+"/finalize", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("premature finalize = %d %s", resp.StatusCode, body)
	}

	// detach：移除 T002 对 T001 的依赖
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/"+featureID+"/tasks/T002/detach", map[string]any{"upstream_key": "T001"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("detach = %d %s", resp.StatusCode, body)
	}
	t2ID := detail.Tasks[1].TaskID
	for _, item := range detail.Tasks {
		if item.Key == "T002" {
			t2ID = item.TaskID
		}
	}
	storedT2, _ := p.store.Get(t2ID)
	if len(storedT2.DependsOn) != 0 {
		t.Fatalf("detached task deps = %v", storedT2.DependsOn)
	}

	// 上游非 COMPLETED 终态 → cascade 取消未开始下游
	failed, _ := p.store.Get(detail.Tasks[0].TaskID)
	if err := failed.Transition(task.StatusFailed); err != nil {
		t.Fatal(err)
	}
	failed.ErrorCode = task.ErrorCodeReviewRejected
	if err := p.store.Update(&failed); err != nil {
		t.Fatal(err)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/"+featureID+"/tasks/T001/cascade", nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "T003") {
		t.Fatalf("cascade = %d %s", resp.StatusCode, body)
	}
	// T003 cancelled；T002 已 detach 保持 queued
	for _, item := range detail.Tasks {
		stored, _ := p.store.Get(item.TaskID)
		switch item.Key {
		case "T001":
			if stored.Status != task.StatusFailed {
				t.Errorf("T001 = %s", stored.Status)
			}
		case "T002":
			if stored.Status != task.StatusQueued {
				t.Errorf("T002 after cascade = %s, want queued (detached)", stored.Status)
			}
		case "T003":
			if stored.Status != task.StatusCancelled {
				t.Errorf("T003 after cascade = %s, want cancelled", stored.Status)
			}
		}
	}

	// 让 T002 终态后 finalize → closed_partial
	if _, err := p.orch.Tasks().Complete(t2ID); err != nil {
		// T002 queued → complete 非法；先置 running 再完成
		t2, _ := p.store.Get(t2ID)
		t2.Status = task.StatusRunning
		if err := p.store.Update(&t2); err != nil {
			t.Fatal(err)
		}
		if _, err := p.orch.Tasks().Complete(t2ID); err != nil {
			t.Fatalf("complete T002: %v", err)
		}
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/"+featureID+"/finalize", nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "closed_partial") {
		t.Fatalf("finalize = %d %s", resp.StatusCode, body)
	}
	storedFeature, _ := p.featureStore.Get(featureID)
	if storedFeature.Finalize == nil || storedFeature.Finalize.Status != task.FinalizeStatusClosedPartial {
		t.Fatalf("finalized feature = %+v", storedFeature.Finalize)
	}
}

func TestAPITaskExecutionInteractionEndpoints(t *testing.T) {
	p, _, srv := newAPIServer(t)

	// Task create / get / list / cancel
	resp, body := apiRequest(t, "POST", srv.URL+"/api/tasks", map[string]any{
		"prompt": "standalone task", "kind": "general", "worker": "fake", "repo": t.TempDir(),
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create task = %d %s", resp.StatusCode, body)
	}
	var created apiTaskDTO
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Status != task.StatusQueued || created.DisplayStatus != "PENDING" {
		t.Fatalf("created task DTO = %+v", created)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+created.ID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get task = %d %s", resp.StatusCode, body)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks", nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), created.ID) {
		t.Fatalf("list tasks = %d %s", resp.StatusCode, body)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/tasks/"+created.ID+"/cancel", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cancel task = %d %s", resp.StatusCode, body)
	}
	var cancelled struct {
		Task apiTaskDTO `json:"task"`
	}
	if err := json.Unmarshal(body, &cancelled); err != nil || cancelled.Task.Status != task.StatusCancelled {
		t.Fatalf("cancel response = %s err=%v", body, err)
	}
	resp, _ = apiRequest(t, "POST", srv.URL+"/api/tasks/"+created.ID+"/cancel", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("second cancel = %d, want conflict", resp.StatusCode)
	}

	// Execution endpoints + displayStatus WAITING_FOR_REVIEW
	reviewTaskID := "task_api_review"
	feature := task.Feature{
		ID: "feat_api_review", Title: "api review", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": reviewTaskID},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	reviewTask := &task.Task{
		ID: reviewTaskID, Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "review me", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(reviewTask); err != nil {
		t.Fatal(err)
	}
	reviewInteraction := seedPendingReview(t, p, reviewTaskID)

	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+reviewTaskID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get review task = %d %s", resp.StatusCode, body)
	}
	var reviewDTO apiTaskDTO
	if err := json.Unmarshal(body, &reviewDTO); err != nil {
		t.Fatal(err)
	}
	if reviewDTO.DisplayStatus != "WAITING_FOR_REVIEW" || len(reviewDTO.PendingInteractions) != 1 || reviewDTO.PendingInteractions[0].ID != reviewInteraction.ID {
		t.Fatalf("review task DTO = %+v", reviewDTO)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+reviewTaskID+"/executions", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("executions = %d %s", resp.StatusCode, body)
	}
	var executions []task.Execution
	if err := json.Unmarshal(body, &executions); err != nil || len(executions) != 1 || executions[0].Status != task.ExecutionSuspended {
		t.Fatalf("executions = %s err=%v", body, err)
	}
	execID := executions[0].ID
	resp, body = apiRequest(t, "GET", srv.URL+"/api/executions/"+execID, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), execID) {
		t.Fatalf("get execution = %d %s", resp.StatusCode, body)
	}
	// 未终止 Execution 不能 retry
	resp, _ = apiRequest(t, "POST", srv.URL+"/api/executions/"+execID+"/retry", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("retry active execution = %d, want conflict", resp.StatusCode)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+reviewTaskID+"/interactions", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("task interactions = %d %s", resp.StatusCode, body)
	}
	var interactions []task.Interaction
	if err := json.Unmarshal(body, &interactions); err != nil || len(interactions) != 1 || interactions[0].ID != reviewInteraction.ID {
		t.Fatalf("task interactions = %s err=%v", body, err)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/interactions/"+reviewInteraction.ID, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"status":"pending"`) {
		t.Fatalf("get interaction = %d %s", resp.StatusCode, body)
	}

	// resolve（带幂等请求标识）
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+reviewInteraction.ID+"/resolve", map[string]any{
		"request_id": "req-resolve-1", "response": map[string]any{"decision": "ok"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resolve interaction = %d %s", resp.StatusCode, body)
	}
	var settled struct {
		Interaction task.Interaction `json:"interaction"`
		Task        apiTaskDTO       `json:"task"`
	}
	if err := json.Unmarshal(body, &settled); err != nil {
		t.Fatal(err)
	}
	if settled.Interaction.Status != task.InteractionResolved || settled.Interaction.RequestID != "req-resolve-1" || settled.Interaction.Version <= 1 {
		t.Fatalf("settled interaction = %+v", settled.Interaction)
	}
	if settled.Task.Status != task.StatusCompleted || settled.Task.DisplayStatus != "COMPLETED" {
		t.Fatalf("task after resolve = %+v", settled.Task)
	}
	if exec, _ := p.orch.Executions().Get(execID); exec.Status != task.ExecutionCompleted {
		t.Fatalf("execution after resolve = %s", exec.Status)
	}

	// 同一 request_id 幂等重放 → 200；不同 request_id → 409；版本未再前进
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+reviewInteraction.ID+"/resolve", map[string]any{
		"request_id": "req-resolve-1",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("idempotent resolve replay = %d %s", resp.StatusCode, body)
	}
	var replay struct {
		Interaction task.Interaction `json:"interaction"`
	}
	if err := json.Unmarshal(body, &replay); err != nil || replay.Interaction.Version != settled.Interaction.Version {
		t.Fatalf("idempotent replay mutated version: %+v err=%v", replay.Interaction, err)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+reviewInteraction.ID+"/resolve", map[string]any{
		"request_id": "req-resolve-2",
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("conflicting resolve = %d %s", resp.StatusCode, body)
	}

	// reject 路径：Task FAILED(REVIEW_REJECTED)
	rejectTaskID := "task_api_reject"
	feature2 := task.Feature{
		ID: "feat_api_reject", Title: "api reject", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": rejectTaskID},
	}
	if err := p.featureStore.Add(&feature2); err != nil {
		t.Fatal(err)
	}
	rejectTask := &task.Task{
		ID: rejectTaskID, Source: "feature", FeatureID: feature2.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "reject me", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(rejectTask); err != nil {
		t.Fatal(err)
	}
	rejectInteraction := seedPendingReview(t, p, rejectTaskID)
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+rejectInteraction.ID+"/reject", map[string]any{"request_id": "req-reject-1"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reject interaction = %d %s", resp.StatusCode, body)
	}
	rejectedTask, _ := p.store.Get(rejectTaskID)
	if rejectedTask.Status != task.StatusFailed || rejectedTask.ErrorCode != task.ErrorCodeReviewRejected {
		t.Fatalf("rejected task = %+v", rejectedTask)
	}

	// 非 REVIEW 交互（APPROVAL）settle 后恢复挂起 Execution
	approvalTaskID := "task_api_approval"
	feature3 := task.Feature{
		ID: "feat_api_approval", Title: "api approval", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": approvalTaskID},
	}
	if err := p.featureStore.Add(&feature3); err != nil {
		t.Fatal(err)
	}
	approvalTask := &task.Task{
		ID: approvalTaskID, Source: "feature", FeatureID: feature3.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "approve me", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(approvalTask); err != nil {
		t.Fatal(err)
	}
	exec, err := p.orch.Executions().BeginNew(approvalTaskID, "acp")
	if err != nil {
		t.Fatal(err)
	}
	if exec, err = p.orch.Executions().Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	if exec, err = p.orch.Executions().Suspend(exec.ID); err != nil {
		t.Fatal(err)
	}
	storedApprovalTask, _ := p.store.Get(approvalTaskID)
	storedApprovalTask.Status = task.StatusRunning
	storedApprovalTask.CurrentExecutionID = exec.ID
	if err := p.store.Update(&storedApprovalTask); err != nil {
		t.Fatal(err)
	}
	approval := task.NewInteraction(approvalTaskID, exec.ID, task.InteractionApproval)
	approval.RequestedBy = "fake"
	createdApproval, err := p.interactionsM.Request(&approval)
	if err != nil {
		t.Fatal(err)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+createdApproval.ID+"/resolve", map[string]any{
		"request_id": "req-approve-1", "response": map[string]any{"option_id": "allow_once"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resolve approval = %d %s", resp.StatusCode, body)
	}
	resumed, _ := p.orch.Executions().Get(exec.ID)
	if resumed.Status != task.ExecutionRunning {
		t.Fatalf("execution after approval settle = %s, want running (resumed same ID)", resumed.Status)
	}
	if resumed.ID != exec.ID {
		t.Fatalf("resume changed execution id")
	}
}

func TestAPIRestartKeepsPersistedState(t *testing.T) {
	dispatchDir := filepath.Join(t.TempDir(), "dispatch")
	cfg := &runtimeconfig.Config{Orchestration: runtimeconfig.OrchestrationConfig{
		DefaultWorker: "fake",
		Workers:       []runtimeconfig.WorkerConfig{{Name: "fake", Command: "fake"}},
	}}
	paths := runtimeconfig.Paths{DispatchDir: dispatchDir}
	open := func() *DispatcherPlugin {
		p := NewPlugin(cfg, paths)
		hub, _ := newRecordingHub()
		if err := p.Init(hub); err != nil {
			t.Fatalf("Init: %v", err)
		}
		return p
	}

	plugin := open()
	now := time.Now()
	feature := task.Feature{
		ID: "feat_api_restart", Title: "restart api", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_api_restart"},
	}
	if err := plugin.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	tk := &task.Task{
		ID: "task_api_restart", Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "restart", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := plugin.store.Add(tk); err != nil {
		t.Fatal(err)
	}
	review := seedPendingReview(t, plugin, tk.ID)
	_ = plugin.Stop()

	reopened := open()
	t.Cleanup(func() { _ = reopened.Stop() })
	srv := httptest.NewServer(reopened.apiHandler())
	t.Cleanup(srv.Close)

	resp, body := apiRequest(t, "GET", srv.URL+"/api/tasks/"+tk.ID, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get after restart = %d %s", resp.StatusCode, body)
	}
	var dto apiTaskDTO
	if err := json.Unmarshal(body, &dto); err != nil {
		t.Fatal(err)
	}
	if dto.Status != task.StatusRunning || dto.DisplayStatus != "WAITING_FOR_REVIEW" ||
		len(dto.PendingInteractions) != 1 || dto.PendingInteractions[0].ID != review.ID {
		t.Fatalf("task after restart = %+v", dto)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/interactions/"+review.ID, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"status":"pending"`) {
		t.Fatalf("interaction after restart = %d %s", resp.StatusCode, body)
	}
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+tk.ID+"/executions", nil)
	var executions []task.Execution
	if err := json.Unmarshal(body, &executions); err != nil || len(executions) != 1 || executions[0].Status != task.ExecutionSuspended {
		t.Fatalf("executions after restart = %s err=%v", body, err)
	}
}

type sseEvent struct {
	ID   string
	Name string
	Data dispatch.DomainEvent
}

func startSSE(t *testing.T, baseURL, lastEventID string) (<-chan sseEvent, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, "GET", baseURL+"/api/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	events := make(chan sseEvent, 64)
	go func() {
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		var cur sseEvent
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "id: "):
				cur.ID = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "event: "):
				cur.Name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				_ = json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &cur.Data)
			case line == "":
				if cur.ID != "" {
					events <- cur
					cur = sseEvent{}
				}
			}
		}
	}()
	return events, func() { cancel() }
}

func waitSSEEvent(t *testing.T, events <-chan sseEvent, predicate func(sseEvent) bool) sseEvent {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case evt := <-events:
			if predicate(evt) {
				return evt
			}
		case <-deadline:
			t.Fatal("did not receive expected SSE event")
		}
	}
}

func TestAPIEventStreamCarriesAssociationsAndSupportsLastEventID(t *testing.T) {
	p, _, srv := newAPIServer(t)
	_ = p
	// manifest 用默认 review=true，进程内不启动调度器 → 导入只产生 feature/task 事件
	stream, stop := startSSE(t, srv.URL, "")
	defer stop()

	resp, body := apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest":    decodeManifest(t, `{"title":"sse feature","cwd":["/tmp"],"tasks":[{"key":"T001","title":"only","worker":"fake","kind":"general"}]}`),
		"request_key": "sse-1",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("import = %d %s", resp.StatusCode, body)
	}
	var imported struct {
		Feature apiFeatureDTO `json:"feature"`
	}
	if err := json.Unmarshal(body, &imported); err != nil {
		t.Fatal(err)
	}
	featureEvent := waitSSEEvent(t, stream, func(evt sseEvent) bool { return evt.Name == "feature.created" })
	if featureEvent.Data.FeatureID != imported.Feature.ID || featureEvent.ID == "" {
		t.Fatalf("feature.created event = %+v, want featureId %s", featureEvent.Data, imported.Feature.ID)
	}
	taskEvent := waitSSEEvent(t, stream, func(evt sseEvent) bool { return evt.Name == "task.created" })
	if taskEvent.Data.TaskID != imported.Feature.Tasks[0].TaskID || taskEvent.Data.FeatureID != imported.Feature.ID {
		t.Fatalf("task.created event = %+v", taskEvent.Data)
	}
	lastID := taskEvent.ID
	stop()

	// 断线重连：Last-Event-ID 只收后续事件
	stream2, stop2 := startSSE(t, srv.URL, lastID)
	defer stop2()
	if _, body := apiRequest(t, "POST", srv.URL+"/api/tasks/"+imported.Feature.Tasks[0].TaskID+"/cancel", nil); len(body) == 0 {
		t.Fatal("cancel empty")
	}
	cancelled := waitSSEEvent(t, stream2, func(evt sseEvent) bool { return evt.Name == "task.cancelled" })
	if cancelled.Data.TaskID != imported.Feature.Tasks[0].TaskID {
		t.Fatalf("task.cancelled = %+v", cancelled.Data)
	}
	if cancelled.Data.ExecutionID != "" {
		// queued task cancelled has no execution association
		t.Fatalf("unexpected execution association: %+v", cancelled.Data)
	}
}

func TestAPIExecutionRetryCreatesNewExecutionAndGuardsTerminal(t *testing.T) {
	p, _, srv := newAPIServer(t)
	now := time.Now()
	feature := task.Feature{
		ID: "feat_api_retry", Title: "retry", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_api_retry"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	tk := &task.Task{
		ID: "task_api_retry", Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "retry me", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(tk); err != nil {
		t.Fatal(err)
	}
	exec, err := p.orch.Executions().BeginNew(tk.ID, "acp")
	if err != nil {
		t.Fatal(err)
	}
	if exec, err = p.orch.Executions().Start(exec.ID); err != nil {
		t.Fatal(err)
	}
	if exec, err = p.orch.Executions().Fail(exec.ID, "EXECUTION_FAILED", "initial failure"); err != nil {
		t.Fatal(err)
	}
	stored, _ := p.store.Get(tk.ID)
	stored.Status = task.StatusRunning
	stored.CurrentExecutionID = exec.ID
	if err := p.store.Update(&stored); err != nil {
		t.Fatal(err)
	}

	resp, body := apiRequest(t, "POST", srv.URL+"/api/executions/"+exec.ID+"/retry", nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("retry = %d %s", resp.StatusCode, body)
	}
	var retried struct {
		Execution task.Execution `json:"execution"`
		Task      apiTaskDTO     `json:"task"`
	}
	if err := json.Unmarshal(body, &retried); err != nil {
		t.Fatal(err)
	}
	if retried.Execution.ID == exec.ID || retried.Execution.Sequence != 2 || retried.Execution.Status != task.ExecutionCreated {
		t.Fatalf("retried execution = %+v", retried.Execution)
	}
	if retried.Task.CurrentExecutionID != retried.Execution.ID {
		t.Fatalf("task current execution = %q, want %q", retried.Task.CurrentExecutionID, retried.Execution.ID)
	}
	// active execution 不能重试
	resp, _ = apiRequest(t, "POST", srv.URL+"/api/executions/"+retried.Execution.ID+"/retry", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("retry active execution = %d, want conflict", resp.StatusCode)
	}
	// Task 终态后不能再创建有效 Execution
	if _, err := p.orch.Tasks().Fail(tk.ID, "", "terminal"); err != nil {
		t.Fatal(err)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/executions/"+exec.ID+"/retry", nil)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "terminal") {
		t.Fatalf("retry on terminal task = %d %s", resp.StatusCode, body)
	}
}

func TestAPINotFoundAndValidationPaths(t *testing.T) {
	p, _, srv := newAPIServer(t)
	for _, path := range []string{
		"/api/features/missing", "/api/tasks/missing", "/api/executions/missing", "/api/interactions/missing",
	} {
		resp, _ := apiRequest(t, "GET", srv.URL+path, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, resp.StatusCode)
		}
	}
	for _, tc := range []struct {
		method, path string
		body         any
	}{
		{"POST", "/api/tasks", map[string]any{}},
		{"POST", "/api/tasks", map[string]any{"prompt": "x", "kind": "doc"}},
		{"POST", "/api/features/feat_missing/finalize", nil},
		{"POST", "/api/features/feat_missing/tasks/T001/cascade", nil},
		{"POST", "/api/features/feat_missing/tasks/T001/detach", map[string]any{"upstream_key": "T000"}},
		{"POST", "/api/interactions/missing/resolve", map[string]any{"request_id": "r"}},
	} {
		resp, _ := apiRequest(t, tc.method, srv.URL+tc.path, tc.body)
		if resp.StatusCode < 400 || resp.StatusCode >= 500 {
			t.Errorf("%s %s = %d, want 4xx", tc.method, tc.path, resp.StatusCode)
		}
	}

	// detach 缺 upstream_key → 400；非法 JSON → 400
	feature := task.Feature{
		ID: "feat_api_validate", Title: "validate", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_api_validate"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	child := &task.Task{
		ID: "task_api_validate", Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "x", Worker: "fake", Status: task.StatusQueued,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	resp, _ := apiRequest(t, "POST", srv.URL+"/api/features/feat_api_validate/tasks/T001/detach", map[string]any{})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("detach without upstream = %d, want 400", resp.StatusCode)
	}
	req, _ := http.NewRequest("POST", srv.URL+"/api/tasks", strings.NewReader(`{"prompt":`))
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed JSON = %d, want 400", resp2.StatusCode)
	}
}

func TestDoCancelCancelsPendingInteractionAndExecution(t *testing.T) {
	p, _ := newTestPlugin(t)
	now := time.Now()
	feature := task.Feature{
		ID: "feat_cancel_interaction", Title: "cancel", ImportState: task.ImportComplete,
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_cancel_interaction"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{
		ID: "task_cancel_interaction", Source: "feature", FeatureID: feature.ID, Key: "T001",
		Kind: task.KindGeneral, Prompt: "cancel me", Worker: "fake", Repo: t.TempDir(),
		Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	pending := seedPendingReview(t, p, child.ID)
	var out strings.Builder
	p.doCancel(context.Background(), child.ID, func(s string) { out.WriteString(s) })
	if !strings.Contains(out.String(), "已取消") {
		t.Fatalf("cancel output = %q", out.String())
	}
	cancelled, _ := p.store.Get(child.ID)
	if cancelled.Status != task.StatusCancelled {
		t.Fatalf("task = %s, want cancelled", cancelled.Status)
	}
	storedPending, _ := p.interactionsM.Get(pending.ID)
	if storedPending.Status != task.InteractionCancelled {
		t.Fatalf("pending interaction = %s, want cancelled", storedPending.Status)
	}
	exec, ok := p.orch.Executions().Get(cancelled.CurrentExecutionID)
	if !ok || exec.Status != task.ExecutionCancelled {
		t.Fatalf("execution = %+v ok=%v, want cancelled", exec, ok)
	}
	// 终态任务再取消 → 拒绝
	out.Reset()
	p.doCancel(context.Background(), child.ID, func(s string) { out.WriteString(s) })
	if !strings.Contains(out.String(), "终态") {
		t.Fatalf("second cancel output = %q", out.String())
	}
}

func TestFeatureEndToEndImportOptionalReviewDeliverFinalize(t *testing.T) {
	p, _, srv := newAPIServer(t)
	p.cfg.Orchestration.MaxParallel = 2
	t.Chdir(t.TempDir())
	startFeatureScheduler(t, p)

	manifestRaw := `{"title":"e2e feature","cwd":["/tmp"],"tasks":[
		{"key":"T001","title":"auto deliver","worker":"fake","kind":"general","review":false},
		{"key":"T002","title":"review gate","worker":"fake","kind":"general","depends_on":["T001"]},
		{"key":"T003","title":"tail auto","worker":"fake","kind":"general","depends_on":["T002"],"review":false}]}`
	resp, body := apiRequest(t, "POST", srv.URL+"/api/features/import", map[string]any{
		"manifest": decodeManifest(t, manifestRaw), "request_key": "e2e-1",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("import = %d %s", resp.StatusCode, body)
	}
	var imported struct {
		Feature apiFeatureDTO `json:"feature"`
	}
	if err := json.Unmarshal(body, &imported); err != nil {
		t.Fatal(err)
	}
	featureID := imported.Feature.ID
	taskIDs := map[string]string{}
	for _, item := range imported.Feature.Tasks {
		taskIDs[item.Key] = item.TaskID
	}

	getFeature := func() apiFeatureDTO {
		resp, body := apiRequest(t, "GET", srv.URL+"/api/features/"+featureID, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("get feature = %d %s", resp.StatusCode, body)
		}
		var dto apiFeatureDTO
		if err := json.Unmarshal(body, &dto); err != nil {
			t.Fatal(err)
		}
		return dto
	}
	waitFeature := func(desc string, predicate func(apiFeatureDTO) bool) apiFeatureDTO {
		deadline := time.Now().Add(8 * time.Second)
		for {
			dto := getFeature()
			if predicate(dto) {
				return dto
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s: %+v", desc, dto)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	// T001 无 review 节点：执行成功直接交付 COMPLETED，不创建 REVIEW Interaction，解锁 T002
	waitFeature("T001 auto delivery", func(dto apiFeatureDTO) bool {
		for _, item := range dto.Tasks {
			if item.Key == "T001" && item.Status == task.StatusCompleted {
				return true
			}
		}
		return false
	})
	if items := p.interactionsM.ListByTask(taskIDs["T001"]); len(items) != 0 {
		t.Fatalf("review-less T001 created interactions: %+v", items)
	}

	// T002 默认含 review 节点：执行成功挂起等 REVIEW Interaction
	reviewInteraction := waitForReview(t, p, taskIDs["T002"])
	resp, body = apiRequest(t, "GET", srv.URL+"/api/tasks/"+taskIDs["T002"], nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get T002 = %d %s", resp.StatusCode, body)
	}
	var reviewing apiTaskDTO
	if err := json.Unmarshal(body, &reviewing); err != nil {
		t.Fatal(err)
	}
	if reviewing.DisplayStatus != "WAITING_FOR_REVIEW" || len(reviewing.PendingInteractions) != 1 {
		t.Fatalf("T002 review state = %+v", reviewing)
	}
	resp, body = apiRequest(t, "POST", srv.URL+"/api/interactions/"+reviewInteraction.ID+"/resolve", map[string]any{
		"request_id": "e2e-resolve-1", "response": map[string]any{"decision": "resolved"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resolve T002 = %d %s", resp.StatusCode, body)
	}

	// T003 无 review 节点：上游 COMPLETED 后自动交付，feature 进入 awaiting_finalize
	waitFeature("T002 and T003 completed", func(dto apiFeatureDTO) bool {
		completed := 0
		for _, item := range dto.Tasks {
			if item.Status == task.StatusCompleted {
				completed++
			}
		}
		return completed == 3 && dto.Status == "awaiting_finalize"
	})

	resp, body = apiRequest(t, "POST", srv.URL+"/api/features/"+featureID+"/finalize", nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"status":"done"`) {
		t.Fatalf("finalize = %d %s", resp.StatusCode, body)
	}
	final := getFeature()
	if final.Finalize == nil || final.Finalize.Status != task.FinalizeStatusDone || final.Status != "done" {
		t.Fatalf("final feature = %+v", final)
	}
}
