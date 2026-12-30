package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const agentManifest = `{"title":"agent feature","cwd":["/tmp"],"tasks":[{"key":"T001","title":"first task","worker":"fake","kind":"general"},{"key":"T002","title":"second task","worker":"fake","kind":"general","depends_on":["T001"]}]}`

func toolByName(t *testing.T, hub *recordingHub, name string) model.Tool {
	t.Helper()
	tool, ok := hub.tools[name]
	if !ok {
		t.Fatalf("tool %q was not registered", name)
	}
	return tool
}

func callAgentTool(t *testing.T, tool model.Tool, args any) (any, error) {
	t.Helper()
	params, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return tool.Handler(&model.Context{Ctx: context.Background()}, params)
}

func TestRegisterFeatureAgentToolsReportsFailure(t *testing.T) {
	calls := 0
	hub := &model.Hub{RegisterTool: func(model.Tool) error {
		calls++
		if calls == 2 {
			return errors.New("registration failed")
		}
		return nil
	}}
	if err := (&DispatcherPlugin{}).registerFeatureAgentTools(hub); err == nil || !strings.Contains(err.Error(), "registration failed") {
		t.Fatalf("registration error = %v", err)
	}
}

func TestDispatcherRegistersFeatureAgentTools(t *testing.T) {
	_, hub := newTestPlugin(t)
	for _, name := range []string{"feature_list", "feature_show", "feature_workers", "feature_preview", "feature_import"} {
		tool := toolByName(t, hub, name)
		if len(tool.Schema) == 0 || tool.Handler == nil {
			t.Errorf("tool %q missing schema or handler", name)
		}
	}
	importTool := toolByName(t, hub, "feature_import")
	if importTool.Metadata["risk_level"] != "critical" || importTool.Metadata["requires_permission"] != "true" {
		t.Fatalf("feature_import metadata = %#v; import must declare critical risk + permission requirement", importTool.Metadata)
	}
	if _, forced := importTool.Metadata["permission_policy"]; forced {
		t.Fatalf("feature_import metadata = %#v; always_hitl would hard-deny dispatch in Auto approval mode", importTool.Metadata)
	}
}

func TestFeaturePreviewToolValidatesWithoutPersisting(t *testing.T) {
	p, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_preview")
	result, err := callAgentTool(t, tool, map[string]any{"manifest": json.RawMessage(agentManifest)})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"agent feature", "2", "1", "fingerprint"} {
		if !strings.Contains(string(encoded), want) {
			t.Errorf("preview result %s missing %q", encoded, want)
		}
	}
	if len(p.featureStore.List()) != 0 || len(p.store.List()) != 0 {
		t.Fatalf("preview persisted records: features=%d tasks=%d", len(p.featureStore.List()), len(p.store.List()))
	}
}

func TestFeatureAgentToolsImportAndQueryFeature(t *testing.T) {
	p, hub := newTestPlugin(t)
	importTool := toolByName(t, hub, "feature_import")
	result, err := callAgentTool(t, importTool, map[string]any{
		"manifest": json.RawMessage(agentManifest), "request_key": "agent-import-1",
	})
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var imported struct {
		ID      string `json:"id"`
		Created bool   `json:"created"`
	}
	if err := json.Unmarshal(encoded, &imported); err != nil {
		t.Fatal(err)
	}
	if !imported.Created || imported.ID == "" || len(p.featureStore.List()) != 1 || len(p.store.List()) != 2 {
		t.Fatalf("import result=%s features=%d tasks=%d", encoded, len(p.featureStore.List()), len(p.store.List()))
	}

	list, err := callAgentTool(t, toolByName(t, hub, "feature_list"), map[string]any{})
	if err != nil || !strings.Contains(string(mustJSON(t, list)), imported.ID) {
		t.Fatalf("list = %s, err=%v", mustJSON(t, list), err)
	}
	show, err := callAgentTool(t, toolByName(t, hub, "feature_show"), map[string]any{"feature_id": imported.ID})
	if err != nil || !strings.Contains(string(mustJSON(t, show)), "T002") {
		t.Fatalf("show = %s, err=%v", mustJSON(t, show), err)
	}
	workers, err := callAgentTool(t, toolByName(t, hub, "feature_workers"), map[string]any{})
	if err != nil || !strings.Contains(string(mustJSON(t, workers)), "fake") {
		t.Fatalf("workers = %s, err=%v", mustJSON(t, workers), err)
	}

	retried, err := callAgentTool(t, importTool, map[string]any{
		"manifest": json.RawMessage(agentManifest), "request_key": "agent-import-1",
	})
	if err != nil || !strings.Contains(string(mustJSON(t, retried)), imported.ID) || len(p.featureStore.List()) != 1 || len(p.store.List()) != 2 {
		t.Fatalf("retry = %s, err=%v", mustJSON(t, retried), err)
	}
}

func TestFeaturePreviewRejectsInvalidManifest(t *testing.T) {
	_, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_preview")
	_, err := callAgentTool(t, tool, map[string]any{"manifest": json.RawMessage(`{"title":"bad","tasks":[]}`)})
	if err == nil || !strings.Contains(err.Error(), "tasks is required") {
		t.Fatalf("preview error = %v, want missing tasks error", err)
	}
}

func TestFeatureShowToolRejectsMissingFeature(t *testing.T) {
	_, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_show")
	for _, args := range []map[string]any{{}, {"feature_id": "feat_missing"}} {
		if _, err := callAgentTool(t, tool, args); err == nil {
			t.Fatalf("show args %#v unexpectedly succeeded", args)
		}
	}
}

func TestFeatureAgentImportRejectsLongRequestKeyAndConflict(t *testing.T) {
	p, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_import")
	if _, err := callAgentTool(t, tool, map[string]any{
		"manifest": json.RawMessage(agentManifest), "request_key": strings.Repeat("k", 129),
	}); err == nil || !strings.Contains(err.Error(), "exceeds 128 bytes") {
		t.Fatalf("long request key error = %v", err)
	}

	if _, err := callAgentTool(t, tool, map[string]any{
		"manifest": json.RawMessage(agentManifest), "request_key": "same-key",
	}); err != nil {
		t.Fatal(err)
	}
	changedManifest := strings.Replace(agentManifest, "agent feature", "changed feature", 1)
	if _, err := callAgentTool(t, tool, map[string]any{
		"manifest": json.RawMessage(changedManifest), "request_key": "same-key",
	}); err == nil || !strings.Contains(err.Error(), "idempotency_conflict") {
		t.Fatalf("conflicting request error = %v", err)
	}
	if len(p.featureStore.List()) != 1 || len(p.store.List()) != 2 {
		t.Fatalf("conflict changed records: features=%d tasks=%d", len(p.featureStore.List()), len(p.store.List()))
	}
}

func TestFeatureToolsRejectMalformedAndOversizedParams(t *testing.T) {
	_, hub := newTestPlugin(t)
	tool := toolByName(t, hub, "feature_preview")
	for _, params := range [][]byte{
		[]byte(`{"manifest":{"title":"ok","tasks":[{"key":"T1","title":"a","kind":"general"}]}} {}`),
		make([]byte, (1<<20)+1),
	} {
		if _, err := tool.Handler(&model.Context{Ctx: context.Background()}, params); err == nil {
			t.Fatalf("parameters of length %d unexpectedly succeeded", len(params))
		}
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
