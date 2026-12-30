package dispatcher

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-dispatch/task"
)

type featureConsoleReporter struct {
	updates  []protocol.SessionUpdateBody
	messages []string
}

func (r *featureConsoleReporter) Update(_ string, body protocol.SessionUpdateBody) {
	r.updates = append(r.updates, body)
}

func (r *featureConsoleReporter) MessageChunk(_ string, text string) {
	r.messages = append(r.messages, text)
}

func (r *featureConsoleReporter) RequestPermission(context.Context, string, protocol.PermissionRequest) (string, error) {
	return "", nil
}

func TestFeatureTaskOwnershipAppearsInTaskCatalog(t *testing.T) {
	p, _ := newTestPlugin(t)
	feature := task.Feature{
		ID: "feat_catalog", Title: "Catalog", ImportState: "complete",
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_feature_catalog"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{
		ID: "task_feature_catalog", Source: "feature", Kind: task.KindGeneral, Status: task.StatusQueued,
		FeatureID: feature.ID, Key: "T001", Worker: "fake", Prompt: "feature task",
	}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	standalone := &task.Task{ID: "task_standalone", Kind: task.KindGeneral, Status: task.StatusQueued, Prompt: "legacy task"}
	if err := p.store.Add(standalone); err != nil {
		t.Fatal(err)
	}
	ingress := &acpIngress{plugin: p}
	ingress.SetSession("session_catalog", t.TempDir())
	reporter := &featureConsoleReporter{}
	if _, err := ingress.Run(context.Background(), "session_catalog", "--console/orchestration/tasks", reporter); err != nil {
		t.Fatal(err)
	}
	var payload struct {
		SessionUpdate string                  `json:"sessionUpdate"`
		Tasks         []consoleTaskSummaryDTO `json:"tasks"`
	}
	if err := json.Unmarshal(reporter.updates[0].Raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.SessionUpdate != "goworker_orchestration_task_list" || len(payload.Tasks) != 1 {
		t.Fatalf("task catalog = %+v", payload)
	}
	if payload.Tasks[0].FeatureID != feature.ID || payload.Tasks[0].FeatureTaskKey != child.Key {
		t.Fatalf("task ownership payload = %+v", payload.Tasks[0])
	}
	if _, err := ingress.Run(context.Background(), "session_catalog", "--console/task "+standalone.ID, &featureConsoleReporter{}); err == nil {
		t.Fatal("standalone task detail was accepted")
	}
}

func TestFeatureConsolePayloadsAndRoleActions(t *testing.T) {
	p, _ := newTestPlugin(t)
	featureID := "feat_console"
	now := time.Date(2026, time.December, 22, 12, 0, 0, 0, time.UTC)
	feature := task.Feature{
		ID: featureID, Title: "Reviewable feature", Source: "specs/example/tasks.md", ImportState: "complete",
		Keys:  []string{"T001", "T002", "T003"},
		Tasks: map[string]string{"T001": "task_done", "T002": "task_review", "T003": "task_blocked"},
		Manifest: []task.FeatureTask{
			{Key: "T001", Title: "Merged task", Kind: task.KindCode, Worker: "fake"},
			{Key: "T002", Title: "Review task", Kind: task.KindCode, Worker: "fake", DependsOn: []string{"T001"}},
			{Key: "T003", Title: "Blocked task", Kind: task.KindGeneral, Worker: "fake", DependsOn: []string{"T002"}},
		},
		CreatedAt: now, UpdatedAt: now,
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	for _, definition := range feature.Manifest {
		status := task.StatusQueued
		commits := []string(nil)
		diffStat := ""
		blockedReason := ""
		if definition.Key == "T001" {
			status = task.StatusCompleted
		}
		if definition.Key == "T002" {
			status = task.StatusRunning
			commits = []string{"abc123 implement review task"}
			diffStat = "2 files changed, 8 insertions(+), 1 deletion(-)"
		}
		if definition.Key == "T003" {
			blockedReason = "等待 T002"
		}
		child := &task.Task{
			ID: feature.Tasks[definition.Key], Source: "feature", FeatureID: featureID, Key: definition.Key,
			DependsOn: definition.DependsOn, Kind: definition.Kind, Prompt: definition.Title,
			Worker: definition.Worker, Status: task.StatusQueued, CreatedAt: now, UpdatedAt: now,
			Commits: commits, DiffStat: diffStat, BlockedReason: blockedReason,
		}
		if err := p.store.Add(child); err != nil {
			t.Fatal(err)
		}
		if definition.Key == "T002" {
			seedPendingReview(t, p, child.ID)
			stored, _ := p.store.Get(child.ID)
			stored.Commits = commits
			stored.DiffStat = diffStat
			if err := p.store.Update(&stored); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if status != task.StatusQueued {
			child.Status = status
			if err := p.store.Update(child); err != nil {
				t.Fatal(err)
			}
		}
	}

	h := &acpIngress{plugin: p}
	h.SetSession("session_console", t.TempDir())
	viewerMeta := map[string]json.RawMessage{"goworker": json.RawMessage(`{"role":"viewer"}`)}
	h.SetSessionMetadata("session_console", viewerMeta)

	for _, tc := range []struct {
		prompt string
		kind   string
	}{
		{prompt: "--console/features", kind: "goworker_feature_list"},
		{prompt: "--console/feature " + featureID, kind: "goworker_feature_console"},
		{prompt: "--console/feature-diff " + featureID, kind: "goworker_feature_diff"},
	} {
		reporter := &featureConsoleReporter{}
		if _, err := h.Run(context.Background(), "session_console", tc.prompt, reporter); err != nil {
			t.Fatalf("Run(%s): %v", tc.prompt, err)
		}
		if len(reporter.updates) != 1 {
			t.Fatalf("%s updates = %d", tc.kind, len(reporter.updates))
		}
		var payload map[string]any
		if err := json.Unmarshal(reporter.updates[0].Raw, &payload); err != nil {
			t.Fatalf("decode %s: %v", tc.kind, err)
		}
		if payload["sessionUpdate"] != tc.kind || payload["version"] != float64(1) {
			t.Fatalf("%s payload header = %#v", tc.kind, payload)
		}
		if tc.kind == "goworker_feature_diff" {
			if payload["state"] != "pending" {
				t.Fatalf("active feature diff state = %#v", payload["state"])
			}
		}
		if tc.kind == "goworker_feature_list" {
			features, ok := payload["features"].([]any)
			if !ok || len(features) != 1 {
				t.Fatalf("feature list = %#v", payload["features"])
			}
			counts := features[0].(map[string]any)["counts"].(map[string]any)
			if counts["done"] != float64(1) || counts["review"] != float64(1) || counts["pending"] != float64(1) {
				t.Fatalf("feature list counts = %#v", counts)
			}
		}
		if tc.kind == "goworker_feature_console" {
			featurePayload, ok := payload["feature"].(map[string]any)
			if !ok {
				t.Fatalf("feature payload = %#v", payload["feature"])
			}
			if actions, ok := featurePayload["allowed_actions"].([]any); !ok || len(actions) != 0 {
				t.Fatalf("viewer allowed_actions = %#v", featurePayload["allowed_actions"])
			}
			tasks, ok := featurePayload["tasks"].([]any)
			if !ok || len(tasks) != 3 {
				t.Fatalf("feature tasks = %#v", featurePayload["tasks"])
			}
			var rootTask, reviewTask map[string]any
			for _, raw := range tasks {
				item := raw.(map[string]any)
				if item["key"] == "T001" {
					rootTask = item
				}
				if item["key"] == "T002" {
					reviewTask = item
				}
			}
			if rootTask == nil {
				t.Fatal("root task is missing from feature console")
			}
			if dependencies, ok := rootTask["depends_on"].([]any); !ok || len(dependencies) != 0 {
				t.Fatalf("root task dependencies = %#v, want empty array", rootTask["depends_on"])
			}
			if reviewTask == nil || reviewTask["diff_stat"] != "2 files changed, 8 insertions(+), 1 deletion(-)" {
				t.Fatalf("review task projection = %#v", reviewTask)
			}
			blockedTask := tasks[2].(map[string]any)
			if blockedTask["blocked_reason"] != "等待 T002" {
				t.Fatalf("blocked task projection = %#v", blockedTask)
			}
			commits, ok := reviewTask["commits"].([]any)
			if !ok || len(commits) != 1 || !strings.Contains(commits[0].(string), "abc123") {
				t.Fatalf("review commits = %#v", reviewTask["commits"])
			}
			if len(featurePayload["dag"].([]any)) != 2 {
				t.Fatalf("dag edges = %#v", featurePayload["dag"])
			}
		}
	}

	h.SetSessionMetadata("session_console", map[string]json.RawMessage{"goworker": json.RawMessage(`{"role":"operator"}`)})
	reporter := &featureConsoleReporter{}
	if _, err := h.Run(context.Background(), "session_console", "--console/feature "+featureID, reporter); err != nil {
		t.Fatal(err)
	}
	var operator map[string]any
	if err := json.Unmarshal(reporter.updates[0].Raw, &operator); err != nil {
		t.Fatal(err)
	}
	featurePayload := operator["feature"].(map[string]any)
	tasks := featurePayload["tasks"].([]any)
	for _, raw := range tasks {
		item := raw.(map[string]any)
		if item["key"] == "T002" {
			actions := item["allowed_actions"].([]any)
			if !containsAction(actions, "resolve") || !containsAction(actions, "reject") {
				t.Fatalf("operator review actions = %#v", actions)
			}
			return
		}
	}
	t.Fatal("review task is missing from operator payload")
}

func TestOrchestrationActionsAreFeatureScopedAndOperatorOnly(t *testing.T) {
	p, _ := newTestPlugin(t)
	feature := task.Feature{
		ID: "feat_action", Title: "Action feature", ImportState: "complete",
		Keys: []string{"T001"}, Tasks: map[string]string{"T001": "task_action"},
	}
	if err := p.featureStore.Add(&feature); err != nil {
		t.Fatal(err)
	}
	child := &task.Task{ID: "task_action", Source: "feature", FeatureID: feature.ID, Key: "T001", Kind: task.KindGeneral, Status: task.StatusQueued}
	if err := p.store.Add(child); err != nil {
		t.Fatal(err)
	}
	setTaskStatus(t, p, child, task.StatusRunning)
	seedPendingReview(t, p, child.ID)

	ingress := &acpIngress{plugin: p}
	ingress.SetSession("operator", t.TempDir())
	ingress.SetSessionMetadata("operator", map[string]json.RawMessage{"goworker": json.RawMessage(`{"role":"operator"}`)})
	ingress.SetSession("viewer", t.TempDir())
	ingress.SetSessionMetadata("viewer", map[string]json.RawMessage{"goworker": json.RawMessage(`{"role":"viewer"}`)})

	validAction := `{"feature_id":"feat_action","action":"resolve","task_key":"T001"}`
	if _, err := ingress.Run(context.Background(), "viewer", "--orchestration/action "+validAction, &featureConsoleReporter{}); err == nil || !strings.Contains(err.Error(), "operator role required") {
		t.Fatalf("viewer action error = %v", err)
	}
	for _, payload := range []string{
		`{"feature_id":"feat_action","action":"resolve","task_key":"task_action"}`,
		`{"feature_id":"feat_missing","action":"resolve","task_key":"T001"}`,
		`{"feature_id":"feat_action","action":"complete","task_key":"T001"}`,
	} {
		if _, err := ingress.Run(context.Background(), "operator", "--orchestration/action "+payload, &featureConsoleReporter{}); err == nil {
			t.Errorf("action %s was accepted", payload)
		}
	}
	if _, err := ingress.Run(context.Background(), "operator", "ordinary task submission", &featureConsoleReporter{}); err == nil {
		t.Fatal("ordinary free-text task submission was accepted")
	}
	for _, prompt := range []string{"--detach task", "--ls", "--status task_action", "--review task_action", "--events task_action", "--approve task_action", "--complete task_action", "--reject task_action", "--cancel task_action", "--console/tasks"} {
		if _, err := ingress.Run(context.Background(), "operator", prompt, &featureConsoleReporter{}); err == nil {
			t.Errorf("legacy directive %q was accepted", prompt)
		}
	}

	if _, err := ingress.Run(context.Background(), "operator", "--orchestration/action "+validAction, &featureConsoleReporter{}); err != nil {
		t.Fatalf("valid feature action: %v", err)
	}
	updated, ok := p.store.Get(child.ID)
	if !ok || updated.Status != task.StatusCompleted {
		t.Fatalf("resolved task = %+v, found=%t", updated, ok)
	}
}

func containsAction(actions []any, want string) bool {
	for _, action := range actions {
		if action == want {
			return true
		}
	}
	return false
}
