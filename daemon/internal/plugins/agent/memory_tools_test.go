package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	memory "github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
)

type foregroundToolCompatibilityRetriever struct {
	tasks         []memory.Result
	facts         []memory.Result
	taskCalls     int
	factCalls     int
	query         string
	taskTopK      int
	factTopK      int
	includeClosed bool
}

func (r *foregroundToolCompatibilityRetriever) SearchTasks(_ context.Context, query string, topK int, includeClosed bool) ([]memory.Result, error) {
	r.taskCalls++
	r.query = query
	r.taskTopK = topK
	r.includeClosed = includeClosed
	return r.tasks, nil
}

func (r *foregroundToolCompatibilityRetriever) SearchFacts(_ context.Context, query string, topK int) ([]memory.Result, error) {
	r.factCalls++
	r.query = query
	r.factTopK = topK
	return r.facts, nil
}

func TestMemorySearchToolUsesExplicitHistoryPolicyOnce(t *testing.T) {
	retriever := &foregroundToolCompatibilityRetriever{
		tasks: []memory.Result{{
			Score: 2,
			Task: &memory.Task{
				ID:      "closed-task-1",
				Title:   "Review memory adapter",
				Status:  "closed",
				Summary: "Confirmed foreground compatibility",
			},
		}},
		facts: []memory.Result{{
			Score: 1,
			Fact:  &memory.Fact{Topic: "testing", Content: "Use focused package tests"},
		}},
	}
	client, err := memory.NewClientWithRetriever(t.TempDir(), 0, retriever)
	if err != nil {
		t.Fatalf("NewClientWithRetriever: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	plugin := &AgentPlugin{memory: client}
	tools := plugin.collectToolsWithResources(nil, nil, runtimeagent.ToolCollectionOptions{DisableDefaultTools: true})
	var memorySearch *core.Tool
	for i := range tools {
		if tools[i].Name == "memory_search" {
			memorySearch = &tools[i]
			break
		}
	}
	if memorySearch == nil {
		t.Fatal("memory_search tool was not registered")
	}

	got, err := memorySearch.Execute(context.Background(), map[string]any{"query": "memory adapter", "top_k": float64(4)})
	if err != nil {
		t.Fatalf("memory_search Execute: %v", err)
	}
	for _, want := range []string{
		"- task [closed] Review memory adapter",
		"  Confirmed foreground compatibility",
		"- fact [testing] Use focused package tests",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("memory_search output %q missing %q", got, want)
		}
	}
	if retriever.taskCalls != 1 || retriever.factCalls != 1 {
		t.Errorf("retriever calls = tasks:%d facts:%d, want one each", retriever.taskCalls, retriever.factCalls)
	}
	if retriever.query != "memory adapter" || retriever.taskTopK != 4 || retriever.factTopK != 4 {
		t.Errorf("retrieval request = query:%q taskTopK:%d factTopK:%d, want memory adapter/4/4", retriever.query, retriever.taskTopK, retriever.factTopK)
	}
	if !retriever.includeClosed {
		t.Error("memory_search excluded archived tasks; explicit history lookup must include them")
	}
}

type serviceMemorySearchCall struct {
	actor memory.Actor
	grant memory.RunGrant
	query memory.SearchQuery
}

type serviceMemoryReaderSpy struct {
	calls []serviceMemorySearchCall
	tasks []memory.RunSearchResult
	facts []memory.RunSearchResult
}

func (r *serviceMemoryReaderSpy) SearchRun(_ context.Context, actor memory.Actor, grant memory.RunGrant, query memory.SearchQuery) ([]memory.RunSearchResult, error) {
	r.calls = append(r.calls, serviceMemorySearchCall{actor: actor, grant: grant, query: query})
	for _, category := range query.Categories {
		if category == memory.CategoryTask {
			return r.tasks, nil
		}
	}
	return r.facts, nil
}

func TestMemorySearchToolUsesHistoryIntentAndServiceProjection(t *testing.T) {
	owner := memory.OwnerID("owner-3")
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	actor := memory.Actor{Kind: memory.ActorRun, ID: "run-3"}
	grant := authority.IssueRunGrant("session-3", "incarnation-3", memory.EvidenceSourceACP, true)
	scope := memory.Scope{Kind: memory.ScopeSession, ID: "session-3"}
	access := runtimeagent.RunMemoryAccess{Actor: actor, Grant: grant, Scope: scope, SessionID: "session-3"}
	legacyTaskValue := json.RawMessage(`{"id":"forged-task-id","title":"ignored task title","status":"open","summary":"Preserve historical task details","next_steps":["Keep imported next steps"],"cwd":"private-path","commands":["private-command"],"extra":"private-json"}`)
	legacyFactValue := json.RawMessage(`{"id":"forged-fact-id","topic":"language","content":"ignored fact content","extra":"private-json"}`)
	reader := &serviceMemoryReaderSpy{
		tasks: []memory.RunSearchResult{{Item: memory.Item{
			Owner: owner, ID: "legacy:task:task-21", Category: memory.CategoryTask, Scope: scope,
			Content: "Review adapter source", Value: legacyTaskValue, Status: memory.ItemArchived,
		}}},
		facts: []memory.RunSearchResult{{Item: memory.Item{
			Owner: owner, ID: "legacy:fact:fact-12", Category: memory.CategoryLegacy, Scope: scope,
			Content: "User prefers Go", Value: legacyFactValue, Status: memory.ItemActive,
		}}},
	}
	tool := newMemorySearchTool(reader, access)
	properties, ok := tool.Parameters["properties"].(map[string]any)
	if !ok || len(properties) != 2 {
		t.Fatalf("memory_search properties = %#v, want only query and top_k", tool.Parameters["properties"])
	}
	for _, name := range []string{"query", "top_k"} {
		if _, ok := properties[name]; !ok {
			t.Errorf("memory_search schema missing %q", name)
		}
	}
	for _, forbidden := range []string{"scope", "owner", "session", "actor", "grant"} {
		if _, ok := properties[forbidden]; ok {
			t.Errorf("memory_search schema exposes forbidden property %q", forbidden)
		}
	}
	got, err := tool.Execute(context.Background(), map[string]any{
		"query": "adapter source", "top_k": float64(4),
	})
	if err != nil {
		t.Fatalf("memory_search Execute: %v", err)
	}
	want := "- task [closed] Review adapter source\n" +
		"  Preserve historical task details\n" +
		"- fact [language] User prefers Go\n"
	if got != want {
		t.Errorf("memory_search output changed\n got: %q\nwant: %q", got, want)
	}
	if len(reader.calls) != 2 {
		t.Fatalf("SearchRun calls = %d, want task + non-task reads", len(reader.calls))
	}
	taskCall, factCall := reader.calls[0], reader.calls[1]
	if !hasTaskCategory(taskCall.query.Categories) || !taskCall.query.IncludeHistory || taskCall.query.Limit != 4 {
		t.Errorf("first SearchRun query = %+v, want task history at limit 4", taskCall.query)
	}
	if hasTaskCategory(factCall.query.Categories) || factCall.query.IncludeHistory || factCall.query.Limit != 4 {
		t.Errorf("second SearchRun query = %+v, want active non-task at limit 4", factCall.query)
	}
	for i, call := range reader.calls {
		if call.actor != actor || call.grant != grant || call.query.Scope != scope {
			t.Errorf("SearchRun call %d access = actor:%+v scope:%+v grant:%+v, want host-bound access", i, call.actor, call.query.Scope, call.grant)
		}
		if call.query.Text != "adapter source" {
			t.Errorf("SearchRun call %d text = %q, want adapter source", i, call.query.Text)
		}
	}
}

func TestMemorySearchToolRejectsGrantForDifferentSession(t *testing.T) {
	authority, err := memory.NewAuthority("owner-4")
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	access := runtimeagent.RunMemoryAccess{
		Actor: memory.Actor{Kind: memory.ActorRun, ID: "run-4"},
		Grant: authority.IssueRunGrant("another-session", "incarnation-4", memory.EvidenceSourceACP, true),
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, SessionID: "session-4",
	}
	reader := &serviceMemoryReaderSpy{}
	tool := newMemorySearchTool(reader, access)
	if _, err := tool.Execute(context.Background(), map[string]any{"query": "query"}); !errors.Is(err, memory.ErrUnauthorized) {
		t.Fatalf("memory_search error = %v, want ErrUnauthorized", err)
	}
	if len(reader.calls) != 0 {
		t.Fatalf("SearchRun calls = %d, want no reads for unbound grant", len(reader.calls))
	}
}

func hasTaskCategory(categories []memory.Category) bool {
	for _, category := range categories {
		if category == memory.CategoryTask {
			return true
		}
	}
	return false
}
