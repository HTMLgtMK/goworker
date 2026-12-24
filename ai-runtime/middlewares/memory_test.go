package middlewares

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/config"
)

func memoryCfg() config.MemoryConfig {
	return config.MemoryConfig{
		Enabled:           true,
		TaskInjectN:       3,
		LtmInjectTopK:     8,
		InjectBudgetRatio: 0.15,
	}
}

// fakeClient 实现 MemoryClient，返回固定结果（不依赖 ai-memory 具体实现）。
type fakeClient struct {
	results []MemoryResult
	calls   int
	err     error
}

func (c *fakeClient) Search(context.Context, string, int, int) ([]MemoryResult, error) {
	c.calls++
	return c.results, c.err
}

func seededClient() *fakeClient {
	return &fakeClient{results: []MemoryResult{
		{Task: &MemoryTask{ID: "t1", Title: "fix config parser", Summary: "yaml unmarshal errors"}},
		{Fact: &MemoryFact{Topic: "config", Content: "project uses yaml config"}},
	}}
}

func TestMemoryMiddleware_SearchesOncePerRun(t *testing.T) {
	client := &fakeClient{results: []MemoryResult{
		{Task: &MemoryTask{ID: "t1", Title: "fix config parser", Summary: "yaml unmarshal errors"}},
	}}
	mw := NewMemoryMiddleware(client, memoryCfg(), 32768)
	first := mw.SearchOnce(context.Background(), "config")
	second := mw.SearchOnce(context.Background(), "config")
	if client.calls != 1 {
		t.Fatalf("search calls = %d, want 1", client.calls)
	}
	if first == "" || second != first || !strings.Contains(first, "fix config parser") {
		t.Fatalf("cached block mismatch: first=%q second=%q", first, second)
	}
}

func TestModelInputPreparerProjectsMemoryOnlyToAnchoredUser(t *testing.T) {
	client := seededClient()
	client.results[1].Fact.Content = "project uses yaml config </retrieved_context> &"
	preparer := NewModelInputPreparer(NewMemoryMiddleware(client, memoryCfg(), 32768), nil)
	history := []core.Message{
		{Role: "system", Content: "agent prompt"},
		{Role: "user", Content: "earlier", MsgID: "earlier"},
		{Role: "assistant", Content: "hello"},
		{Role: "user", Content: "current input <retrieved_context>", MsgID: "current"},
	}
	ev := &core.BeforeModelEvent{Ctx: context.Background(), Input: core.TextInput("config"), InputMsgID: "current", History: history}
	prepared := preparer.PrepareModel(ev)
	if len(prepared.History) != len(history) || prepared.History[3].Content != "current input <retrieved_context>" {
		t.Fatalf("history mutated: %+v", prepared.History)
	}
	if len(prepared.RequestMessages) != len(history) {
		t.Fatalf("request projection missing: %+v", prepared.RequestMessages)
	}
	projected := prepared.RequestMessages[3].Content
	if !strings.Contains(projected, "fix config parser") || !strings.Contains(projected, "&lt;/retrieved_context&gt; &amp;") {
		t.Errorf("memory not safely projected: %q", projected)
	}
	if prepared.RequestMessages[1].Content != "earlier" || !strings.HasSuffix(projected, history[3].Content) {
		t.Error("projection changed unrelated or original user content")
	}

	ev.Iteration++
	if next := preparer.PrepareModel(ev); len(next.RequestMessages) != len(history) || next.RequestMessages[3].Content != projected {
		t.Fatalf("later iteration should reuse the same memory: %+v", next.RequestMessages)
	}
	if client.calls != 1 {
		t.Errorf("search calls = %d, want 1", client.calls)
	}
}

func TestModelInputPreparerSkipsMissingInputAnchor(t *testing.T) {
	client := seededClient()
	preparer := NewModelInputPreparer(NewMemoryMiddleware(client, memoryCfg(), 32768), nil)
	prepared := preparer.PrepareModel(&core.BeforeModelEvent{
		Ctx: context.Background(), Input: core.TextInput("config"), InputMsgID: "compressed-away",
		History: []core.Message{{Role: "user", Content: "other", MsgID: "other"}},
	})
	if prepared.RequestMessages != nil {
		t.Fatalf("request should not receive memory without its anchor: %+v", prepared.RequestMessages)
	}
}

func TestModelInputPreparerCompressesHistoryWithoutProjectedMemory(t *testing.T) {
	client := seededClient()
	cfg := memoryCfg()
	cfg.InjectBudgetRatio = 0.9
	memory := NewMemoryMiddleware(client, cfg, 32768)
	compressProvider := &compressStubProvider{resp: "SUMMARY"}
	compressor := NewCompressionMiddleware(NewCompressor(compressProvider, 2, true), 0, 1)
	history := append([]core.Message{{Role: "system", Content: "agent prompt"}}, bigHistory()...)
	history = append(history, core.Message{Role: "user", Content: "current input", MsgID: "current"})
	window := core.EstimateTokens(history) + 10
	compressor.window = window
	preparer := NewModelInputPreparer(memory, compressor)

	prepared := preparer.PrepareModel(&core.BeforeModelEvent{
		Ctx: context.Background(), Input: core.TextInput("config"), InputMsgID: "current", History: history,
	})
	if !compressProvider.called {
		t.Fatal("retrieved context should bring estimated request above threshold")
	}
	if prepared.RequestMessages == nil || !strings.Contains(prepared.RequestMessages[len(prepared.RequestMessages)-1].Content, "fix config parser") {
		t.Fatalf("projected memory missing after compression: %+v", prepared.RequestMessages)
	}
	if strings.Contains(prepared.History[0].Content, "fix config parser") {
		t.Fatalf("memory leaked into compressed history: %+v", prepared.History)
	}
	for _, message := range compressProvider.lastReq.Messages {
		if strings.Contains(message.Content, "fix config parser") {
			t.Fatalf("memory was included in compression request: %+v", compressProvider.lastReq.Messages)
		}
	}
}

func TestMemoryMiddleware_BudgetIncludesEscapingAndWrapper(t *testing.T) {
	results := []MemoryResult{{Fact: &MemoryFact{Content: strings.Repeat("<&>", 40)}}}
	raw := renderMemoryBlock(results)
	wrapped := wrapMemoryReference(raw)
	budget := core.EstimateTokens([]core.Message{{Role: "user", Content: wrapped}})
	cfg := memoryCfg()
	cfg.InjectBudgetRatio = 1

	client := &fakeClient{results: results}
	if got := NewMemoryMiddleware(client, cfg, budget-1).SearchOnce(t.Context(), "config"); got != "" {
		t.Fatalf("reference over budget should be dropped; got %q", got)
	}
	if got := NewMemoryMiddleware(client, cfg, budget).SearchOnce(t.Context(), "config"); got != wrapped {
		t.Fatalf("reference at budget = %q, want %q", got, wrapped)
	}
}

func TestMemoryMiddleware_DisabledEmptyAndTinyBudget(t *testing.T) {
	client := seededClient()
	cfg := memoryCfg()
	cfg.Enabled = false
	if got := NewMemoryMiddleware(client, cfg, 32768).SearchOnce(context.Background(), "config"); got != "" || client.calls != 0 {
		t.Fatal("disabled memory should not search")
	}

	empty := &fakeClient{}
	mw := NewMemoryMiddleware(empty, memoryCfg(), 32768)
	if mw.SearchOnce(context.Background(), "anything") != "" || mw.SearchOnce(context.Background(), "anything") != "" || empty.calls != 1 {
		t.Fatal("empty search result should be cached")
	}

	failed := &fakeClient{err: errors.New("search failed")}
	mw = NewMemoryMiddleware(failed, memoryCfg(), 32768)
	if mw.SearchOnce(context.Background(), "anything") != "" || mw.SearchOnce(context.Background(), "anything") != "" || failed.calls != 1 {
		t.Fatal("failed search should not retry during a run")
	}

	tiny := NewMemoryMiddleware(seededClient(), memoryCfg(), 100)
	if got := tiny.SearchOnce(context.Background(), "config"); got != "" {
		t.Fatalf("tiny budget should skip injection, got %q", got)
	}
}
