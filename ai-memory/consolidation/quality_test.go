package consolidation

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/extractor"
	"github.com/tinguo/goworker/ai-memory/retriever"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
)

func TestSyntheticQualityRecallParityAndSingleBoundedConsolidationCall(t *testing.T) {
	ctx := context.Background()
	legacy, err := memory.NewClient(filepath.Join(t.TempDir(), "legacy"), 10)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	legacyFact := &memory.Fact{
		ID: "fact-go-cli", Content: "Go powers the command line agent", Topic: "implementation language",
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := legacy.AddFact(legacyFact); err != nil {
		t.Fatal(err)
	}
	legacyResults, err := legacy.Search(ctx, "go command line", 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(legacyResults) == 0 || legacyResults[0].Fact == nil || legacyResults[0].Fact.ID != legacyFact.ID {
		t.Fatalf("legacy synthetic recall = %+v; want %q first", legacyResults, legacyFact.ID)
	}

	owner := memory.OwnerID("owner-quality-fixture")
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "service.sqlite"), owner)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	actor := memory.Actor{Kind: memory.ActorOperator, ID: "quality-fixture"}
	serviceItem, err := service.Remember(ctx, actor, memory.ManualInput{
		Key: "implementation-language", Category: memory.CategoryKnowledge,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: "Go powers the command line agent",
	})
	if err != nil {
		t.Fatal(err)
	}
	serviceResults, err := service.Search(ctx, actor, memory.SearchQuery{
		Text: "go command line", Scope: memory.Scope{Kind: memory.ScopeGlobal},
		Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(serviceResults) == 0 || serviceResults[0].ID != serviceItem.ID {
		t.Fatalf("service synthetic recall = %+v; want %q first", serviceResults, serviceItem.ID)
	}

	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"CREATE"}]}`)}
	searcher := &captureSearcher{}
	candidate := typedCandidate("candidate-language", "preference", "response_language", "en", memory.ConsolidationStatement)
	consolidator := New(owner, provider, searcher, testVerifierFor(candidate))
	result, err := consolidator.Consolidate(ctx, memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 73,
		Candidates: []memory.ConsolidationCandidate{candidate},
	})
	if err != nil {
		t.Fatal(err)
	}
	if provider.calls != 1 || searcher.calls != 1 {
		t.Fatalf("consolidation provider/search calls=%d/%d; want one each", provider.calls, searcher.calls)
	}
	if providerRequestMaxTokens(provider.requestJSON) != 73 {
		t.Fatalf("provider allowance missing or changed: %s", provider.requestJSON)
	}
	if len(result.Operations) != 1 || result.Operations[0].Kind != memory.ConsolidationCreate || result.Operations[0].Key != candidate.Field {
		t.Fatalf("synthetic consolidation result = %+v", result)
	}
}

func TestSyntheticExtractionParityAndCallBudget(t *testing.T) {
	legacyProvider := &qualityLegacyProvider{}
	legacyResult, err := memory.NewCheckpointer(legacyProvider, "").Run(context.Background(), []memory.Message{{
		Role: "user", Content: "Please respond in English.",
	}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if legacyProvider.calls != 1 || len(legacyResult.Decisions) != 1 || legacyResult.Decisions[0].Action != memory.DecisionAdd || legacyResult.Decisions[0].Topic != "response language" || !strings.Contains(strings.ToLower(legacyResult.Decisions[0].Content), "english") {
		t.Fatalf("legacy extraction calls=%d result=%+v", legacyProvider.calls, legacyResult)
	}

	serviceProvider := &qualityExtractionProvider{}
	serviceResult, err := extractor.New(serviceProvider).Extract(context.Background(), extractor.EvidenceBatch{
		MaxOutputTokens: 73,
		Statements: []extractor.UserStatement{{
			Alias: "e1", Role: "user", Trusted: true, Text: "Please respond in English.",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if serviceProvider.calls != 1 || serviceProvider.maxOutputTokens != 73 {
		t.Fatalf("service extraction calls=%d output budget=%d; want 1/73", serviceProvider.calls, serviceProvider.maxOutputTokens)
	}
	if len(serviceResult.Assertions) != 1 || serviceResult.Assertions[0].Kind != "preference" ||
		serviceResult.Assertions[0].Field != "response_language" || serviceResult.Assertions[0].Value != "en" {
		t.Fatalf("service extraction result = %+v; want English response-language preference", serviceResult.Assertions)
	}
}

type qualityLegacyProvider struct {
	calls int
}

func (*qualityLegacyProvider) Model() string { return "synthetic-quality" }

func (p *qualityLegacyProvider) Chat(_ context.Context, _ *memory.ChatRequest) (*memory.ChatResponse, error) {
	p.calls++
	return &memory.ChatResponse{
		Choices: []memory.ResponseChoice{{
			Message: memory.Message{Content: `{"tasks":[],"decisions":[{"action":"add","content":"Respond in English","topic":"response language"}]}`},
		}},
	}, nil
}

type qualityExtractionProvider struct {
	calls           int
	maxOutputTokens int
}

func (p *qualityExtractionProvider) Extract(_ context.Context, request extractor.ProviderRequest) ([]byte, error) {
	p.calls++
	p.maxOutputTokens = request.MaxOutputTokens
	return []byte(`{"assertions":[{"kind":"preference","field":"response_language","value":"en","assertion_type":"statement","source_aliases":["e1"]}]}`), nil
}

func providerRequestMaxTokens(encoded []byte) int {
	var request struct {
		MaxOutputTokens int `json:"max_output_tokens"`
	}
	if err := json.Unmarshal(encoded, &request); err != nil {
		return 0
	}
	return request.MaxOutputTokens
}
