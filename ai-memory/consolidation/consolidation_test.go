package consolidation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	memory "github.com/tinguo/goworker/ai-memory"
)

const (
	legacyBodySecret    = "LEGACY_MEMORY_BODY_SECRET_42ac"
	managedBodySecret   = "MANAGED_MEMORY_BODY_SECRET_17bd"
	candidateBodySecret = "CANDIDATE_BODY_SECRET_9e31"
	legacyIDSecret      = "legacy-private-id-42ac"
	managedIDSecret     = "managed-private-id-17bd"
	targetIDSecret      = "typed-target-private-id-9e31"
	legacyKeySecret     = "legacy-private-key-42ac"
	managedKeySecret    = "managed-private-key-17bd"
)

type captureProvider struct {
	calls       int
	requestJSON []byte
	response    []byte
}

func (p *captureProvider) Consolidate(_ context.Context, request ProviderRequest) ([]byte, error) {
	p.calls++
	encoded, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	p.requestJSON = append([]byte(nil), encoded...)
	return append([]byte(nil), p.response...), nil
}

type captureSearcher struct {
	calls   int
	query   memory.SearchQuery
	results []memory.Item
}

func (s *captureSearcher) Search(_ context.Context, query memory.SearchQuery) ([]memory.Item, error) {
	s.calls++
	s.query = query
	return append([]memory.Item(nil), s.results...), nil
}

func TestConsolidateRejectsCandidateCountOverLimitBeforeEgress(t *testing.T) {
	candidates := make([]memory.ConsolidationCandidate, 129)
	for i := range candidates {
		candidates[i] = typedCandidate(fmt.Sprintf("candidate-%d", i), "preference", "response_language", "en", memory.ConsolidationStatement)
	}
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	searcher := &captureSearcher{}
	service := New("owner-1", provider, searcher)

	_, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32, Candidates: candidates,
	})
	if err == nil {
		t.Fatal("Consolidate() error = nil; want candidate-count limit rejection")
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d; want 0 for oversized batch", provider.calls)
	}
	if searcher.calls != 0 {
		t.Fatalf("search calls = %d; want 0 for oversized batch", searcher.calls)
	}
}

func TestConsolidateRejectsInvalidProviderProposals(t *testing.T) {
	tests := []struct {
		name     string
		response string
	}{
		{
			name:     "model cannot invent a canonical key",
			response: `{"operations":[{"candidate_alias":"c1","operation":"CREATE","key":"model-invented-key"}]}`,
		},
		{
			name:     "model cannot assign authority",
			response: `{"operations":[{"candidate_alias":"c1","operation":"UPDATE","authority":"operator","target_alias":"t1"}]}`,
		},
		{
			name:     "unknown candidate alias",
			response: `{"operations":[{"candidate_alias":"invented","operation":"NOOP"}]}`,
		},
		{
			name:     "unknown target alias",
			response: `{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"invented"}]}`,
		},
		{
			name:     "missing candidate disposition",
			response: `{"operations":[]}`,
		},
		{
			name:     "create cannot target an existing record",
			response: `{"operations":[{"candidate_alias":"c1","operation":"CREATE","target_alias":"t1"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := &captureProvider{response: []byte(tt.response)}
			searcher := &captureSearcher{results: []memory.Item{typedPreference("typed-target-id", "en", 3)}}
			service := New("owner-1", provider, searcher)
			batch := memory.ConsolidationBatch{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
				Candidates: []memory.ConsolidationCandidate{
					typedCandidate("candidate-private-id", "preference", "response_language", "zh", memory.ConsolidationCorrection),
				},
			}

			_, err := service.Consolidate(context.Background(), batch)
			if !errors.Is(err, ErrInvalidProviderOutput) {
				t.Fatalf("Consolidate() error = %v; want ErrInvalidProviderOutput", err)
			}
			if provider.calls != 1 {
				t.Fatalf("provider calls = %d; want 1 before validating response", provider.calls)
			}
		})
	}
}

func TestConsolidateOmitsUnverifiedAndUnsupportedCandidates(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"NOOP","target_alias":"t1"}]}`)}
	searcher := &captureSearcher{results: []memory.Item{typedPreference("typed-target-id", "en", 3)}}
	service := New("owner-1", provider, searcher)

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("candidate-private-id", "preference", "response_language", "en", memory.ConsolidationStatement),
			typedCandidate("unverified-id", "preference", "response_language", "en", memory.ConsolidationUnverified),
			typedCandidate("unsupported-id", "knowledge", "free_form_body", candidateBodySecret, memory.ConsolidationStatement),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d; want 1 for the eligible candidate", provider.calls)
	}
	if !bytes.Contains(provider.requestJSON, []byte(`"alias":"c1"`)) {
		t.Fatalf("provider request lacks the projected candidate alias c1: %s", provider.requestJSON)
	}
	for _, excluded := range []string{"unverified-id", "unsupported-id", "candidate-private-id", candidateBodySecret, "authority"} {
		if bytes.Contains(provider.requestJSON, []byte(excluded)) {
			t.Errorf("provider request contains excluded candidate data %q: %s", excluded, provider.requestJSON)
		}
	}
	if len(result.Operations) != 1 || result.Operations[0].CandidateID != "candidate-private-id" {
		t.Fatalf("operations = %+v; want host-resolved candidate ID", result.Operations)
	}
}

func TestConsolidateDoesNotCallProviderWhenNothingProjects(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	searcher := &captureSearcher{}
	service := New("owner-1", provider, searcher)

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("unverified-id", "preference", "response_language", "en", memory.ConsolidationUnverified),
			typedCandidate("unsupported-id", "preference", "response_language", "xx", memory.ConsolidationStatement),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v; want empty successful result", err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d; want 0 when no candidate projects", provider.calls)
	}
	if searcher.calls != 0 {
		t.Fatalf("search calls = %d; want 0 when no candidate projects", searcher.calls)
	}
	if len(result.Operations) != 0 || len(result.Context) != 0 {
		t.Fatalf("result = %+v; want no operations or context", result)
	}
}

func TestConsolidateProposesDuplicateTypedCorrectionSupersedeTaskAndConflict(t *testing.T) {
	tests := []struct {
		name              string
		candidate         memory.ConsolidationCandidate
		response          string
		want              memory.ConsolidationOperation
		wantID            memory.ItemID
		wantAssertionType string
		wantCategory      memory.Category
	}{
		{
			name:              "duplicate is a no-op",
			candidate:         typedCandidate("duplicate-id", "preference", "response_language", "en", memory.ConsolidationStatement),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"NOOP","target_alias":"t1"}]}`,
			want:              memory.ConsolidationNoop,
			wantID:            "duplicate-id",
			wantAssertionType: "statement",
			wantCategory:      memory.CategoryPreference,
		},
		{
			name:              "verified typed correction updates its current slot",
			candidate:         typedCandidate("correction-id", "preference", "response_language", "zh", memory.ConsolidationCorrection),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"t1"}]}`,
			want:              memory.ConsolidationUpdate,
			wantID:            "correction-id",
			wantAssertionType: "correction",
			wantCategory:      memory.CategoryPreference,
		},
		{
			name:              "verified correction can supersede the prior item",
			candidate:         typedCandidate("supersede-id", "preference", "response_language", "zh", memory.ConsolidationCorrection),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"SUPERSEDE","target_alias":"t1"}]}`,
			want:              memory.ConsolidationSupersede,
			wantID:            "supersede-id",
			wantAssertionType: "correction",
			wantCategory:      memory.CategoryPreference,
		},
		{
			name:              "verified task event closes its matching task",
			candidate:         taskCandidate("task-candidate-id", "task-verified-id", "closed"),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"t1"}]}`,
			want:              memory.ConsolidationUpdate,
			wantID:            "task-candidate-id",
			wantAssertionType: "task_event",
			wantCategory:      memory.CategoryTask,
		},
		{
			name:              "ambiguous conflict is deferred",
			candidate:         typedCandidate("ambiguous-id", "preference", "response_language", "zh", memory.ConsolidationStatement),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"DEFER_CONFLICT","target_alias":"t1"}]}`,
			want:              memory.ConsolidationDeferConflict,
			wantID:            "ambiguous-id",
			wantAssertionType: "statement",
			wantCategory:      memory.CategoryPreference,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := &captureProvider{response: []byte(tt.response)}
			target := typedPreference("typed-target-id", "en", 3)
			if tt.candidate.Kind == "task" {
				target = typedTask("task-verified-id", "open", 4)
			}
			searcher := &captureSearcher{results: []memory.Item{target}}
			service := New("owner-1", provider, searcher)

			result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
				Candidates: []memory.ConsolidationCandidate{tt.candidate},
			})
			if err != nil {
				t.Fatalf("Consolidate() error = %v", err)
			}
			if provider.calls != 1 {
				t.Fatalf("provider calls = %d; want 1", provider.calls)
			}
			if searcher.calls != 1 {
				t.Fatalf("search calls = %d; want 1", searcher.calls)
			}
			assertDerivedSearchQuery(t, searcher.query, tt.candidate, tt.wantCategory)
			if !bytes.Contains(provider.requestJSON, []byte(`"assertion_type":"`+tt.wantAssertionType+`"`)) {
				t.Errorf("provider request does not project assertion type %q: %s", tt.wantAssertionType, provider.requestJSON)
			}
			for _, hostOnly := range []string{tt.candidate.ID, string(target.ID), `"revision"`} {
				if bytes.Contains(provider.requestJSON, []byte(hostOnly)) {
					t.Errorf("provider request contains host-only value %q: %s", hostOnly, provider.requestJSON)
				}
			}
			if tt.candidate.Kind == "task" {
				if !bytes.Contains(provider.requestJSON, []byte(`"alias":"t1"`)) || bytes.Contains(provider.requestJSON, []byte("task-verified-id")) {
					t.Errorf("provider request must use a local task alias, not its stable ID: %s", provider.requestJSON)
				}
			}
			if len(result.Operations) != 1 {
				t.Fatalf("operations = %+v; want one proposal", result.Operations)
			}
			proposal := result.Operations[0]
			if proposal.CandidateID != tt.wantID || proposal.Kind != tt.want {
				t.Fatalf("proposal = %+v; want candidate %q operation %q", proposal, tt.wantID, tt.want)
			}
			if proposal.TargetID != target.ID {
				t.Errorf("proposal target ID = %q; want host-resolved target %q", proposal.TargetID, target.ID)
			}
			if len(result.Context) != 1 || result.Context[0].ItemID != target.ID || result.Context[0].Revision != target.Revision {
				t.Errorf("context = %+v; want target ID and revision", result.Context)
			}
		})
	}
}

func TestConsolidateProviderPayloadContainsOnlyTypedProjections(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"NOOP","target_alias":"t1"}]}`)}
	searcher := &captureSearcher{results: []memory.Item{
		{
			Owner: "owner-1", ID: legacyIDSecret, Key: legacyKeySecret,
			Category: memory.CategoryLegacy, Scope: memory.Scope{Kind: memory.ScopeGlobal},
			Content: legacyBodySecret, Status: memory.ItemActive, Revision: 1,
		},
		{
			Owner: "owner-1", ID: managedIDSecret, Key: managedKeySecret,
			Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal},
			Content: managedBodySecret, Status: memory.ItemActive, Revision: 2,
		},
		{
			Owner: "owner-1", ID: targetIDSecret, Key: "response_language",
			Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal},
			Content: managedBodySecret, Value: json.RawMessage(`"en"`), Status: memory.ItemActive, Revision: 3,
		},
	}}
	service := New("owner-1", provider, searcher)

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("candidate-private-id", "preference", "response_language", "en", memory.ConsolidationStatement),
			typedCandidate("candidate-body-id", "knowledge", "free_form_body", candidateBodySecret, memory.ConsolidationStatement),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	if searcher.calls != 1 {
		t.Fatalf("search calls = %d; want 1", searcher.calls)
	}
	assertDerivedSearchQuery(t, searcher.query, typedCandidate("candidate-private-id", "preference", "response_language", "en", memory.ConsolidationStatement), memory.CategoryPreference)
	if strings.Contains(searcher.query.Text, candidateBodySecret) || strings.Contains(searcher.query.Text, "free_form_body") {
		t.Errorf("derived search text contains unsupported candidate data: %q", searcher.query.Text)
	}
	if len(provider.requestJSON) == 0 {
		t.Fatal("provider request was not captured")
	}
	for _, secret := range []string{
		legacyBodySecret, managedBodySecret, candidateBodySecret,
		legacyIDSecret, managedIDSecret, targetIDSecret,
		legacyKeySecret, managedKeySecret, "candidate-private-id", "candidate-body-id",
	} {
		if bytes.Contains(provider.requestJSON, []byte(secret)) {
			t.Errorf("provider request contains excluded data %q: %s", secret, provider.requestJSON)
		}
	}
	for _, required := range []string{`"alias":"c1"`, `"alias":"t1"`, `"response_language"`, `"en"`, `"assertion_type":"statement"`} {
		if !bytes.Contains(provider.requestJSON, []byte(required)) {
			t.Errorf("provider request lacks typed projection %q: %s", required, provider.requestJSON)
		}
	}
	if bytes.Contains(provider.requestJSON, []byte(`"authority"`)) {
		t.Errorf("provider request contains host-only authority: %s", provider.requestJSON)
	}
	if len(result.Context) != 1 || result.Context[0].ItemID != targetIDSecret {
		t.Errorf("context = %+v; want host-local context for the eligible typed target", result.Context)
	}
}

func TestConsolidateCapsRetrievedTargetContext(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"t1"}]}`)}
	targets := make([]memory.Item, 21)
	for i := range targets {
		targets[i] = typedTask(memory.ItemID(fmt.Sprintf("task-%d", i)), "open", memory.Revision(i+1))
	}
	searcher := &captureSearcher{results: targets}
	service := New("owner-1", provider, searcher)

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{taskCandidate("candidate-1", "task-0", "closed")},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	var request ProviderRequest
	if err := json.Unmarshal(provider.requestJSON, &request); err != nil {
		t.Fatalf("decode captured provider request: %v", err)
	}
	if got := len(request.Targets); got != 20 {
		t.Fatalf("provider target count = %d; want capped at 20", got)
	}
	if got := len(result.Context); got != 20 {
		t.Fatalf("result context count = %d; want all 20 projected targets", got)
	}
}

func TestConsolidateRejectsMissingOutputTokenAllowanceWithoutProviderCall(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	service := New("owner-1", provider, &captureSearcher{})

	_, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal},
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("candidate-1", "preference", "response_language", "en", memory.ConsolidationStatement),
		},
	})
	if err == nil {
		t.Fatal("Consolidate() error = nil; want missing token allowance rejection")
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d; want 0 without token allowance", provider.calls)
	}
}

func TestConsolidateRejectsOversizedProviderResponse(t *testing.T) {
	provider := &captureProvider{response: bytes.Repeat([]byte(" "), (32<<10)+1)}
	service := New("owner-1", provider, &captureSearcher{results: []memory.Item{typedPreference("target-id", "en", 1)}})

	_, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("candidate-1", "preference", "response_language", "en", memory.ConsolidationStatement),
		},
	})
	if !errors.Is(err, ErrInvalidProviderOutput) {
		t.Fatalf("Consolidate() error = %v; want ErrInvalidProviderOutput", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d; want 1", provider.calls)
	}
}

func typedCandidate(id, kind, field, value string, authority memory.ConsolidationAuthority) memory.ConsolidationCandidate {
	return memory.ConsolidationCandidate{
		ID: id, Kind: kind, Field: field, Value: value, Authority: authority,
	}
}

func taskCandidate(id string, taskID memory.ItemID, state string) memory.ConsolidationCandidate {
	return memory.ConsolidationCandidate{
		ID: id, Kind: "task", Field: "task_state", Value: state,
		Authority: memory.ConsolidationTaskEvent, TaskID: taskID,
	}
}

func typedPreference(id memory.ItemID, value string, revision memory.Revision) memory.Item {
	return memory.Item{
		Owner: "owner-1", ID: id, Key: "response_language", Category: memory.CategoryPreference,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(fmt.Sprintf("%q", value)),
		Status: memory.ItemActive, Revision: revision,
	}
}

func assertDerivedSearchQuery(t *testing.T, query memory.SearchQuery, candidate memory.ConsolidationCandidate, category memory.Category) {
	t.Helper()
	if query.Scope != (memory.Scope{Kind: memory.ScopeGlobal}) {
		t.Errorf("search scope = %+v; want global scope", query.Scope)
	}
	if query.IncludeHistory {
		t.Error("search query includes archived history")
	}
	if query.Limit < 1 || query.Limit > 20 {
		t.Errorf("search limit = %d; want 1..20", query.Limit)
	}
	foundCategory := false
	for _, got := range query.Categories {
		if got == category {
			foundCategory = true
			break
		}
	}
	if !foundCategory {
		t.Errorf("search categories = %v; want %q", query.Categories, category)
	}
	for _, term := range []string{candidate.Field, candidate.Value} {
		if !strings.Contains(query.Text, term) {
			t.Errorf("derived search text %q lacks allowlisted term %q", query.Text, term)
		}
	}
	if strings.Contains(query.Text, candidate.ID) || (candidate.TaskID != "" && strings.Contains(query.Text, string(candidate.TaskID))) {
		t.Errorf("derived search text contains a host-only ID: %q", query.Text)
	}
}
