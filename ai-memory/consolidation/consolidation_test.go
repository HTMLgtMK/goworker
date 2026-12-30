package consolidation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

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

type testVerifier struct {
	candidates map[memory.ItemID]memory.ConsolidationCandidate
}

func testVerifierFor(candidates ...memory.ConsolidationCandidate) testVerifier {
	byID := make(map[memory.ItemID]memory.ConsolidationCandidate, len(candidates))
	for _, candidate := range candidates {
		byID[memory.ItemID(candidate.ID)] = candidate
	}
	return testVerifier{candidates: byID}
}

func (v testVerifier) VerifyCandidate(_ context.Context, id memory.ItemID) (memory.ConsolidationCandidate, bool, error) {
	candidate, ok := v.candidates[id]
	return candidate, ok, nil
}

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

func TestConsolidateRequiresHostVerifiedCandidates(t *testing.T) {
	candidate := typedCandidate("candidate-id", "preference", "response_language", "zh", memory.ConsolidationStatement)
	t.Run("raw authority without verifier cannot reach search or provider", func(t *testing.T) {
		provider := &captureProvider{response: []byte(`{"operations":[]}`)}
		searcher := &captureSearcher{}
		service := New("owner-1", provider, searcher, nil)
		result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
			Candidates: []memory.ConsolidationCandidate{candidate, taskCandidate("task-event", "task-id", "closed")},
		})
		if err != nil {
			t.Fatalf("Consolidate(): %v", err)
		}
		if provider.calls != 0 || searcher.calls != 0 || len(result.Operations) != 2 {
			t.Fatalf("provider/search calls=%d/%d result=%+v; want two invalid dispositions and no egress", provider.calls, searcher.calls, result)
		}
		for _, proposal := range result.Operations {
			if proposal.Kind != memory.ConsolidationInvalid {
				t.Errorf("unverified proposal = %+v; want INVALID", proposal)
			}
		}
	})

	t.Run("caller fields are ignored in favor of verifier result", func(t *testing.T) {
		trusted := typedCandidate("candidate-id", "preference", "response_language", "en", memory.ConsolidationStatement)
		provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"CREATE"}]}`)}
		service := New("owner-1", provider, &captureSearcher{}, testVerifierFor(trusted))
		_, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
			Candidates: []memory.ConsolidationCandidate{candidate},
		})
		if err != nil {
			t.Fatalf("Consolidate(): %v", err)
		}
		if !bytes.Contains(provider.requestJSON, []byte(`"value":"en"`)) || bytes.Contains(provider.requestJSON, []byte(`"value":"zh"`)) {
			t.Fatalf("provider request did not use verified value: %s", provider.requestJSON)
		}
	})

	t.Run("task event requires verifier-established task-event authority", func(t *testing.T) {
		trusted := taskCandidate("task-event", "task-id", "closed")
		trusted.Authority = memory.ConsolidationStatement
		provider := &captureProvider{response: []byte(`{"operations":[]}`)}
		searcher := &captureSearcher{results: []memory.Item{typedTask("task-id", "open", 1)}}
		service := New("owner-1", provider, searcher, testVerifierFor(trusted))
		result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
			Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
			Candidates: []memory.ConsolidationCandidate{taskCandidate("task-event", "task-id", "closed")},
		})
		if err != nil {
			t.Fatalf("Consolidate(): %v", err)
		}
		if provider.calls != 0 || searcher.calls != 0 || len(result.Operations) != 1 || result.Operations[0].Kind != memory.ConsolidationInvalid {
			t.Fatalf("provider/search calls=%d/%d result=%+v; want INVALID without egress", provider.calls, searcher.calls, result)
		}
	})
}

func TestConsolidateRejectsCandidateCountOverLimitBeforeEgress(t *testing.T) {
	candidates := make([]memory.ConsolidationCandidate, 129)
	for i := range candidates {
		candidates[i] = typedCandidate(fmt.Sprintf("candidate-%d", i), "preference", "response_language", "en", memory.ConsolidationStatement)
	}
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	searcher := &captureSearcher{}
	service := New("owner-1", provider, searcher, nil)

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
			name:     "model cannot invalidate candidates",
			response: `{"operations":[{"candidate_alias":"c1","operation":"INVALID"}]}`,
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
			service := New("owner-1", provider, searcher, testVerifierFor(typedCandidate("candidate-private-id", "preference", "response_language", "zh", memory.ConsolidationStatement)))
			batch := memory.ConsolidationBatch{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
				Candidates: []memory.ConsolidationCandidate{
					typedCandidate("candidate-private-id", "preference", "response_language", "zh", memory.ConsolidationStatement),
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
	verified := typedCandidate("candidate-private-id", "preference", "response_language", "en", memory.ConsolidationStatement)
	service := New("owner-1", provider, searcher, testVerifierFor(verified))

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			verified,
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
	if len(result.Operations) != 3 {
		t.Fatalf("operations = %+v; want eligible proposal and two host-only invalid dispositions", result.Operations)
	}
	wantDispositions := map[memory.ItemID]memory.ConsolidationOperation{
		"candidate-private-id": memory.ConsolidationNoop,
		"unverified-id":        memory.ConsolidationInvalid,
		"unsupported-id":       memory.ConsolidationInvalid,
	}
	for _, proposal := range result.Operations {
		if want, ok := wantDispositions[proposal.CandidateID]; !ok || proposal.Kind != want {
			t.Errorf("proposal = %+v; want one of the expected candidate dispositions %v", proposal, wantDispositions)
		}
		delete(wantDispositions, proposal.CandidateID)
	}
	if len(wantDispositions) != 0 {
		t.Errorf("missing candidate dispositions: %v", wantDispositions)
	}
}
func TestConsolidateDoesNotCallProviderWhenNothingProjects(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	searcher := &captureSearcher{}
	service := New("owner-1", provider, searcher, nil)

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
	if len(result.Operations) != 2 {
		t.Fatalf("operations = %+v; want one host-only invalid disposition per omitted candidate", result.Operations)
	}
	for i, candidateID := range []memory.ItemID{"unverified-id", "unsupported-id"} {
		if result.Operations[i].CandidateID != candidateID || result.Operations[i].Kind != memory.ConsolidationInvalid {
			t.Errorf("operation %d = %+v; want invalid disposition for %q", i, result.Operations[i], candidateID)
		}
	}
	if len(result.Context) != 0 {
		t.Errorf("context = %+v; want no context for omitted candidates", result.Context)
	}

	emptyResult, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
	})
	if err != nil {
		t.Fatalf("Consolidate() empty batch error = %v", err)
	}
	if len(emptyResult.Operations) != 0 || len(emptyResult.Context) != 0 || provider.calls != 0 || searcher.calls != 0 {
		t.Fatalf("empty batch result = %+v, provider calls = %d, search calls = %d; want empty result and no egress", emptyResult, provider.calls, searcher.calls)
	}
}

func TestConsolidateRejectsOutOfScopeAndExpiredTargets(t *testing.T) {
	wrongScope := typedPreference("other-scope", "en", 3)
	wrongScope.Scope = memory.Scope{Kind: memory.ScopeSession, ID: "other-session"}
	expired := typedPreference("expired-target", "en", 4)
	validUntil := time.Unix(1, 0)
	expired.ValidUntil = &validUntil
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"CREATE"}]}`)}
	searcher := &captureSearcher{results: []memory.Item{wrongScope, expired}}
	service := New("owner-1", provider, searcher, testVerifierFor(typedCandidate("candidate-1", "preference", "response_language", "zh", memory.ConsolidationStatement)))

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("candidate-1", "preference", "response_language", "zh", memory.ConsolidationStatement),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	var request ProviderRequest
	if err := json.Unmarshal(provider.requestJSON, &request); err != nil {
		t.Fatalf("decode provider request: %v", err)
	}
	if len(request.Targets) != 0 || len(result.Context) != 0 {
		t.Fatalf("targets = %+v, context = %+v; want no out-of-scope or expired targets", request.Targets, result.Context)
	}
}

func TestConsolidateRejectsTaskCreateAndUnverifiedMutationAuthority(t *testing.T) {
	tests := []struct {
		name      string
		candidate memory.ConsolidationCandidate
		response  string
	}{
		{
			name:      "task event cannot create a task",
			candidate: taskCandidate("task-candidate", "task-1", "closed"),
			response:  `{"operations":[{"candidate_alias":"c1","operation":"CREATE"}]}`,
		},
		{
			name:      "raw task authority cannot update task state",
			candidate: taskCandidate("task-candidate", "task-1", "closed"),
			response:  `{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"t1"}]}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider := &captureProvider{response: []byte(tc.response)}
			searcher := &captureSearcher{results: []memory.Item{typedTask("task-1", "open", 4)}}
			service := New("owner-1", provider, searcher, testVerifierFor(tc.candidate))
			_, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
				Candidates: []memory.ConsolidationCandidate{tc.candidate},
			})
			if !errors.Is(err, ErrInvalidProviderOutput) {
				t.Fatalf("Consolidate() error = %v; want ErrInvalidProviderOutput", err)
			}
		})
	}
}

func TestConsolidateInvalidatesTaskEventWithoutStableTarget(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[]}`)}
	searcher := &captureSearcher{results: []memory.Item{typedTask("different-task", "open", 2)}}
	service := New("owner-1", provider, searcher, testVerifierFor(taskCandidate("event-1", "stable-task", "closed")))

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{taskCandidate("event-1", "stable-task", "closed")},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	if provider.calls != 0 || searcher.calls != 1 || len(result.Operations) != 1 ||
		result.Operations[0].CandidateID != "event-1" || result.Operations[0].Kind != memory.ConsolidationInvalid || len(result.Context) != 0 {
		t.Fatalf("calls provider/search %d/%d, result = %+v; want host-invalid disposition without provider call", provider.calls, searcher.calls, result)
	}
}

func TestConsolidateDoesNotTrustRawCorrectionAuthority(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"UPDATE","target_alias":"t1"}]}`)}
	searcher := &captureSearcher{results: []memory.Item{typedPreference("target", "en", 3)}}
	service := New("owner-1", provider, searcher, nil)

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			typedCandidate("correction", "preference", "response_language", "zh", memory.ConsolidationCorrection),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	if provider.calls != 0 || len(result.Operations) != 1 || result.Operations[0].Kind != memory.ConsolidationInvalid {
		t.Fatalf("provider calls = %d, result = %+v; want host-invalid disposition without provider authority", provider.calls, result)
	}
}

func TestConsolidateProposesNoopAndConflictForTypedCandidates(t *testing.T) {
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
			name:              "task event can only be a no-op on its stable task",
			candidate:         taskCandidate("task-candidate-id", "task-verified-id", "closed"),
			response:          `{"operations":[{"candidate_alias":"c1","operation":"NOOP","target_alias":"t1"}]}`,
			want:              memory.ConsolidationNoop,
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
			service := New("owner-1", provider, searcher, testVerifierFor(tt.candidate))

			result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
				Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
				Candidates: []memory.ConsolidationCandidate{tt.candidate},
			})
			if err != nil {
				t.Fatalf("Consolidate() error = %v", err)
			}
			if provider.calls != 1 || searcher.calls != 1 {
				t.Fatalf("provider/search calls = %d/%d; want one each", provider.calls, searcher.calls)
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
			if tt.candidate.Kind == "task" && (!bytes.Contains(provider.requestJSON, []byte(`"alias":"t1"`)) || bytes.Contains(provider.requestJSON, []byte("task-verified-id"))) {
				t.Errorf("provider request must use a local task alias, not its stable ID: %s", provider.requestJSON)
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
		{Owner: "owner-1", ID: legacyIDSecret, Key: legacyKeySecret, Category: memory.CategoryLegacy, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: legacyBodySecret, Status: memory.ItemActive, Revision: 1},
		{Owner: "owner-1", ID: managedIDSecret, Key: managedKeySecret, Category: memory.CategoryKnowledge, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: managedBodySecret, Status: memory.ItemActive, Revision: 2},
		{Owner: "owner-1", ID: targetIDSecret, Key: "response_language", Category: memory.CategoryPreference, Scope: memory.Scope{Kind: memory.ScopeGlobal}, Content: managedBodySecret, Value: json.RawMessage(`"en"`), Status: memory.ItemActive, Revision: 3},
	}}
	verified := typedCandidate("candidate-private-id", "preference", "response_language", "en", memory.ConsolidationStatement)
	service := New("owner-1", provider, searcher, testVerifierFor(verified))

	result, err := service.Consolidate(context.Background(), memory.ConsolidationBatch{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, MaxOutputTokens: 32,
		Candidates: []memory.ConsolidationCandidate{
			verified,
			typedCandidate("candidate-body-id", "knowledge", "free_form_body", candidateBodySecret, memory.ConsolidationStatement),
		},
	})
	if err != nil {
		t.Fatalf("Consolidate() error = %v", err)
	}
	if searcher.calls != 1 {
		t.Fatalf("search calls = %d; want 1", searcher.calls)
	}
	assertDerivedSearchQuery(t, searcher.query, verified, memory.CategoryPreference)
	if strings.Contains(searcher.query.Text, candidateBodySecret) || strings.Contains(searcher.query.Text, "free_form_body") {
		t.Errorf("derived search text contains unsupported candidate data: %q", searcher.query.Text)
	}
	if len(provider.requestJSON) == 0 {
		t.Fatal("provider request was not captured")
	}
	for _, secret := range []string{legacyBodySecret, managedBodySecret, candidateBodySecret, legacyIDSecret, managedIDSecret, targetIDSecret, legacyKeySecret, managedKeySecret, "candidate-private-id", "candidate-body-id"} {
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
	provider := &captureProvider{response: []byte(`{"operations":[{"candidate_alias":"c1","operation":"NOOP","target_alias":"t1"}]}`)}
	targets := make([]memory.Item, 21)
	for i := range targets {
		targets[i] = typedTask(memory.ItemID(fmt.Sprintf("task-%d", i)), "open", memory.Revision(i+1))
	}
	searcher := &captureSearcher{results: targets}
	service := New("owner-1", provider, searcher, testVerifierFor(taskCandidate("candidate-1", "task-0", "closed")))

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
	service := New("owner-1", provider, &captureSearcher{}, nil)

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
	service := New("owner-1", provider, &captureSearcher{results: []memory.Item{typedPreference("target-id", "en", 1)}}, testVerifierFor(typedCandidate("candidate-1", "preference", "response_language", "en", memory.ConsolidationStatement)))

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

func typedTask(id memory.ItemID, state string, revision memory.Revision) memory.Item {
	return memory.Item{
		Owner: "owner-1", ID: id, Key: "task", Category: memory.CategoryTask,
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Value: json.RawMessage(fmt.Sprintf(`{"status":%q}`, state)),
		Status: memory.ItemActive, Revision: revision,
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
