package consolidation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/internal/projection"
)

const (
	maxCandidates    = 128
	maxTargets       = 20
	maxRequestBytes  = 16 << 10
	maxResponseBytes = 32 << 10
)

var ErrInvalidProviderOutput = errors.New("consolidation: invalid provider output")

type Provider interface {
	Consolidate(context.Context, ProviderRequest) ([]byte, error)
}

type ProviderRequest struct {
	Candidates      []ProjectedCandidate `json:"candidates"`
	Targets         []ProjectedTarget    `json:"targets"`
	MaxOutputTokens int                  `json:"max_output_tokens"`
}

type ProjectedCandidate struct {
	Alias         string `json:"alias"`
	Kind          string `json:"kind"`
	Field         string `json:"field"`
	Value         string `json:"value"`
	AssertionType string `json:"assertion_type"`
}

type ProjectedTarget struct {
	Alias string `json:"alias"`
	Kind  string `json:"kind"`
	Field string `json:"field"`
	Value string `json:"value"`
	State string `json:"state,omitempty"`
}

type CandidateVerifier interface {
	VerifyCandidate(context.Context, memory.ItemID) (memory.ConsolidationCandidate, bool, error)
}

type Searcher interface {
	Search(context.Context, memory.SearchQuery) ([]memory.Item, error)
}

type Service struct {
	owner    memory.OwnerID
	provider Provider
	searcher Searcher
	verifier CandidateVerifier
}

func New(owner memory.OwnerID, provider Provider, searcher Searcher, verifiers ...CandidateVerifier) *Service {
	service := &Service{owner: owner, provider: provider, searcher: searcher}
	if len(verifiers) > 0 {
		service.verifier = verifiers[0]
	}
	return service
}

func (s *Service) Consolidate(ctx context.Context, batch memory.ConsolidationBatch) (memory.ConsolidationResult, error) {
	if ctx == nil || ctx.Err() != nil {
		if ctx == nil {
			return memory.ConsolidationResult{}, errors.New("consolidation: context is required")
		}
		return memory.ConsolidationResult{}, ctx.Err()
	}
	if s == nil || s.provider == nil || s.searcher == nil || s.owner.Validate() != nil {
		return memory.ConsolidationResult{}, errors.New("consolidation: owner, provider, and searcher are required")
	}
	if err := batch.Scope.Validate(); err != nil {
		return memory.ConsolidationResult{}, err
	}
	if len(batch.Candidates) > maxCandidates {
		return memory.ConsolidationResult{}, fmt.Errorf("consolidation: candidate count exceeds %d", maxCandidates)
	}
	if batch.MaxOutputTokens < 1 {
		return memory.ConsolidationResult{}, errors.New("consolidation: max output tokens must be positive")
	}

	candidates := make([]ProjectedCandidate, 0, len(batch.Candidates))
	invalid := make([]memory.ConsolidationProposal, 0, len(batch.Candidates))
	byAlias := make(map[string]memory.ConsolidationCandidate)
	for _, candidate := range batch.Candidates {
		if s.verifier == nil || strings.TrimSpace(candidate.ID) == "" {
			invalid = append(invalid, memory.ConsolidationProposal{CandidateID: memory.ItemID(candidate.ID), Kind: memory.ConsolidationInvalid})
			continue
		}
		verified, ok, err := s.verifier.VerifyCandidate(ctx, memory.ItemID(candidate.ID))
		if err != nil {
			return memory.ConsolidationResult{}, fmt.Errorf("consolidation: verify candidate: %w", err)
		}
		if !ok || verified.ID != candidate.ID {
			invalid = append(invalid, memory.ConsolidationProposal{CandidateID: memory.ItemID(candidate.ID), Kind: memory.ConsolidationInvalid})
			continue
		}
		candidate = verified
		projected, ok := projectCandidate(candidate)
		if !ok {
			invalid = append(invalid, memory.ConsolidationProposal{
				CandidateID: memory.ItemID(candidate.ID), Kind: memory.ConsolidationInvalid,
			})
			continue
		}
		projected.Alias = fmt.Sprintf("c%d", len(candidates)+1)
		candidates = append(candidates, projected)
		byAlias[projected.Alias] = candidate
	}
	if len(candidates) == 0 {
		return memory.ConsolidationResult{Operations: invalid, Context: []memory.ConsolidationTarget{}}, nil
	}

	query := memory.SearchQuery{Scope: batch.Scope, Categories: []memory.Category{candidateCategory(byAlias[candidates[0].Alias])}, Limit: maxTargets}
	for _, candidate := range candidates[1:] {
		category := candidateCategory(byAlias[candidate.Alias])
		if !containsCategory(query.Categories, category) {
			query.Categories = append(query.Categories, category)
		}
	}
	terms := make([]string, 0, len(candidates)*2)
	for _, candidate := range candidates {
		terms = append(terms, candidate.Field, candidate.Value)
	}
	query.Text = strings.Join(terms, " ")
	targets, err := s.searcher.Search(ctx, query)
	if err != nil {
		return memory.ConsolidationResult{}, fmt.Errorf("consolidation: retrieve typed targets: %w", err)
	}
	projectedTargets := make([]ProjectedTarget, 0, maxTargets)
	contextTargets := make([]memory.ConsolidationTarget, 0, maxTargets)
	targetByAlias := make(map[string]memory.Item)
	now := time.Now().UTC()
	for _, item := range targets {
		if len(projectedTargets) == maxTargets {
			break
		}
		if item.Owner != s.owner {
			continue
		}
		projected, ok := projectTarget(item, batch.Scope, now)
		if !ok {
			continue
		}
		projected.Alias = fmt.Sprintf("t%d", len(projectedTargets)+1)
		projectedTargets = append(projectedTargets, projected)
		targetByAlias[projected.Alias] = item
		contextTargets = append(contextTargets, memory.ConsolidationTarget{ItemID: item.ID, Revision: item.Revision})
	}

	eligibleCandidates := make([]ProjectedCandidate, 0, len(candidates))
	eligibleByAlias := make(map[string]memory.ConsolidationCandidate, len(candidates))
	for _, projected := range candidates {
		candidate := byAlias[projected.Alias]
		if candidate.Kind == projection.KindTask && !hasTaskTarget(candidate.TaskID, targetByAlias) {
			invalid = append(invalid, memory.ConsolidationProposal{
				CandidateID: memory.ItemID(candidate.ID), Kind: memory.ConsolidationInvalid,
			})
			continue
		}
		projected.Alias = fmt.Sprintf("c%d", len(eligibleCandidates)+1)
		eligibleCandidates = append(eligibleCandidates, projected)
		eligibleByAlias[projected.Alias] = candidate
	}
	candidates, byAlias = eligibleCandidates, eligibleByAlias
	if len(candidates) == 0 {
		return memory.ConsolidationResult{Operations: invalid, Context: []memory.ConsolidationTarget{}}, nil
	}

	request := ProviderRequest{Candidates: candidates, Targets: projectedTargets, MaxOutputTokens: batch.MaxOutputTokens}
	encoded, err := json.Marshal(request)
	if err != nil {
		return memory.ConsolidationResult{}, fmt.Errorf("consolidation: encode request: %w", err)
	}
	if len(encoded) > maxRequestBytes {
		return memory.ConsolidationResult{}, errors.New("consolidation: provider request exceeds limit")
	}
	response, err := s.provider.Consolidate(ctx, request)
	if err != nil {
		return memory.ConsolidationResult{}, fmt.Errorf("consolidation: provider call: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return memory.ConsolidationResult{}, err
	}
	if len(response) == 0 || len(response) > maxResponseBytes {
		return memory.ConsolidationResult{}, fmt.Errorf("%w: response size is invalid", ErrInvalidProviderOutput)
	}
	operations, err := decodeProposals(response, batch.Scope, candidates, byAlias, projectedTargets, targetByAlias)
	if err != nil {
		return memory.ConsolidationResult{}, err
	}
	operations = append(operations, invalid...)
	return memory.ConsolidationResult{Operations: operations, Context: contextTargets}, nil
}

func projectCandidate(candidate memory.ConsolidationCandidate) (ProjectedCandidate, bool) {
	if strings.TrimSpace(candidate.ID) == "" || candidate.Authority == memory.ConsolidationUnverified {
		return ProjectedCandidate{}, false
	}
	switch {
	case candidate.Kind == projection.KindPreference && candidate.Field == projection.FieldResponseLanguage && projection.ValidTypedValue(candidate.Kind, candidate.Field, candidate.Value) &&
		candidate.Authority == memory.ConsolidationStatement:
		return ProjectedCandidate{Kind: candidate.Kind, Field: candidate.Field, Value: candidate.Value, AssertionType: string(memory.ConsolidationStatement)}, true
	case candidate.Kind == projection.KindTask && candidate.Field == projection.FieldTaskState && candidate.Authority == memory.ConsolidationTaskEvent && candidate.TaskID != "" && projection.ValidTypedValue(candidate.Kind, candidate.Field, candidate.Value):
		return ProjectedCandidate{Kind: candidate.Kind, Field: candidate.Field, Value: candidate.Value, AssertionType: "task_event"}, true
	default:
		return ProjectedCandidate{}, false
	}
}

func hasTaskTarget(taskID memory.ItemID, targets map[string]memory.Item) bool {
	for _, target := range targets {
		if target.ID == taskID && target.Category == memory.CategoryTask {
			return true
		}
	}
	return false
}

func projectTarget(item memory.Item, scope memory.Scope, now time.Time) (ProjectedTarget, bool) {
	if item.Scope != scope || (item.ValidUntil != nil && !item.ValidUntil.After(now)) || item.Status != memory.ItemActive || item.Locked {
		return ProjectedTarget{}, false
	}
	if item.Category == memory.CategoryPreference && item.Key == "response_language" {
		var value string
		if json.Unmarshal(item.Value, &value) != nil || !validLanguage(value) {
			return ProjectedTarget{}, false
		}
		return ProjectedTarget{Kind: "preference", Field: item.Key, Value: value}, true
	}
	if item.Category == memory.CategoryTask && item.Key != "" {
		var task struct {
			Status string `json:"status"`
		}
		if json.Unmarshal(item.Value, &task) != nil || (task.Status != "open" && task.Status != "closed") {
			return ProjectedTarget{}, false
		}
		return ProjectedTarget{Kind: "task", Field: "task_state", State: task.Status}, true
	}
	return ProjectedTarget{}, false
}

func decodeProposals(response []byte, scope memory.Scope, candidates []ProjectedCandidate, byAlias map[string]memory.ConsolidationCandidate, projectedTargets []ProjectedTarget, targets map[string]memory.Item) ([]memory.ConsolidationProposal, error) {
	decoder := json.NewDecoder(bytes.NewReader(response))
	decoder.DisallowUnknownFields()
	var payload struct {
		Operations []providerOperation `json:"operations"`
	}
	if err := decoder.Decode(&payload); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidProviderOutput, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing data", ErrInvalidProviderOutput)
	}
	if len(payload.Operations) != len(candidates) {
		return nil, fmt.Errorf("%w: each eligible candidate requires one disposition", ErrInvalidProviderOutput)
	}
	targetAliases := make(map[string]struct{}, len(projectedTargets))
	for _, target := range projectedTargets {
		targetAliases[target.Alias] = struct{}{}
	}
	seen := make(map[string]struct{}, len(candidates))
	out := make([]memory.ConsolidationProposal, 0, len(candidates))
	for _, operation := range payload.Operations {
		candidate, ok := byAlias[operation.CandidateAlias]
		if !ok {
			return nil, fmt.Errorf("%w: unknown candidate alias", ErrInvalidProviderOutput)
		}
		if _, ok := seen[operation.CandidateAlias]; ok {
			return nil, fmt.Errorf("%w: duplicate candidate disposition", ErrInvalidProviderOutput)
		}
		seen[operation.CandidateAlias] = struct{}{}
		var target memory.Item
		if operation.TargetAlias != "" {
			if _, ok := targetAliases[operation.TargetAlias]; !ok {
				return nil, fmt.Errorf("%w: unknown target alias", ErrInvalidProviderOutput)
			}
			target = targets[operation.TargetAlias]
		}
		if operation.Operation == string(memory.ConsolidationCreate) {
			for _, availableTarget := range projectedTargets {
				if availableTarget.Kind == candidate.Kind && availableTarget.Field == candidate.Field {
					return nil, fmt.Errorf("%w: create duplicates an existing typed target", ErrInvalidProviderOutput)
				}
			}
		}
		if err := validateOperationShape(operation, candidate, target); err != nil {
			return nil, err
		}
		proposal := memory.ConsolidationProposal{CandidateID: memory.ItemID(candidate.ID), Kind: memory.ConsolidationOperation(operation.Operation)}
		if target.ID != "" {
			proposal.TargetID, proposal.ExpectedRevision = target.ID, target.Revision
		}
		proposal.Scope = scope
		proposal.Category = candidateCategory(candidate)
		proposal.Key = candidate.Field
		proposal.Value, _ = json.Marshal(candidate.Value)
		if proposal.Kind == memory.ConsolidationDeferConflict {
			proposal.ReasonCode = "ambiguous"
		}
		out = append(out, proposal)
	}
	return out, nil
}

type providerOperation struct {
	CandidateAlias string `json:"candidate_alias"`
	Operation      string `json:"operation"`
	TargetAlias    string `json:"target_alias,omitempty"`
}

func validateOperationShape(proposal providerOperation, candidate memory.ConsolidationCandidate, target memory.Item) error {
	op := memory.ConsolidationOperation(proposal.Operation)
	allowed := map[memory.ConsolidationOperation]bool{
		memory.ConsolidationCreate: true, memory.ConsolidationNoop: true, memory.ConsolidationMerge: true,
		memory.ConsolidationUpdate: true, memory.ConsolidationSupersede: true, memory.ConsolidationDeferConflict: true,
	}
	if !allowed[op] {
		return fmt.Errorf("%w: unsupported operation", ErrInvalidProviderOutput)
	}
	if candidate.Kind == projection.KindTask {
		if op == memory.ConsolidationCreate {
			return fmt.Errorf("%w: task event cannot create a task", ErrInvalidProviderOutput)
		}
		if target.ID == "" {
			return fmt.Errorf("%w: task event requires its stable task target", ErrInvalidProviderOutput)
		}
	}
	if op == memory.ConsolidationUpdate || op == memory.ConsolidationSupersede || op == memory.ConsolidationMerge {
		return fmt.Errorf("%w: mutation requires host-verified authority", ErrInvalidProviderOutput)
	}
	if op == memory.ConsolidationCreate && target.ID != "" {
		return fmt.Errorf("%w: create cannot target an existing record", ErrInvalidProviderOutput)
	}
	if op != memory.ConsolidationCreate && op != memory.ConsolidationDeferConflict && target.ID == "" {
		return fmt.Errorf("%w: operation requires a target", ErrInvalidProviderOutput)
	}
	if target.ID != "" {
		if candidate.Kind == "task" && (target.Category != memory.CategoryTask || target.ID != candidate.TaskID) {
			return fmt.Errorf("%w: task target mismatch", ErrInvalidProviderOutput)
		}
		if candidate.Kind == "preference" && (target.Category != memory.CategoryPreference || target.Key != candidate.Field) {
			return fmt.Errorf("%w: target slot mismatch", ErrInvalidProviderOutput)
		}
	}
	return nil
}

func candidateCategory(candidate memory.ConsolidationCandidate) memory.Category {
	if candidate.Kind == "task" {
		return memory.CategoryTask
	}
	return memory.CategoryPreference
}

func validLanguage(value string) bool { return value == "en" || value == "zh" }

func containsCategory(categories []memory.Category, category memory.Category) bool {
	for _, existing := range categories {
		if existing == category {
			return true
		}
	}
	return false
}
