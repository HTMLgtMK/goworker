package extractor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tinguo/goworker/ai-memory/internal/projection"
)

const (
	maxEvidenceCount = 128
	maxAliasLength   = 64
	maxRequestBytes  = 16 << 10
	maxResponseBytes = 32 << 10
)

var errInvalidProviderOutput = errors.New("extractor: invalid provider output")

type Provider interface {
	Extract(context.Context, ProviderRequest) ([]byte, error)
}

type ProviderRequest struct {
	Evidence        []projection.Fact `json:"evidence"`
	MaxOutputTokens int               `json:"max_output_tokens"`
}

type EvidenceBatch struct {
	MaxOutputTokens int             `json:"max_output_tokens"`
	Statements      []UserStatement `json:"statements"`
	Tasks           []TaskEvent     `json:"tasks"`
}

type UserStatement struct {
	Alias             string            `json:"alias"`
	Role              string            `json:"role"`
	Trusted           bool              `json:"trusted"`
	Sensitive         bool              `json:"sensitive"`
	Text              string            `json:"text"`
	InjectedMemory    string            `json:"injected_memory,omitempty"`
	ToolPayload       string            `json:"tool_payload,omitempty"`
	Path              string            `json:"path,omitempty"`
	Command           string            `json:"command,omitempty"`
	UnsupportedFields map[string]string `json:"unsupported_fields,omitempty"`
}

type TaskEvent struct {
	Alias         string            `json:"alias"`
	Kind          string            `json:"kind"`
	State         string            `json:"state"`
	Trusted       bool              `json:"trusted"`
	Sensitive     bool              `json:"sensitive"`
	Title         string            `json:"title,omitempty"`
	Body          string            `json:"body,omitempty"`
	PrivateFields map[string]string `json:"private_fields,omitempty"`
}

type Assertion struct {
	Kind          string   `json:"kind"`
	Field         string   `json:"field"`
	Value         string   `json:"value"`
	AssertionType string   `json:"assertion_type"`
	SourceAliases []string `json:"source_aliases"`
}

type Result struct {
	Assertions []Assertion `json:"assertions"`
}

type Service struct {
	provider Provider
}

func New(provider Provider) *Service {
	return &Service{provider: provider}
}

func (s *Service) Extract(ctx context.Context, batch EvidenceBatch) (Result, error) {
	if ctx == nil {
		return Result{}, errors.New("extractor: nil context")
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if s == nil || s.provider == nil {
		return Result{}, errors.New("extractor: provider is required")
	}
	if len(batch.Statements) > maxEvidenceCount || len(batch.Tasks) > maxEvidenceCount {
		return Result{}, errors.New("extractor: evidence batch exceeds limit")
	}

	facts := make([]projection.Fact, 0, len(batch.Statements))
	aliases := make(map[string]struct{}, len(batch.Statements))
	for _, statement := range batch.Statements {
		if statement.Alias == "" || !validAlias(statement.Alias) {
			continue
		}
		if _, exists := aliases[statement.Alias]; exists {
			return Result{}, fmt.Errorf("extractor: duplicate evidence alias %q", statement.Alias)
		}
		if statement.InjectedMemory != "" || statement.ToolPayload != "" || statement.Path != "" || statement.Command != "" || len(statement.UnsupportedFields) > 0 {
			continue
		}
		fact, ok := projection.ProjectStatement(statement.Alias, statement.Role, statement.Trusted, statement.Sensitive, statement.Text)
		if ok {
			facts = append(facts, fact)
			aliases[statement.Alias] = struct{}{}
		}
	}
	for _, task := range batch.Tasks {
		if !validAlias(task.Alias) {
			continue
		}
		fact, ok := projection.ProjectTask(task.Alias, task.Kind, task.State, task.Trusted, task.Sensitive, task.Title != "" || task.Body != "" || len(task.PrivateFields) > 0)
		if !ok {
			continue
		}
		if _, exists := aliases[task.Alias]; exists {
			return Result{}, fmt.Errorf("extractor: duplicate evidence alias %q", task.Alias)
		}
		facts = append(facts, fact)
		aliases[task.Alias] = struct{}{}
	}
	if len(facts) == 0 {
		return Result{Assertions: []Assertion{}}, nil
	}
	if batch.MaxOutputTokens < 1 {
		return Result{}, errors.New("extractor: max output tokens must be positive")
	}

	request := ProviderRequest{Evidence: facts, MaxOutputTokens: batch.MaxOutputTokens}
	encoded, err := json.Marshal(request)
	if err != nil {
		return Result{}, fmt.Errorf("extractor: encode provider request: %w", err)
	}
	if len(encoded) > maxRequestBytes {
		return Result{}, errors.New("extractor: provider request exceeds limit")
	}
	response, err := s.provider.Extract(ctx, request)
	if err != nil {
		return Result{}, fmt.Errorf("extractor: provider request failed: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if len(response) == 0 || len(response) > maxResponseBytes {
		return Result{}, fmt.Errorf("%w: response size is invalid", errInvalidProviderOutput)
	}
	result, err := decodeResult(response, aliases)
	if err != nil {
		return Result{}, err
	}
	return result, nil
}

type providerResponse struct {
	Assertions []providerAssertion `json:"assertions"`
}

type providerAssertion struct {
	Kind          string          `json:"kind"`
	Field         string          `json:"field"`
	Value         json.RawMessage `json:"value"`
	AssertionType string          `json:"assertion_type"`
	SourceAliases []string        `json:"source_aliases"`
}

func decodeResult(response []byte, aliases map[string]struct{}) (Result, error) {
	decoder := json.NewDecoder(bytes.NewReader(response))
	decoder.DisallowUnknownFields()
	var payload providerResponse
	if err := decoder.Decode(&payload); err != nil {
		return Result{}, fmt.Errorf("%w: %v", errInvalidProviderOutput, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return Result{}, fmt.Errorf("%w: trailing data", errInvalidProviderOutput)
	}
	if len(payload.Assertions) > maxEvidenceCount {
		return Result{}, fmt.Errorf("%w: too many assertions", errInvalidProviderOutput)
	}

	result := Result{Assertions: make([]Assertion, 0, len(payload.Assertions))}
	for _, assertion := range payload.Assertions {
		value, ok := projection.ValidAssertion(assertion.Kind, assertion.Field, assertion.AssertionType, assertion.Value)
		if !ok || len(assertion.SourceAliases) == 0 || len(assertion.SourceAliases) > maxEvidenceCount {
			return Result{}, fmt.Errorf("%w: unsupported assertion", errInvalidProviderOutput)
		}
		seen := make(map[string]struct{}, len(assertion.SourceAliases))
		for _, alias := range assertion.SourceAliases {
			if !validAlias(alias) {
				return Result{}, fmt.Errorf("%w: invalid source alias", errInvalidProviderOutput)
			}
			if _, ok := aliases[alias]; !ok {
				return Result{}, fmt.Errorf("%w: unknown source alias", errInvalidProviderOutput)
			}
			if _, ok := seen[alias]; ok {
				return Result{}, fmt.Errorf("%w: duplicate source alias", errInvalidProviderOutput)
			}
			seen[alias] = struct{}{}
		}
		result.Assertions = append(result.Assertions, Assertion{
			Kind: assertion.Kind, Field: assertion.Field, Value: value,
			AssertionType: assertion.AssertionType, SourceAliases: append([]string(nil), assertion.SourceAliases...),
		})
	}
	return result, nil
}

func validAlias(alias string) bool {
	if len(alias) > maxAliasLength {
		return false
	}
	for _, r := range alias {
		if !(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9') && !strings.ContainsRune("-_.", r) {
			return false
		}
	}
	return true
}
