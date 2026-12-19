package extractor

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

const (
	secretTrustedText = "TRUSTED_FREE_TEXT_SECRET_7f2a"
	secretPartialRule = "PARTIAL_RULE_SECRET_19bc"
	secretUnverified  = "UNVERIFIED_ROLE_SECRET_34de"
	secretMemory      = "INJECTED_MEMORY_SECRET_58af"
	secretTool        = "TOOL_PAYLOAD_SECRET_61c0"
	secretPath        = "/private/PATH_SECRET_72d1"
	secretCommand     = "COMMAND_SECRET_83e2"
	secretUnsupported = "UNSUPPORTED_FIELD_SECRET_94f3"
)

type captureProvider struct {
	calls       int
	requestJSON []byte
	response    []byte
}

func (p *captureProvider) Extract(_ context.Context, request ProviderRequest) ([]byte, error) {
	p.calls++
	encoded, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	p.requestJSON = append([]byte(nil), encoded...)
	return append([]byte(nil), p.response...), nil
}

func TestExtractSerializesOnlyHostAllowlistedEvidence(t *testing.T) {
	provider := &captureProvider{response: validResponse(`"evidence-english"`)}
	service := New(provider)

	_, err := service.Extract(context.Background(), EvidenceBatch{
		MaxOutputTokens: 37,
		Statements: []UserStatement{
			{
				Alias: "evidence-english", Role: "user", Trusted: true,
				Text: "Please respond in English.",
			},
			{
				Alias: "evidence-free-text", Role: "user", Trusted: true,
				Text: "My password is " + secretTrustedText,
			},
			{
				Alias: "evidence-partial", Role: "user", Trusted: true,
				Text: "I mentioned English once; do not save a language preference: " + secretPartialRule,
			},
			{
				Alias: "evidence-unverified", Role: "assistant", Trusted: false,
				Text: "Please respond in English. " + secretUnverified,
			},
			{
				Alias: "evidence-injected", Role: "user", Trusted: true,
				InjectedMemory: "Please respond in English. " + secretMemory,
			},
			{
				Alias: "evidence-tool", Role: "user", Trusted: true,
				Text: "See tool output", ToolPayload: "Please respond in English. " + secretTool,
			},
			{
				Alias: "evidence-location", Role: "user", Trusted: true,
				Text: "Open the file", Path: secretPath, Command: secretCommand,
			},
			{
				Alias: "evidence-unsupported", Role: "user", Trusted: true,
				Text: "Please respond in English.", UnsupportedFields: map[string]string{
					"profile.secret": secretUnsupported,
				},
			},
		},
		Tasks: []TaskEvent{{
			Alias: "task-1", Kind: "task_state", State: "open",
		}},
	})
	if err != nil {
		t.Fatalf("Extract() error = %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d; want 1", provider.calls)
	}
	if len(provider.requestJSON) == 0 {
		t.Fatal("provider request was not serialized")
	}

	for _, secret := range []string{
		secretTrustedText,
		secretPartialRule,
		secretUnverified,
		secretMemory,
		secretTool,
		secretPath,
		secretCommand,
		secretUnsupported,
	} {
		if bytes.Contains(provider.requestJSON, []byte(secret)) {
			t.Errorf("serialized provider request contains excluded value %q: %s", secret, provider.requestJSON)
		}
	}
	if !bytes.Contains(provider.requestJSON, []byte(`"response_language"`)) {
		t.Errorf("serialized provider request lacks the eligible typed field: %s", provider.requestJSON)
	}
	if !bytes.Contains(provider.requestJSON, []byte(`"en"`)) {
		t.Errorf("serialized provider request lacks the normalized enum value: %s", provider.requestJSON)
	}
	if !bytes.Contains(provider.requestJSON, []byte(`"evidence-english"`)) {
		t.Errorf("serialized provider request lacks its bounded host alias: %s", provider.requestJSON)
	}
	if !bytes.Contains(provider.requestJSON, []byte(`"max_output_tokens":37`)) {
		t.Errorf("serialized provider request lacks its token allowance: %s", provider.requestJSON)
	}
	if bytes.Contains(provider.requestJSON, []byte("Please respond in English.")) {
		t.Errorf("serialized provider request contains free-form statement text: %s", provider.requestJSON)
	}
}

func TestExtractProjectsOnlyTypedTaskState(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"assertions":[{"kind":"task","field":"task_state","value":"open","assertion_type":"statement","source_aliases":["task-open"]}]}`)}
	_, err := New(provider).Extract(context.Background(), EvidenceBatch{
		MaxOutputTokens: 20,
		Tasks: []TaskEvent{
			{Alias: "task-open", Kind: "task_state", State: "open", Trusted: true},
			{Alias: "unsupported-kind", Kind: "task_title", State: "open", Trusted: true},
			{Alias: "unsupported-state", Kind: "task_state", State: "private-state-secret", Trusted: true},
			{Alias: "untrusted-task", Kind: "task_state", State: "closed"},
			{Alias: "sensitive-task", Kind: "task_state", State: "closed", Trusted: true, Sensitive: true},
			{Alias: "private-task", Kind: "task_state", State: "closed", Trusted: true, Title: "PRIVATE_TITLE_SECRET", Body: "PRIVATE_BODY_SECRET", PrivateFields: map[string]string{"secret": "PRIVATE_FIELD_SECRET"}},
			{Alias: "bad alias", Kind: "task_state", State: "closed", Trusted: true},
		},
	})
	if err != nil {
		t.Fatalf("Extract() error = %v", err)
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls = %d; want 1", provider.calls)
	}
	for _, required := range []string{`"kind":"task"`, `"field":"task_state"`, `"value":"open"`, `"task-open"`} {
		if !bytes.Contains(provider.requestJSON, []byte(required)) {
			t.Errorf("serialized provider request lacks typed task projection %q: %s", required, provider.requestJSON)
		}
	}
	for _, excluded := range []string{
		"unsupported-kind", "unsupported-state", "private-state-secret", "untrusted-task", "sensitive-task",
		"PRIVATE_TITLE_SECRET", "PRIVATE_BODY_SECRET", "PRIVATE_FIELD_SECRET", "bad alias",
	} {
		if bytes.Contains(provider.requestJSON, []byte(excluded)) {
			t.Errorf("serialized provider request contains excluded task data %q: %s", excluded, provider.requestJSON)
		}
	}
}

func TestExtractRejectsMissingOutputTokenAllowance(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"assertions":[]}`)}
	_, err := New(provider).Extract(context.Background(), EvidenceBatch{
		Statements: []UserStatement{{
			Alias: "evidence-english", Role: "user", Trusted: true,
			Text: "Please respond in English.",
		}},
	})
	if err == nil {
		t.Fatal("Extract() error = nil, want missing token allowance rejection")
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d, want 0 without a token allowance", provider.calls)
	}
}

func TestExtractSkipsProviderWhenNoTaskStateCanBeProjected(t *testing.T) {
	provider := &captureProvider{}
	_, err := New(provider).Extract(context.Background(), EvidenceBatch{
		Tasks: []TaskEvent{
			{Alias: "task-kind", Kind: "arbitrary", State: "open", Trusted: true},
			{Alias: "task-state", Kind: "task_state", State: "arbitrary", Trusted: true},
			{Alias: "task-private", Kind: "task_state", State: "open", Trusted: true, PrivateFields: map[string]string{"title": "private"}},
		},
	})
	if err != nil {
		t.Fatalf("Extract() error = %v", err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d; want 0 when task events cannot be projected", provider.calls)
	}
}

func TestExtractRejectsInvalidProviderAssertions(t *testing.T) {
	tests := []struct {
		name     string
		response string
	}{
		{
			name:     "unknown field",
			response: `{"assertions":[{"kind":"preference","field":"profile.secret","value":"x","assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "unknown alias",
			response: `{"assertions":[{"kind":"preference","field":"response_language","value":"en","assertion_type":"statement","source_aliases":["invented-alias"]}]}`,
		},
		{
			name:     "invalid enum value",
			response: `{"assertions":[{"kind":"preference","field":"response_language","value":"secret-language","assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "invalid value type",
			response: `{"assertions":[{"kind":"preference","field":"response_language","value":true,"assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "unknown assertion alias",
			response: `{"assertions":[{"kind":"unknown","field":"response_language","value":"en","assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "unknown assertion type",
			response: `{"assertions":[{"kind":"preference","field":"response_language","value":"en","assertion_type":"inferred","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "unknown task state",
			response: `{"assertions":[{"kind":"task","field":"task_state","value":"secret-state","assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "task state wrong field",
			response: `{"assertions":[{"kind":"task","field":"task_title","value":"open","assertion_type":"statement","source_aliases":["evidence-1"]}]}`,
		},
		{
			name:     "unknown output property",
			response: `{"assertions":[],"reason":"` + secretUnsupported + `"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := &captureProvider{response: []byte(tt.response)}
			_, err := New(provider).Extract(context.Background(), EvidenceBatch{
				MaxOutputTokens: 20,
				Statements: []UserStatement{{
					Alias: "evidence-1", Role: "user", Trusted: true,
					Text: "Please respond in English.",
				}},
			})
			if err == nil {
				t.Fatal("Extract() error = nil; want invalid provider output rejection")
			}
			if provider.calls != 1 {
				t.Fatalf("provider calls = %d; want 1", provider.calls)
			}
		})
	}
}

func TestExtractSkipsProviderWhenProjectionIsEmpty(t *testing.T) {
	provider := &captureProvider{response: []byte(`{"assertions":[]}`)}
	_, err := New(provider).Extract(context.Background(), EvidenceBatch{
		Statements: []UserStatement{
			{Alias: "plain", Role: "user", Trusted: true, Text: "A free-form statement without a supported rule match."},
			{Alias: "partial", Role: "user", Trusted: true, Text: "Maybe English, but not an explicit language preference: " + secretPartialRule},
			{Alias: "unverified", Role: "assistant", Trusted: false, Text: "Please respond in English."},
			{Alias: "sensitive", Role: "user", Trusted: true, Sensitive: true, Text: "Please respond in English."},
			{Alias: "injected", Role: "user", Trusted: true, InjectedMemory: "Please respond in English."},
		},
		Tasks: []TaskEvent{{Alias: "unsupported", Kind: "unknown_task", State: "private"}},
	})
	if err != nil {
		t.Fatalf("Extract() error = %v", err)
	}
	if provider.calls != 0 {
		t.Fatalf("provider calls = %d; want 0 when no evidence can be projected", provider.calls)
	}
}

func validResponse(alias string) []byte {
	return []byte(strings.ReplaceAll(
		`{"assertions":[{"kind":"preference","field":"response_language","value":"en","assertion_type":"statement","source_aliases":[ALIAS]}]}`,
		"ALIAS", alias,
	))
}
