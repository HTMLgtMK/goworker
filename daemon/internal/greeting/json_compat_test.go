package greeting

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
	providerapi "github.com/tinguo/goworker/ai-runtime/provider"
	"github.com/tinguo/goworker/ai-runtime/provider/openai"
)

func TestGeneratorOpenAIJSONModeCompatibility(t *testing.T) {
	const privateInput = "SYNTHETIC_PRIVATE_PROFILE"
	const privateOutput = "SYNTHETIC_PRIVATE_GREETING"
	const privateError = "SYNTHETIC_PRIVATE_ERROR"
	response := fmt.Sprintf(`{"text":%q,"suggestions":["Continue"]}`, privateOutput)
	tests := []struct {
		name       string
		status     int
		errorBody  string
		fallback   string
		wantCalls  int
		wantReason string
	}{
		{name: "supported", wantCalls: 1},
		{name: "unsupported parameter", status: 400, errorBody: fmt.Sprintf(`{"error":{"message":"response_format unsupported: %s"}}`, privateError), fallback: response, wantCalls: 2},
		{name: "OpenAI model incompatibility", status: 400, errorBody: fmt.Sprintf(`{"error":{"message":"Invalid parameter: 'response_format' of type 'json_object' is not supported with this model. %s"}}`, privateError), fallback: response, wantCalls: 2},
		{name: "structured code", status: 400, errorBody: fmt.Sprintf(`{"error":{"param":"response_format","code":"unsupported_value","message":%q}}`, privateError), fallback: response, wantCalls: 2},
		{name: "unknown field", status: 400, errorBody: `{"message":"Unknown parameter: response_format"}`, fallback: response, wantCalls: 2},
		{name: "unsupported but fallback invalid", status: 400, errorBody: `{"error":{"message":"unsupported response_format"}}`, fallback: "not JSON", wantCalls: 2, wantReason: "invalid_json"},
		{name: "unsupported again", status: 400, errorBody: `{"error":{"message":"unsupported response_format"}}`, wantCalls: 2, wantReason: "provider_request_failed"},
		{name: "unrelated bad request", status: 400, errorBody: fmt.Sprintf(`{"error":{"message":"invalid model: %s"}}`, privateError), wantCalls: 1, wantReason: "provider_request_failed"},
		{name: "unrelated option", status: 400, errorBody: `{"error":{"message":"response_format is valid but temperature unsupported"}}`, wantCalls: 1, wantReason: "provider_request_failed"},
		{name: "conflicting parameter", status: 400, errorBody: `{"error":{"param":"temperature","code":7,"message":"response_format unsupported"}}`, wantCalls: 1, wantReason: "provider_request_failed"},
		{name: "invalid JSON", status: 400, errorBody: "response_format unsupported", wantCalls: 1, wantReason: "provider_request_failed"},
		{name: "rate limit", status: 429, errorBody: `{"error":{"message":"response_format unsupported"}}`, wantCalls: 1, wantReason: "provider_request_failed"},
		{name: "server error", status: 500, errorBody: `{"error":{"message":"response_format unsupported"}}`, wantCalls: 1, wantReason: "provider_request_failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			defer slog.SetDefault(previous)
			type wireRequest struct {
				Model          string         `json:"model"`
				Messages       []core.Message `json:"messages"`
				ResponseFormat *struct {
					Type string `json:"type"`
				} `json:"response_format"`
				Tools  []json.RawMessage `json:"tools"`
				Stream bool              `json:"stream"`
			}
			requests := make(chan wireRequest, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req wireRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					w.WriteHeader(500)
					return
				}
				requests <- req
				output := response
				if tc.status != 0 {
					if req.ResponseFormat != nil || tc.fallback == "" {
						w.WriteHeader(tc.status)
						_, _ = w.Write([]byte(tc.errorBody))
						return
					}
					output = tc.fallback
				}
				_ = json.NewEncoder(w).Encode(core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: output}}}})
			}))
			defer server.Close()
			p := openai.NewProvider("compat", server.URL, "", "test-model", server.Client())
			got, err := Generate(t.Context(), p, "test-model", Context{Profile: privateInput})
			if reason := FailureReason(err); reason != tc.wantReason {
				t.Fatalf("reason=%q want=%q", reason, tc.wantReason)
			}
			if err == nil && (got.Text != privateOutput || got.Source != "llm_greeting_api" || len(got.Suggestions) != 1) {
				t.Fatalf("unexpected greeting: %+v", got)
			}
			if len(requests) != tc.wantCalls {
				t.Fatalf("calls=%d want=%d", len(requests), tc.wantCalls)
			}
			var original []core.Message
			for i := 0; i < tc.wantCalls; i++ {
				req := <-requests
				if req.Model != "test-model" || len(req.Messages) != 2 || len(req.Tools) != 0 || req.Stream || !strings.Contains(req.Messages[1].Content, privateInput) {
					t.Fatal("unexpected request")
				}
				if i == 0 {
					if req.ResponseFormat == nil || req.ResponseFormat.Type != "json_object" {
						t.Fatal("first request must prefer JSON mode")
					}
					original = req.Messages
				} else if req.ResponseFormat != nil || !reflect.DeepEqual(original, req.Messages) {
					t.Fatal("compatibility retry must only remove JSON mode")
				}
			}
			for _, secret := range []string{privateInput, privateOutput, privateError} {
				if strings.Contains(logs.String(), secret) || (err != nil && strings.Contains(err.Error(), secret)) {
					t.Fatal("private payload leaked")
				}
			}
		})
	}
}

func TestGeneratorCompatibilityRetryRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	p := &fakeProvider{respond: func(callCtx context.Context) (*core.ChatResponse, error) {
		calls++
		if observe.PayloadLoggingAllowed(callCtx) {
			t.Fatal("private payload context missing")
		}
		cancel()
		return nil, providerapi.ErrUnsupportedResponseFormat
	}}
	if _, err := Generate(ctx, p, "test", Context{}); FailureReason(err) != "cancelled" || calls != 1 {
		t.Fatalf("reason=%q calls=%d", FailureReason(err), calls)
	}
}
