package reviewer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/provider/anthropic"
	"github.com/tinguo/goworker/ai-runtime/provider/openai"
)

func TestReviewFallsBackOnlyForUnsupportedToolCalls(t *testing.T) {
	for _, family := range []string{"openai", "anthropic"} {
		for _, tc := range []struct {
			name                  string
			status                int
			message, fallbackBody string
			want                  Verdict
			wantCalls             int32
		}{
			{"unsupported", 400, "tool_choice is not supported for this model", `{"verdict":"allow"}`, VerdictAllow, 2},
			{"unsupported reversed", 400, "this model does not support tool calling", `{"verdict":"deny"}`, VerdictDeny, 2},
			{"invalid fallback", 400, "unsupported tool_choice", `{"verdict":"allow","extra":true}`, "", 2},
			{"unknown 400", 400, "invalid model", `{"verdict":"allow"}`, "", 1},
			{"unrelated 400", 400, "tools are supported; temperature is not supported", `{"verdict":"allow"}`, "", 1},
			{"server error", 500, "tool_choice is not supported", `{"verdict":"allow"}`, "", 1},
		} {
			t.Run(family+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req map[string]any
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Errorf("decode request: %v", err)
						return
					}
					if calls.Add(1) == 1 {
						w.WriteHeader(tc.status)
						_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": tc.message}})
						return
					}
					if tools, ok := req["tools"].([]any); ok && len(tools) != 0 {
						t.Errorf("fallback has tools: %v", tools)
					}
					if family == "openai" {
						if req["tool_choice"] != "none" || req["response_format"] == nil {
							t.Errorf("fallback settings: %v", req)
						}
						_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": tc.fallbackBody}}}})
					} else {
						if choice, ok := req["tool_choice"].(map[string]any); !ok || choice["type"] != "none" {
							t.Errorf("fallback settings: %v", req)
						}
						_ = json.NewEncoder(w).Encode(map[string]any{"role": "assistant", "stop_reason": "end_turn", "content": []any{map[string]any{"type": "text", "text": tc.fallbackBody}}})
					}
				}))
				defer server.Close()
				var p core.Provider
				if family == "openai" {
					p = openai.NewProvider("test", server.URL, "", "model", server.Client())
				} else {
					p = anthropic.NewProvider("test", server.URL, "", "model", server.Client(), anthropic.AnthropicAuthAPIKey)
				}
				r, err := New(Config{MaxInputBytes: 1024, MaxOutputBytes: 128, Timeout: time.Second, MaxConcurrent: 1}, p)
				if err != nil {
					t.Fatal(err)
				}
				got, err := r.Review(context.Background(), "operation")
				if got != tc.want || (err == nil) != (tc.want != "") {
					t.Fatalf("verdict=%q err=%v", got, err)
				}
				if calls.Load() != tc.wantCalls {
					t.Fatalf("calls=%d want=%d", calls.Load(), tc.wantCalls)
				}
			})
		}
	}
}

func TestReviewDoesNotFallbackOnInvalidToolResponse(t *testing.T) {
	p := &stubProvider{response: response(`{"verdict":"allow","extra":true}`)}
	r := newTestReviewer(t, p, Config{})
	if _, err := r.Review(context.Background(), "operation"); err == nil {
		t.Fatal("accepted invalid tool response")
	}
	if p.calls.Load() != 1 {
		t.Fatalf("calls=%d", p.calls.Load())
	}
}
