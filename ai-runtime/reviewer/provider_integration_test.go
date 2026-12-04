package reviewer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/provider/anthropic"
	"github.com/tinguo/goworker/ai-runtime/provider/openai"
)

func TestReviewerProviderToolProtocol(t *testing.T) {
	tests := []struct {
		name, path, body string
		want             Verdict
		wantErr          bool
	}{
		{"openai allow", "/chat/completions", `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"submit_review","arguments":"{\"verdict\":\"allow\"}"}}]}}]}`, VerdictAllow, false},
		{"openai malformed", "/chat/completions", `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"submit_review","arguments":"{\"verdict\":\"allow\",\"extra\":true}"}}]}}]}`, "", true},
		{"openai refusal", "/chat/completions", `{"choices":[{"finish_reason":"content_filter","message":{"role":"assistant","content":"refused"}}]}`, "", true},
		{"anthropic deny", "/v1/messages", `{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"c1","name":"submit_review","input":{"verdict":"deny"}}]}`, VerdictDeny, false},
		{"anthropic uncertain", "/v1/messages", `{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"c1","name":"submit_review","input":{"verdict":"uncertain"}}]}`, VerdictUncertain, false},
		{"anthropic multiple", "/v1/messages", `{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"c1","name":"submit_review","input":{"verdict":"allow"}},{"type":"tool_use","id":"c2","name":"submit_review","input":{"verdict":"allow"}}]}`, "", true},
		{"anthropic refusal", "/v1/messages", `{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"refused"}]}`, "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan map[string]any, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					t.Errorf("path = %q, want %q", r.URL.Path, tc.path)
				}
				var request map[string]any
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Errorf("decode request: %v", err)
				}
				requests <- request
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			var p core.Provider
			if tc.path == "/v1/messages" {
				p = anthropic.NewProvider("test", server.URL, "test", "test", server.Client(), anthropic.AnthropicAuthAPIKey)
			} else {
				p = openai.NewProvider("test", server.URL, "test", "test", server.Client())
			}
			r, err := New(Config{MaxInputBytes: 1024, MaxOutputBytes: 256, Timeout: time.Second, MaxConcurrent: 1}, p)
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.Review(context.Background(), "test operation")
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("verdict=%q err=%v, want %q error=%v", got, err, tc.want, tc.wantErr)
			}
			request := <-requests
			tools, ok := request["tools"].([]any)
			if !ok || len(tools) != 1 {
				t.Fatalf("tools = %#v", request["tools"])
			}
			tool := tools[0].(map[string]any)
			var schema any
			if tc.path == "/v1/messages" {
				if !reflect.DeepEqual(request["tool_choice"], map[string]any{"type": "any"}) {
					t.Errorf("tool_choice = %#v", request["tool_choice"])
				}
				schema = tool["input_schema"]
			} else {
				if request["tool_choice"] != "required" || request["response_format"] != nil {
					t.Errorf("tool choice/response format = %#v/%#v", request["tool_choice"], request["response_format"])
				}
				if tool["type"] != "function" {
					t.Errorf("tool type = %#v", tool["type"])
				}
				tool = tool["function"].(map[string]any)
				schema = tool["parameters"]
			}
			if tool["name"] != "submit_review" {
				t.Errorf("tool name = %#v", tool["name"])
			}
			var expected any
			if err := json.Unmarshal([]byte(`{"type":"object","properties":{"verdict":{"type":"string","enum":["allow","deny","uncertain"]}},"required":["verdict"],"additionalProperties":false}`), &expected); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(schema, expected) {
				t.Errorf("schema = %#v", schema)
			}
		})
	}
}
