package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
)

func TestRegisteredReviewerUsesSelectedEndpointAndCredentials(t *testing.T) {
	requests := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer review-key" {
			t.Errorf("authorization = %q", got)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"verdict\":\"allow\"}"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	cfg.LLM.Providers["review"] = runtimeconfig.ProviderConfig{
		Type: runtimeconfig.ProviderTypeOpenAI, Endpoint: server.URL, APIKey: "review-key",
		Models: map[string]runtimeconfig.ModelConfig{"review-model": {}},
	}
	cfg.Reviewer = runtimeconfig.ReviewerConfig{ProviderName: "review", Model: "review-model"}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	t.Cleanup(func() { _ = p.Stop() })
	r, err := p.deps.NewReviewer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	verdict, err := r.Review(context.Background(), `{"tool":"sys_camera","arguments":{}}`)
	if err != nil || verdict != reviewer.VerdictAllow {
		t.Fatalf("review = %q, %v", verdict, err)
	}
	req := <-requests
	if req["model"] != "review-model" || req["tools"] != nil {
		t.Fatalf("unexpected reviewer request: %v", req)
	}
}

func TestDefaultReviewerUsesChatProviderWithIndependentRequest(t *testing.T) {
	requests := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{\"verdict\":\"allow\"}"},"finish_reason":"stop"}]}`))
	}))
	defer server.Close()

	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	chat := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	chat.Endpoint = server.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = chat
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	p.startSession()
	t.Cleanup(func() { _ = p.Stop() })

	r, err := p.deps.NewReviewer(cfg)
	if err != nil {
		t.Fatalf("construct default reviewer: %v", err)
	}
	verdict, err := r.Review(context.Background(), `{"tool":"sys_camera","arguments":{}}`)
	if err != nil || verdict != reviewer.VerdictAllow {
		t.Fatalf("review = %q, %v", verdict, err)
	}
	req := <-requests
	if req["model"] != cfg.LLM.Current.Model {
		t.Fatalf("review model = %v, want %q", req["model"], cfg.LLM.Current.Model)
	}
	if tools, ok := req["tools"]; ok && tools != nil {
		t.Fatalf("review request unexpectedly contains tools: %v", tools)
	}
}
