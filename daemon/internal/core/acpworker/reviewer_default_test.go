package acpworker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
)

func TestWorkerReviewerDefaultsToChatProvider(t *testing.T) {
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		requests <- request.Model
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call","type":"function","function":{"name":"submit_review","arguments":"{\"verdict\":\"allow\"}"}}]},"finish_reason":"tool_calls"}]}`))
	}))
	defer server.Close()
	cfg := runtimeconfig.Default()
	chat := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	chat.Endpoint = server.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = chat
	r, err := workerReviewerFactory(server.Client(), reviewer.NewLimiter(cfg.Reviewer.EffectiveLimits().MaxConcurrent))(cfg)
	if err != nil {
		t.Fatalf("construct reviewer: %v", err)
	}
	verdict, err := r.Review(context.Background(), "operation")
	if err != nil || verdict != reviewer.VerdictAllow {
		t.Fatalf("review = %q, %v", verdict, err)
	}
	if model := <-requests; model != cfg.LLM.Current.Model {
		t.Fatalf("model = %q, want %q", model, cfg.LLM.Current.Model)
	}
}
