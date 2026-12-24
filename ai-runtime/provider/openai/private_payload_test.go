package openai

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/observe"
	providerapi "github.com/tinguo/goworker/ai-runtime/provider"
)

func TestPrivatePayloadSuppressesDebugRequestAndResponse(t *testing.T) {
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	srv := newChatServer(t, func(body []byte) string {
		if !bytes.Contains(body, []byte("PROBE_PRIVATE_INPUT")) {
			t.Error("provider did not receive the actual input")
		}
		return `{"choices":[{"message":{"role":"assistant","content":"PROBE_PRIVATE_OUTPUT"}}]}`
	})
	provider := newTestProvider(srv.URL)
	req := &core.ChatRequest{Messages: []core.Message{{Role: "user", Content: "PROBE_PRIVATE_INPUT"}}}
	if _, err := provider.Chat(observe.WithPrivatePayload(t.Context()), req); err != nil {
		t.Fatal(err)
	}
	got := log.String()
	if strings.Contains(got, "PROBE_PRIVATE_INPUT") || strings.Contains(got, "PROBE_PRIVATE_OUTPUT") || !strings.Contains(got, "payload_redacted=true") {
		t.Fatalf("unsafe or missing diagnostics: %s", got)
	}
	log.Reset()
	// Normal chat debug behavior is not changed by the private request.
	if _, err := provider.Chat(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(log.String(), "PROBE_PRIVATE_INPUT") || !strings.Contains(log.String(), "PROBE_PRIVATE_OUTPUT") {
		t.Fatalf("normal debug behavior changed: %s", log.String())
	}
}

func TestPrivatePayloadSuppressesEchoedUpstreamError(t *testing.T) {
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"PROBE_PRIVATE_ERROR_ECHO"}}`))
	}))
	defer srv.Close()
	p := newTestProvider(srv.URL)
	_, err := p.Chat(observe.WithPrivatePayload(t.Context()), &core.ChatRequest{Messages: []core.Message{{Role: "user", Content: "PROBE_INPUT"}}})
	if err == nil || strings.Contains(err.Error(), "PROBE_PRIVATE_ERROR_ECHO") || !strings.Contains(err.Error(), "400") {
		t.Fatalf("unexpected sanitized error: %v", err)
	}
	if strings.Contains(log.String(), "PROBE_PRIVATE_ERROR_ECHO") || strings.Contains(log.String(), "PROBE_INPUT") {
		t.Fatalf("private request leaked: %s", log.String())
	}
}

func TestPrivateJSONModeUnsupportedErrorClassification(t *testing.T) {
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"response_format is not supported: PROBE_PRIVATE_ERROR_ECHO"}}`))
	}))
	defer srv.Close()
	p := newTestProvider(srv.URL)
	for _, jsonMode := range []bool{true, false} {
		_, err := p.Chat(observe.WithPrivatePayload(t.Context()), &core.ChatRequest{
			Messages: []core.Message{{Role: "user", Content: "PROBE_PRIVATE_INPUT"}},
			JSONMode: jsonMode,
		})
		if errors.Is(err, providerapi.ErrUnsupportedResponseFormat) != jsonMode {
			t.Fatalf("unexpected unsupported-format classification for JSONMode=%t", jsonMode)
		}
		var apiErr *providerapi.APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest || apiErr.Detail != "" || err.Error() != "API 400" {
			t.Fatal("private error lost status or exposed detail")
		}
	}
	if strings.Contains(log.String(), "PROBE_PRIVATE_ERROR_ECHO") || strings.Contains(log.String(), "PROBE_PRIVATE_INPUT") {
		t.Fatal("private payload leaked")
	}
}
