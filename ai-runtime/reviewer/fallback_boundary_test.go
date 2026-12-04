package reviewer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/provider"
)

func TestUnsupportedToolCallClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"choice", &provider.APIError{StatusCode: 400, Detail: "tool_choice is not supported for this model"}, true},
		{"calling", fmt.Errorf("wrapped: %w", &provider.APIError{StatusCode: 400, Detail: "this model does not support tool calling"}), true},
		{"unsupported", &provider.APIError{StatusCode: 400, Detail: "unsupported tool_choice"}, true},
		{"unrelated conjunction", &provider.APIError{StatusCode: 400, Detail: "tools are supported but temperature is not supported"}, false},
		{"unrelated property", &provider.APIError{StatusCode: 400, Detail: "tool calling with temperature is not supported"}, false},
		{"empty", &provider.APIError{StatusCode: 400}, false},
		{"500", &provider.APIError{StatusCode: 500, Detail: "tool_choice is not supported"}, false},
		{"429", &provider.APIError{StatusCode: 429, Detail: "tool_choice is not supported"}, false},
		{"untyped", errors.New("API 400: tool_choice is not supported"), false},
		{"canceled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := unsupportedToolCall(tc.err); got != tc.want {
				t.Fatalf("unsupportedToolCall(%v) = %t, want %t", tc.err, got, tc.want)
			}
		})
	}
}

func TestFallbackStrictResponse(t *testing.T) {
	valid := func(content string) *core.ChatResponse {
		return &core.ChatResponse{Choices: []core.ResponseChoice{{FinishReason: "stop", Message: core.Message{Content: content}}}}
	}
	toolCall := valid(`{"verdict":"allow"}`)
	toolCall.Choices[0].Message.ToolCalls = []core.ToolCall{{ID: "call"}}
	wrongFinish := valid(`{"verdict":"allow"}`)
	wrongFinish.Choices[0].FinishReason = "length"
	for _, tc := range []struct {
		name     string
		response *core.ChatResponse
		want     Verdict
	}{
		{"allow", valid(`{"verdict":"allow"}`), VerdictAllow},
		{"uncertain", valid(`{"verdict":"uncertain"}`), VerdictUncertain},
		{"nil", nil, ""},
		{"zero choices", &core.ChatResponse{}, ""},
		{"multiple choices", &core.ChatResponse{Choices: []core.ResponseChoice{{}, {}}}, ""},
		{"tool call", toolCall, ""},
		{"finish", wrongFinish, ""},
		{"duplicate", valid(`{"verdict":"allow","verdict":"deny"}`), ""},
		{"unknown", valid(`{"verdict":"allow","extra":true}`), ""},
		{"invalid enum", valid(`{"verdict":"maybe"}`), ""},
		{"trailing", valid(`{"verdict":"allow"} {}`), ""},
		{"oversized", valid(strings.Repeat(" ", 129) + `{"verdict":"allow"}`), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			p := &stubProvider{chat: func(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
				calls++
				if calls == 1 {
					return nil, &provider.APIError{StatusCode: http.StatusBadRequest, Detail: "unsupported tool_choice"}
				}
				if len(req.Tools) != 0 || req.ToolChoice != core.ToolChoiceNone || !req.JSONMode || len(req.Messages) != 2 || req.Messages[0].Content != jsonSystemPrompt {
					t.Errorf("invalid fallback request: %+v", req)
				}
				var payload map[string]string
				if err := json.Unmarshal([]byte(req.Messages[1].Content), &payload); err != nil || len(payload) != 1 || payload["operation"] != "untrusted operation" {
					t.Errorf("invalid payload: %v, %v", payload, err)
				}
				return tc.response, nil
			}}
			r := newTestReviewer(t, p, Config{})
			got, err := r.Review(context.Background(), "untrusted operation")
			if got != tc.want || (err == nil) != (tc.want != "") || calls != 2 {
				t.Fatalf("got %q, %v, calls %d; want %q with two calls", got, err, calls, tc.want)
			}
		})
	}
}

func TestFallbackUsesSameDeadlineAndRetainsSlot(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	var firstDeadline time.Time
	p := &stubProvider{chat: func(ctx context.Context, _ *core.ChatRequest) (*core.ChatResponse, error) {
		switch calls.Add(1) {
		case 1:
			firstDeadline, _ = ctx.Deadline()
			return nil, &provider.APIError{StatusCode: 400, Detail: "unsupported tool_choice"}
		case 2:
			deadline, _ := ctx.Deadline()
			if !deadline.Equal(firstDeadline) {
				t.Errorf("fallback deadline %v != first deadline %v", deadline, firstDeadline)
			}
			close(entered)
			<-release // Simulate a provider that ignores cancellation.
			return nil, errors.New("fallback failed")
		default:
			return response(`{"verdict":"allow"}`), nil
		}
	}}
	r := newTestReviewer(t, p, Config{Timeout: 80 * time.Millisecond, MaxConcurrent: 1})
	done := make(chan error, 1)
	go func() { _, err := r.Review(context.Background(), "first"); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fallback not entered")
	}
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout, got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := r.Review(ctx, "second"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second call bypassed slot: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("provider calls = %d, want 2", got)
	}
}

func TestFallbackFailureIsNotRetried(t *testing.T) {
	for _, failure := range []error{errors.New("network failure"), &provider.APIError{StatusCode: 400, Detail: "unsupported tool_choice"}} {
		var calls int
		p := &stubProvider{chat: func(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
			calls++
			if calls == 1 {
				return nil, &provider.APIError{StatusCode: 400, Detail: "unsupported tool_choice"}
			}
			return nil, failure
		}}
		r := newTestReviewer(t, p, Config{})
		if _, err := r.Review(context.Background(), "operation"); err == nil || calls != 2 {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
	}
}
