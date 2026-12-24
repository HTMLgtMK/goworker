package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-memory"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
)

type modelInputCaptureProvider struct {
	captureProvider
	requests []*core.ChatRequest
}

func (p *modelInputCaptureProvider) Chat(ctx context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.requests = append(p.requests, req)
	return p.captureProvider.Chat(ctx, req)
}

func TestSessionIntegration_RetrievedMemoryStaysOutOfCompactionAndStore(t *testing.T) {
	const input = "explain preparefixture"
	const fact = "preparefixture uses a separate calibration dataset"
	const referenceTag = "<retrieved_context>"

	dir := t.TempDir()
	openStore := func() *session.Store {
		t.Helper()
		st, err := session.Open(dir)
		if err != nil {
			t.Fatalf("open session store: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}
	st := openStore()
	var seed []core.Message
	for range 4 {
		seed = append(seed,
			core.Message{Role: "user", Content: strings.Repeat("prior question ", 20), MsgID: core.NewMsgID()},
			core.Message{Role: "assistant", Content: strings.Repeat("prior answer ", 20), MsgID: core.NewMsgID()},
		)
	}
	if _, err := st.Commit(seed); err != nil {
		t.Fatalf("seed conversation: %v", err)
	}

	mem, err := memory.NewClient(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("open memory: %v", err)
	}
	t.Cleanup(func() { _ = mem.Close() })
	if err := mem.AddFact(&memory.Fact{Content: fact}); err != nil {
		t.Fatalf("seed memory: %v", err)
	}
	cfg := runtimeconfig.Default()
	cfg.Memory.Enabled = true
	cfg.LLM.CompactKeep = 3
	cfg.LLM.CompressAt = 0.5
	pv := &modelInputCaptureProvider{}
	deps := SessionDeps{
		Config:       cfg,
		Memory:       mem,
		Store:        st,
		CollectTools: func(*sandbox.Config, ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*runtimeconfig.Config) (core.Provider, error) { return pv, nil },
	}
	s := NewSession(deps)
	plain := append([]core.Message{{Role: "system", Content: s.buildSystemPrompt(cfg, nil)}}, s.Conversation()...)
	plain = append(plain, core.Message{Role: "user", Content: input})
	threshold := core.EstimateTokens(plain) + 10 // 只有加入记忆时才触发压缩。
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	model := provider.Models[cfg.LLM.Current.Model]
	model.ContextWindow = threshold * 2
	provider.Models[cfg.LLM.Current.Model] = model

	run := func(s *Session, input string) {
		t.Helper()
		res, err := s.Run(t.Context(), RunRequest{Input: core.TextInput(input)}, RunCallbacks{})
		if err != nil || res.State != RunCompleted || !res.Persisted {
			t.Fatalf("Run(%q) = %+v, %v", input, res, err)
		}
	}
	assertNoReference := func(messages []core.Message) {
		t.Helper()
		for _, msg := range messages {
			if strings.Contains(msg.Content, referenceTag) || strings.Contains(msg.Content, fact) {
				t.Fatalf("temporary memory leaked into %s message: %q", msg.Role, msg.Content)
			}
		}
	}
	run(s, input)
	if len(pv.requests) != 2 || !strings.Contains(pv.requests[0].Messages[0].Content, "Summarize the conversation below") {
		t.Fatalf("want a compaction request followed by the main request, got %+v", pv.requests)
	}
	assertNoReference(pv.requests[0].Messages)
	main := pv.requests[1].Messages
	if last := main[len(main)-1]; last.Role != "user" || !strings.Contains(last.Content, fact) || !strings.HasSuffix(last.Content, input) {
		t.Fatalf("main request did not receive the projected memory: %+v", last)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("close session store: %v", err)
	}
	deps.Store = openStore()
	s = NewSession(deps)
	history := s.Conversation()
	assertNoReference(history)
	if len(history) < 3 || history[0].Role != "system" || history[len(history)-2].Content != input {
		t.Fatalf("reopened store should contain the summary and original user input: %+v", history)
	}

	run(s, "next question")
	if len(pv.requests) != 3 {
		t.Fatalf("want one request for the next run, got %d total", len(pv.requests))
	}
	next := pv.requests[2].Messages
	assertNoReference(next)
	if prev := next[len(next)-3]; prev.Role != "user" || prev.Content != input {
		t.Fatalf("next request did not replay the original user input: %+v", prev)
	}
}
