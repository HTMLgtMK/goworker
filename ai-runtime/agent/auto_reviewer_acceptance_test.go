package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
)

type reviewAcceptanceProvider struct {
	calls    int
	messages []core.Message
}

func (*reviewAcceptanceProvider) Name() string  { return "fake" }
func (*reviewAcceptanceProvider) Model() string { return "fake" }
func (p *reviewAcceptanceProvider) Chat(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	msg := core.Message{Role: "assistant", Content: "done"}
	if p.calls == 1 {
		msg = core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{ID: "review-call", Type: "function", Function: core.ToolCallFunction{Name: "bash", Arguments: `{"command":"python -c 'print(1)'"}`}}}}
	} else {
		p.messages = append([]core.Message(nil), req.Messages...)
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: msg}}}, nil
}
func (*reviewAcceptanceProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("streaming unavailable")
}

func TestManagedAutoReviewerDenialReachesModelWithoutHuman(t *testing.T) {
	cfg := config.Default()
	cfg.Sandbox.AllowedWorkDir = t.TempDir()
	cfg.Reviewer.Model = "fake"
	provider := &reviewAcceptanceProvider{}
	store := newMemorySecurityStore()
	s := NewSession(SessionDeps{
		Config: cfg, SecurityStore: store,
		CollectTools: func(sb *sandbox.Config, opts ToolCollectionOptions) []core.Tool {
			return DefaultTools(sb, opts.HostTools)
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
		NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) {
			return &runtimeReviewerStub{verdict: reviewer.VerdictDeny}, nil
		},
	})
	if err := s.SetApprovalMode(session.ApprovalModeAuto); err != nil {
		t.Fatal(err)
	}
	manager := NewSessionManager()
	defer manager.Close()
	if err := manager.Register(NewSessionRuntime("session-auto", s)); err != nil {
		t.Fatal(err)
	}
	var approvals int
	handle, err := manager.StartRun("session-auto", RunRequest{Input: core.TextInput("run")}, RunCallbacks{Decide: func(req *hitl.InterruptRequest) hitl.Decision {
		approvals++
		return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := handle.Wait(ctx)
	if err != nil || result.State != RunCompleted {
		t.Fatalf("run = %+v, err = %v", result, err)
	}
	if approvals != 0 {
		t.Fatalf("human approvals = %d", approvals)
	}
	for _, msg := range provider.messages {
		if msg.Role == "tool" && msg.ToolCallID == "review-call" && strings.Contains(msg.Content, "reviewer denied") {
			return
		}
	}
	t.Fatalf("model did not receive reviewer denial: %+v", provider.messages)
}
