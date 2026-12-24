package model

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-sandbox"
)

type feedbackPromptHandler struct{}

func (feedbackPromptHandler) Prompt(context.Context, string, []protocol.ContentBlock, aiacp.Reporter) (string, error) {
	return "", nil
}

type feedbackProvider struct {
	calls    int
	messages []core.Message
}

func (*feedbackProvider) Name() string  { return "feedback-test" }
func (*feedbackProvider) Model() string { return "fake" }
func (p *feedbackProvider) Chat(_ context.Context, req *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	msg := core.Message{Role: "assistant", Content: "done"}
	if p.calls == 1 {
		msg = core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{ID: "call-1", Type: "function", Function: core.ToolCallFunction{Name: "sys_test", Arguments: `{}`}}}}
	} else {
		p.messages = append([]core.Message(nil), req.Messages...)
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: msg}}}, nil
}
func (*feedbackProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("streaming unavailable")
}

func TestACPFeedbackAbortsToolAndReachesModel(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	server := aiacp.ServeConn(serverEnd, feedbackPromptHandler{})
	t.Cleanup(func() { _ = server.Close() })
	client := protocol.NewConn(clientEnd)
	var requests atomic.Int32
	client.Handle(protocol.MethodSessionRequestPermission, func(_ context.Context, _ json.RawMessage) (any, error) {
		requests.Add(1)
		return json.RawMessage(`{"outcome":{"outcome":"selected","optionId":"reject_once","content":"不要运行，先解释"}}`), nil
	})
	t.Cleanup(func() { _ = client.Close() })
	go func() { _ = client.Serve() }()

	var executions atomic.Int32
	provider := &feedbackProvider{}
	s := agent.NewSession(agent.SessionDeps{
		Config:      config.Default(),
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
		CollectTools: func(*sandbox.Config, agent.ToolCollectionOptions) []core.Tool {
			return []core.Tool{{Name: "sys_test", Metadata: map[string]string{"requires_permission": "true", "risk_level": "critical"}, Execute: func(context.Context, map[string]any) (string, error) {
				executions.Add(1)
				return "executed", nil
			}}}
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := s.Run(ctx, agent.RunRequest{Input: core.TextInput("run tool")}, agent.RunCallbacks{Decide: DecideViaACP(ctx, server, "session-1")})
	if err != nil || result.State != agent.RunCompleted {
		t.Fatalf("run = %+v, err = %v", result, err)
	}
	if requests.Load() != 1 || executions.Load() != 0 {
		t.Fatalf("permission requests = %d, executions = %d", requests.Load(), executions.Load())
	}
	for _, msg := range provider.messages {
		if msg.Role == "tool" && msg.ToolCallID == "call-1" && strings.Contains(msg.Content, "[tool not executed] user replied: 不要运行，先解释") {
			return
		}
	}
	t.Fatalf("model did not receive feedback tool result: %+v", provider.messages)
}
