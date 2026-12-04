package acpworker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/middlewares"
	"github.com/tinguo/goworker/ai-runtime/reviewer"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
)

type workerToolProvider struct{ calls int }

func (*workerToolProvider) Name() string  { return "test" }
func (*workerToolProvider) Model() string { return "test" }
func (p *workerToolProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	msg := core.Message{Role: "assistant", Content: "done"}
	if p.calls == 1 {
		msg = core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{ID: "call-1", Type: "function", Function: core.ToolCallFunction{Name: "test_device", Arguments: `{}`}}}}
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: msg}}}, nil
}
func (*workerToolProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("streaming unavailable")
}

type workerAllowReviewer struct{ calls int }

func (r *workerAllowReviewer) Review(context.Context, string) (reviewer.Verdict, error) {
	r.calls++
	return reviewer.VerdictAllow, nil
}

type workerReporter struct{ approvals int }

func (*workerReporter) Update(string, protocol.SessionUpdateBody) {}
func (*workerReporter) MessageChunk(string, string)               {}
func (r *workerReporter) RequestPermission(context.Context, string, protocol.PermissionRequest) (string, error) {
	r.approvals++
	return "", nil
}

type blockingWorkerProvider struct{ started chan struct{} }

func (*blockingWorkerProvider) Name() string  { return "test" }
func (*blockingWorkerProvider) Model() string { return "test" }
func (p *blockingWorkerProvider) Chat(ctx context.Context, _ *core.ChatRequest) (*core.ChatResponse, error) {
	close(p.started)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*blockingWorkerProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("streaming unavailable")
}

func TestACPWorkerManagedRunCancelsWithPrompt(t *testing.T) {
	provider := &blockingWorkerProvider{started: make(chan struct{})}
	sess := runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config:       config.Default(),
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider:  func(*config.Config) (core.Provider, error) { return provider, nil },
	})
	worker := &acpWorker{sessions: map[string]*runtimeagent.Session{"session": sess}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := worker.Run(ctx, "session", "run", &workerReporter{}); done <- err }()
	select {
	case <-provider.started:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop after cancellation")
	}
}

func TestACPWorkerAutoRunUsesManagedIdentity(t *testing.T) {
	cfg := config.Default()
	provider := &workerToolProvider{}
	review := &workerAllowReviewer{}
	executed := false
	sess := runtimeagent.NewSession(runtimeagent.SessionDeps{
		Config: cfg, InitialApprovalMode: session.ApprovalModeAuto,
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool {
			return []core.Tool{{Name: "test_device", Description: "device tool", Execute: func(context.Context, map[string]any) (string, error) {
				executed = true
				return "ok", nil
			}}}
		},
		NewProvider: func(*config.Config) (core.Provider, error) { return provider, nil },
		NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) { return review, nil },
	})
	worker := &acpWorker{sessions: map[string]*runtimeagent.Session{"session": sess}}
	reporter := &workerReporter{}
	if _, err := worker.Run(context.Background(), "session", "run", reporter); err != nil {
		t.Fatal(err)
	}
	if review.calls != 1 || !executed || reporter.approvals != 0 {
		t.Fatalf("review calls=%d executed=%t human approvals=%d", review.calls, executed, reporter.approvals)
	}
}
