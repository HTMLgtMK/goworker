package acpworker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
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

type stdioDeviceProvider struct {
	toolName string
	calls    int
}

func (*stdioDeviceProvider) Name() string  { return "test" }
func (*stdioDeviceProvider) Model() string { return "test" }
func (p *stdioDeviceProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	p.calls++
	if p.calls == 1 {
		return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{
			Role: "assistant",
			ToolCalls: []core.ToolCall{{ID: "call-1", Type: "function", Function: core.ToolCallFunction{
				Name: p.toolName, Arguments: `{}`,
			}}},
		}}}}, nil
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "done"}}}}, nil
}
func (*stdioDeviceProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("streaming unavailable")
}

type stdioDeviceCall struct {
	SessionID string          `json:"sessionId"`
	RunID     string          `json:"runId"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

func TestACPWorkerStdioAcceptEditsReviewAndHITLUseManagedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		risk         string
		wantReview   int
		wantApproval bool
	}{
		{name: "reviewer", risk: "medium", wantReview: 1},
		{name: "human approval", risk: "critical", wantApproval: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &stdioDeviceProvider{toolName: "sys_test_device"}
			review := &workerAllowReviewer{}
			callRequests := make(chan stdioDeviceCall, 1)
			permissionRequests := make(chan protocol.PermissionRequest, 1)
			cfg := config.Default()
			cfg.Session.DefaultApprovalMode = string(session.ApprovalModeAcceptEdits)
			deps := ACPWorkerDeps{
				Config: cfg,
				NewProvider: func(*config.Config) (core.Provider, error) {
					return provider, nil
				},
				NewReviewer: func(*config.Config) (middlewares.AutoReviewer, error) {
					return review, nil
				},
			}

			serverEnd, clientEnd := net.Pipe()
			server := ServeACPWorker(serverEnd, deps)
			t.Cleanup(func() { _ = server.Close() })
			client, err := aiacp.NewClient("stdio-worker-test", clientEnd, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			client.Handle(MethodDeviceTools, func(context.Context, json.RawMessage) (any, error) {
				return deviceToolsResponse{Tools: []DeviceToolDescriptor{{
					Name: "test_device", Description: "test device", Schema: `{"type":"object"}`, RiskLevel: tc.risk,
				}}}, nil
			})
			client.Handle(MethodDeviceCall, func(_ context.Context, params json.RawMessage) (any, error) {
				var request stdioDeviceCall
				if err := json.Unmarshal(params, &request); err != nil {
					return nil, err
				}
				callRequests <- request
				return deviceCallResponse{Result: "executed"}, nil
			})
			client.SetCallbacks(aiacp.ClientCallbacks{
				OnPermission: func(_ context.Context, request protocol.PermissionRequest) (string, error) {
					permissionRequests <- request
					return "allow_once", nil
				},
			})
			if _, err := client.Initialize(context.Background()); err != nil {
				t.Fatalf("initialize worker: %v", err)
			}
			sessionID, err := client.NewSession(context.Background(), t.TempDir())
			if err != nil {
				t.Fatalf("session/new: %v", err)
			}
			stop, err := client.Prompt(context.Background(), sessionID, []protocol.ContentBlock{protocol.TextBlock("run device tool")})
			if err != nil {
				t.Fatalf("session/prompt: %v", err)
			}
			if stop != protocol.StopEndTurn {
				t.Fatalf("stop reason = %q, want %q", stop, protocol.StopEndTurn)
			}

			select {
			case request := <-callRequests:
				if request.SessionID != sessionID || !strings.HasPrefix(request.RunID, "run-") || request.Name != "test_device" {
					t.Fatalf("device request = %+v, want manager-issued run identity for session %q", request, sessionID)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("worker did not relay the device call")
			}
			if review.calls != tc.wantReview {
				t.Fatalf("review calls = %d, want %d", review.calls, tc.wantReview)
			}
			if tc.wantApproval {
				select {
				case request := <-permissionRequests:
					if request.SessionID != sessionID || request.ToolCall.Name != "sys_test_device" {
						t.Fatalf("unexpected permission request: %+v", request)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("expected HITL permission request for critical device tool")
				}
			} else {
				select {
				case request := <-permissionRequests:
					t.Fatalf("unexpected HITL permission request after reviewer approval: %+v", request)
				default:
				}
			}
		})
	}
}
