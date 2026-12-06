package acp

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-runtime/session"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

const defaultApprovalSetMethod = "x-goworker/session/defaults/set"

type writableDefaultSource struct {
	*defaultApprovalSource
	err error
}

func (s *writableDefaultSource) DefaultApprovalModeWriteAvailable() bool { return true }
func (s *writableDefaultSource) SetDefaultApprovalMode(mode session.ApprovalMode) (session.ApprovalMode, error) {
	if s.err != nil {
		return "", s.err
	}
	s.mode = mode
	return mode, nil
}

type unavailableDefaultSource struct{ *writableDefaultSource }

func (*unavailableDefaultSource) DefaultApprovalModeWriteAvailable() bool { return false }

func TestDefaultApprovalSetUnavailableBackend(t *testing.T) {
	source := &unavailableDefaultSource{&writableDefaultSource{defaultApprovalSource: &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, mode: session.ApprovalModeManual}}}
	h := NewFrontendHandlerFactory(nil, nil, source, NewSessionGate(), func(string) bool { return true })().(*FrontendHandler)
	a, b := net.Pipe()
	server, err := aiacp.NewServer(a, h, frontendSessionLifecycleOptions(h)...)
	if err != nil {
		t.Fatal(err)
	}
	registerXGWMethods(server, h)
	server.Start()
	defer server.Close()
	client, err := aiacp.NewClient("unavailable-default", b, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var caps xgwprotocol.CapabilitiesResult
	if err := client.Call(ctx, xgwprotocol.MethodCapabilities, nil, &caps); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(caps.Methods, defaultApprovalSetMethod) {
		t.Fatalf("unavailable method advertised: %v", caps.Methods)
	}
	var result xgwprotocol.XSessionDefaultsSetResult
	if err := client.Call(ctx, defaultApprovalSetMethod, map[string]string{"approvalMode": "auto"}, &result); err == nil {
		t.Fatal("unavailable write succeeded")
	}
}

func TestDefaultApprovalSetWireAuthorization(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		t.Run(map[bool]string{true: "authorized", false: "denied"}[allowed], func(t *testing.T) {
			source := &writableDefaultSource{defaultApprovalSource: &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, mode: session.ApprovalModeManual}}
			h := NewFrontendHandlerFactory(nil, nil, source, NewSessionGate(), func(string) bool { return allowed })().(*FrontendHandler)
			a, b := net.Pipe()
			server, err := aiacp.NewServer(a, h, frontendSessionLifecycleOptions(h)...)
			if err != nil {
				t.Fatal(err)
			}
			registerXGWMethods(server, h)
			server.Start()
			t.Cleanup(func() { _ = server.Close() })
			client, err := aiacp.NewClient("set-default-test", b, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			ctx := context.Background()
			if _, err := client.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			var caps xgwprotocol.CapabilitiesResult
			if err := client.Call(ctx, xgwprotocol.MethodCapabilities, nil, &caps); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(caps.Methods, defaultApprovalSetMethod) != allowed {
				t.Fatalf("methods = %v", caps.Methods)
			}
			var result struct {
				ApprovalMode string `json:"approvalMode"`
			}
			err = client.Call(ctx, defaultApprovalSetMethod, map[string]string{"approvalMode": "auto"}, &result)
			if (err == nil) != allowed {
				t.Fatalf("set error = %v", err)
			}
			if allowed && (result.ApprovalMode != "auto" || source.mode != session.ApprovalModeAuto) {
				t.Fatalf("result=%#v mode=%s", result, source.mode)
			}
			if !allowed && source.mode != session.ApprovalModeManual {
				t.Fatal("unauthorized write mutated default")
			}
			if allowed {
				if err := client.Call(ctx, defaultApprovalSetMethod, map[string]string{"approvalMode": "accept_edits"}, &result); err != nil || result.ApprovalMode != "accept_edits" {
					t.Fatalf("accept_edits set = %#v, %v", result, err)
				}
				var current xgwprotocol.XSessionDefaultsGetResult
				if err := client.Call(ctx, xgwprotocol.MethodSessionDefaultsGet, map[string]any{}, &current); err != nil || current.ApprovalMode != xgwprotocol.SessionApprovalModeAcceptEdits {
					t.Fatalf("accept_edits get = %#v, %v", current, err)
				}
				for _, value := range []string{"", "invalid"} {
					if err := client.Call(ctx, defaultApprovalSetMethod, map[string]string{"approvalMode": value}, &result); err == nil {
						t.Fatalf("accepted invalid mode %q", value)
					}
				}
				for _, params := range []any{map[string]any{}, map[string]any{"approvalMode": nil}, map[string]any{"approvalMode": 1}} {
					if err := client.Call(ctx, defaultApprovalSetMethod, params, &result); err == nil {
						t.Fatalf("accepted invalid params %v", params)
					}
				}
				if err := client.Call(ctx, xgwprotocol.MethodSessionDefaultsGet, map[string]any{}, &current); err != nil || current.ApprovalMode != xgwprotocol.SessionApprovalModeAcceptEdits {
					t.Fatalf("get = %#v, %v", current, err)
				}
				source.err = errors.New("secret backend error")
				if err := client.Call(ctx, defaultApprovalSetMethod, map[string]string{"approvalMode": "manual"}, &result); err == nil || strings.Contains(err.Error(), "secret backend error") {
					t.Fatalf("backend failure leaked or accepted: %v", err)
				}
				if source.mode != session.ApprovalModeAcceptEdits {
					t.Fatal("failed write mutated mode")
				}
			}
		})
	}
}
