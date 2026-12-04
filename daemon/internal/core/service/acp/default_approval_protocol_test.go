package acp

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-runtime/session"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

const defaultApprovalMethod = "x-goworker/session/defaults/get"

type defaultApprovalSource struct {
	*fakeSessionSource
	mode session.ApprovalMode
	err  error
}

func (s *defaultApprovalSource) DefaultApprovalMode() (session.ApprovalMode, error) {
	return s.mode, s.err
}

func TestDefaultApprovalProtocolBeforeSession(t *testing.T) {
	for _, tc := range []struct {
		name    string
		source  *defaultApprovalSource
		want    string
		wantErr bool
	}{
		{"manual", &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, mode: session.ApprovalModeManual}, "manual", false},
		{"auto", &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, mode: session.ApprovalModeAuto}, "auto", false},
		{"backend failure", &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, err: errors.New("invalid config")}, "", true},
		{"invalid backend mode", &defaultApprovalSource{fakeSessionSource: &fakeSessionSource{}, mode: "invalid"}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverEnd, clientEnd := net.Pipe()
			h := NewFrontendHandlerFactory(nil, nil, tc.source, NewSessionGate())().(*FrontendHandler)
			server, err := aiacp.NewServer(serverEnd, h, frontendSessionLifecycleOptions(h)...)
			if err != nil {
				t.Fatal(err)
			}
			registerXGWMethods(server, h)
			server.Start()
			t.Cleanup(func() { _ = server.Close() })
			client, err := aiacp.NewClient("defaults-test", clientEnd, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			if _, err := client.Initialize(context.Background()); err != nil {
				t.Fatal(err)
			}
			var capabilities xgwprotocol.CapabilitiesResult
			if err := client.Call(context.Background(), xgwprotocol.MethodCapabilities, nil, &capabilities); err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(capabilities.Methods, defaultApprovalMethod) {
				t.Fatalf("method not advertised: %v", capabilities.Methods)
			}
			var result struct {
				ApprovalMode string `json:"approvalMode"`
			}
			err = client.Call(context.Background(), defaultApprovalMethod, map[string]any{}, &result)
			if (err != nil) != tc.wantErr {
				t.Fatalf("call error = %v", err)
			}
			if !tc.wantErr && result.ApprovalMode != tc.want {
				t.Fatalf("mode = %q, want %q", result.ApprovalMode, tc.want)
			}
		})
	}
}
