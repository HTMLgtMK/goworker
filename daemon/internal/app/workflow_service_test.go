package app

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Workflow service smoke test: the config-driven shape starts its own SQLite
// store, serves GET /v1/features on the Unix socket, and cleans up on Stop.
// shortTempDir dodges the ~104 byte Unix socket path limit on darwin, where
// t.TempDir() paths are too long to bind.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "goworker-wf-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestWorkflowServiceServesFeatureConsoleSocket(t *testing.T) {
	dir := shortTempDir(t)
	service, err := newDaemonWorkflowService(WorkflowServiceOptions{
		DatabasePath:  filepath.Join(dir, "workflow", "workflow.db"),
		SocketPath:    filepath.Join(dir, "dispatch", "api.sock"),
		Authenticator: localWorkflowAuthenticator{},
		Authorizer:    localWorkflowAuthorizer{},
	})
	if err != nil {
		t.Fatalf("construct workflow service: %v", err)
	}
	if err := service.Start(); err != nil {
		t.Fatalf("start workflow service: %v", err)
	}
	t.Cleanup(func() { _ = service.Stop() })

	info, err := os.Stat(filepath.Join(dir, "dispatch", "api.sock"))
	if err != nil {
		t.Fatalf("socket not created: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("socket must be 0600, got %v", info.Mode().Perm())
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return net.Dial("unix", filepath.Join(dir, "dispatch", "api.sock"))
			},
		},
	}
	resp, err := client.Get("http://workflow/v1/features")
	if err != nil {
		t.Fatalf("GET /v1/features: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/features status = %d, want 200", resp.StatusCode)
	}
	var features []json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&features); err != nil {
		t.Fatalf("decode feature list: %v", err)
	}
	if len(features) != 0 {
		t.Fatalf("fresh store must return an empty feature list, got %d", len(features))
	}

	if err := service.Stop(); err != nil {
		t.Fatalf("stop workflow service: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "dispatch", "api.sock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket must be removed on Stop, got %v", err)
	}
}

// Start failure paths must not leak the socket or the database pool.
func TestWorkflowServiceStartFailureCleansUpSocket(t *testing.T) {
	dir := shortTempDir(t)
	socketPath := filepath.Join(dir, "dispatch", "api.sock")

	// First instance occupies the socket; the second Start must fail and leave
	// no stale artifacts behind, then the first must still stop cleanly.
	first, err := newDaemonWorkflowService(WorkflowServiceOptions{
		DatabasePath:  filepath.Join(dir, "wf-a.db"),
		SocketPath:    socketPath,
		Authenticator: localWorkflowAuthenticator{},
		Authorizer:    localWorkflowAuthorizer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Start(); err != nil {
		t.Fatalf("first start: %v", err)
	}
	t.Cleanup(func() { _ = first.Stop() })

	second, err := newDaemonWorkflowService(WorkflowServiceOptions{
		DatabasePath:  filepath.Join(dir, "wf-b.db"),
		SocketPath:    socketPath,
		Authenticator: localWorkflowAuthenticator{},
		Authorizer:    localWorkflowAuthorizer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Start(); err == nil {
		t.Fatal("second start must fail while the socket is occupied")
	}
	if _, err := os.Stat(socketPath); err != nil {
		t.Fatalf("first instance socket must survive a failed second start: %v", err)
	}
	if err := first.Stop(); err != nil {
		t.Fatalf("stop first: %v", err)
	}
	if _, err := os.Stat(socketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket must be removed after Stop, got %v", err)
	}
}
