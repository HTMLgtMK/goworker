package app

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	"github.com/tinguo/goworker/ai-memory/retriever"
	memoryserver "github.com/tinguo/goworker/ai-memory/server"
	"github.com/tinguo/goworker/ai-memory/store/sqlite"
	appconfig "github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/engine"
	coreservice "github.com/tinguo/goworker/daemon/internal/core/service"
)

func newAuthenticatedMemoryHandler(t *testing.T) (http.Handler, memory.Service) {
	t.Helper()
	owner := memory.OwnerID("owner_http_drain_test_0123456789abcdef0123456789abcdef")
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "memory.sqlite"), owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	authority, err := memory.NewAuthority(owner)
	if err != nil {
		t.Fatal(err)
	}
	service, err := memory.NewService(owner, store, memory.ServiceOptions{
		Searcher: retriever.New(owner, store), Authority: authority,
		ManagementGrant: authority.IssueManagementGrant(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return memoryserver.NewHandler(service, []byte("memory-http-test-token-with-sufficient-entropy-42")), service
}

func TestMemoryHTTPServiceDrainsAuthenticatedMutationBeforeShutdown(t *testing.T) {
	handler, service := newAuthenticatedMemoryHandler(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	serviceHTTP := newMemoryHTTPService(memoryHTTPSocketPath(t), http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer memory-http-test-token-with-sufficient-entropy-42" {
			http.Error(writer, "unauthorized", http.StatusUnauthorized)
			return
		}
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-release:
			handler.ServeHTTP(writer, request)
		case <-request.Context().Done():
		}
	}), time.Second)
	if err := serviceHTTP.Start(); err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return net.Dial("unix", serviceHTTP.path)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	responseDone := make(chan *http.Response, 1)
	requestErr := make(chan error, 1)
	go func() {
		request, err := http.NewRequest(http.MethodPost, "http://unix/api/v1/memory/items", strings.NewReader(`{"key":"manual:drain","category":"knowledge","scope":{"kind":"global"},"content":"write completed during drain"}`))
		if err != nil {
			requestErr <- err
			return
		}
		request.Header.Set("Authorization", "Bearer memory-http-test-token-with-sufficient-entropy-42")
		request.Header.Set("Content-Type", "application/json")
		response, err := client.Do(request)
		if err != nil {
			requestErr <- err
			return
		}
		responseDone <- response
	}()
	<-entered
	stopDone := make(chan error, 1)
	go func() { stopDone <- serviceHTTP.Stop() }()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before authenticated mutation drained: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	newRequestDone := make(chan error, 1)
	go func() {
		request, err := http.NewRequest(http.MethodGet, "http://unix/api/v1/memory/health", nil)
		if err != nil {
			newRequestDone <- err
			return
		}
		request.Header.Set("Authorization", "Bearer memory-http-test-token-with-sufficient-entropy-42")
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
		}
		newRequestDone <- err
	}()
	close(release)
	select {
	case err := <-requestErr:
		t.Fatalf("authenticated mutation failed: %v", err)
	case response := <-responseDone:
		_ = response.Body.Close()
		if response.StatusCode != http.StatusCreated {
			t.Fatalf("mutation status=%d, want 201", response.StatusCode)
		}
	}
	select {
	case err := <-newRequestDone:
		if err == nil {
			t.Fatal("HTTP service admitted a new request during shutdown")
		}
	case <-time.After(time.Second):
		t.Fatal("new HTTP request did not resolve during shutdown")
	}
	if err := <-stopDone; err != nil {
		t.Fatalf("Stop() = %v", err)
	}
	items, err := service.List(context.Background(), memory.Actor{Kind: memory.ActorOperator, ID: "drain-test"}, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 10,
	})
	if err != nil || len(items) != 1 || items[0].Content != "write completed during drain" {
		t.Fatalf("drained mutation state = %+v, err=%v", items, err)
	}
}

func TestMemoryHTTPServiceCancelsAuthenticatedMutationWithoutPartialWrite(t *testing.T) {
	_, service := newAuthenticatedMemoryHandler(t)
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	serviceHTTP := newMemoryHTTPService(memoryHTTPSocketPath(t), http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer memory-http-test-token-with-sufficient-entropy-42" {
			http.Error(writer, "unauthorized", http.StatusUnauthorized)
			return
		}
		close(entered)
		<-request.Context().Done()
		close(cancelled)
	}), 20*time.Millisecond)
	if err := serviceHTTP.Start(); err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return net.Dial("unix", serviceHTTP.path)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	go func() {
		request, _ := http.NewRequest(http.MethodPost, "http://unix/api/v1/memory/items", strings.NewReader(`{"key":"manual:drain-timeout","category":"knowledge","scope":{"kind":"global"},"content":"must not commit"}`))
		request.Header.Set("Authorization", "Bearer memory-http-test-token-with-sufficient-entropy-42")
		request.Header.Set("Content-Type", "application/json")
		_, _ = client.Do(request)
	}()
	<-entered
	if err := serviceHTTP.Stop(); err == nil {
		t.Fatal("Stop succeeded despite an admitted mutation exceeding drain timeout")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("admitted mutation handler was not cancelled")
	}
	items, err := service.List(context.Background(), memory.Actor{Kind: memory.ActorOperator, ID: "drain-test"}, memory.SearchQuery{
		Scope: memory.Scope{Kind: memory.ScopeGlobal}, Categories: []memory.Category{memory.CategoryKnowledge}, Limit: 10,
	})
	if err != nil || len(items) != 0 {
		t.Fatalf("timed-out mutation partially committed: items=%+v err=%v", items, err)
	}
}

func TestMemoryHTTPServiceIsDisabledByDefault(t *testing.T) {
	cfg := appconfig.Default()
	cfg.Frontend.ACP.Enabled = false
	if cfg.Memory.Service.HTTP.Enabled {
		t.Fatal("memory HTTP listener is enabled by default")
	}
	application := &Application{Config: cfg, Engine: engine.NewEngine(cfg, cfg.ToRuntime(), nil), Services: coreservice.NewRegistry()}
	if err := registerServices(application, applicationOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := application.Services.Get("memory-http"); ok {
		t.Fatal("default composition registered the memory HTTP listener")
	}
}

func TestMemoryHTTPServiceIsOmittedFromEmbeddedComposition(t *testing.T) {
	cfg := appconfig.Default()
	cfg.Frontend.ACP.Enabled = false
	cfg.Memory.Service.HTTP.Enabled = true
	application := &Application{Config: cfg, Engine: engine.NewEngine(cfg, cfg.ToRuntime(), nil), Services: coreservice.NewRegistry()}
	if err := registerServices(application, applicationOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := application.Services.Get("memory-http"); ok {
		t.Fatal("embedded composition registered the memory HTTP listener")
	}
}

func TestMemoryHTTPServiceDrainsAdmittedHandlerBeforeStop(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	service := newMemoryHTTPService(memoryHTTPSocketPath(t), http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		writer.WriteHeader(http.StatusNoContent)
	}), time.Second)
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(service.path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %v, %v; want 0600", info, err)
	}

	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return net.Dial("unix", service.path)
	}}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	responseDone := make(chan *http.Response, 1)
	requestErr := make(chan error, 1)
	go func() {
		response, err := client.Get("http://unix/blocked")
		if err != nil {
			requestErr <- err
			return
		}
		responseDone <- response
	}()
	<-entered

	stopDone := make(chan error, 1)
	go func() { stopDone <- service.Stop() }()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before admitted handler drained: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-requestErr:
		t.Fatalf("admitted request failed: %v", err)
	case response := <-responseDone:
		_ = response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			t.Fatalf("response status = %d, want 204", response.StatusCode)
		}
	}
	if err := <-stopDone; err != nil {
		t.Fatalf("Stop() = %v", err)
	}
}

func TestMemoryHTTPServiceCancelsHandlerAfterDrainTimeout(t *testing.T) {
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	service := newMemoryHTTPService(memoryHTTPSocketPath(t), http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		close(entered)
		<-request.Context().Done()
		close(cancelled)
	}), 20*time.Millisecond)
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return net.Dial("unix", service.path)
	}}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	go func() { _, _ = client.Get("http://unix/blocked") }()
	<-entered
	if err := service.Stop(); err == nil {
		t.Fatal("Stop succeeded despite a handler exceeding the drain timeout")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("handler context was not cancelled after timeout")
	}
}

func memoryHTTPSocketPath(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "mh-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	return filepath.Join(directory, "memory.sock")
}
