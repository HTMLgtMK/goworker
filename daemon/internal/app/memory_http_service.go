package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	memory "github.com/tinguo/goworker/ai-memory"
	memoryserver "github.com/tinguo/goworker/ai-memory/server"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	appconfig "github.com/tinguo/goworker/daemon/internal/app/config"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

const memoryHTTPShutdownTimeout = 5 * time.Second

func readMemoryHTTPToken(path string) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Mode().Perm()&0o400 == 0 {
		return nil, errors.New("token file must be a private regular file")
	}
	if info.Size() > 4097 {
		return nil, errors.New("token file exceeds its size limit")
	}
	data, err := io.ReadAll(io.LimitReader(file, 4098))
	if err != nil {
		return nil, err
	}
	token := strings.TrimSpace(string(data))
	if len(token) < 32 || len(token) > 4096 {
		return nil, errors.New("token must contain between 32 and 4096 bytes")
	}
	return []byte(token), nil
}

func registerMemoryHTTPService(application *Application, options applicationOptions) error {
	if options.mode == "" || !application.Config.Memory.Service.HTTP.Enabled {
		return nil
	}
	if !application.Config.Memory.Enabled || application.Config.Memory.Backend != runtimeconfig.MemoryBackendService {
		return errors.New("memory HTTP: service backend must be enabled")
	}
	capability, ok := application.Engine.Capability(model.MemoryServiceCapability)
	if !ok {
		return errors.New("memory HTTP: memory service capability is unavailable")
	}
	service, ok := capability.(memory.Service)
	if !ok {
		return fmt.Errorf("memory HTTP: capability has type %T, want memory.Service", capability)
	}
	tokenPath := strings.TrimSpace(application.Config.Memory.Service.HTTP.TokenFile)
	if tokenPath == "" {
		return errors.New("memory HTTP: token file is required")
	}
	token, err := readMemoryHTTPToken(tokenPath)
	if err != nil {
		return fmt.Errorf("memory HTTP: read token file: %w", err)
	}
	handler := memoryserver.NewHandler(service, token)
	serviceLifecycle := newMemoryHTTPService(
		filepath.Join(appconfig.DefaultDir(), "memory.sock"), handler, memoryHTTPShutdownTimeout,
	)
	if err := application.Services.Register(serviceLifecycle); err != nil {
		return fmt.Errorf("memory HTTP: register service: %w", err)
	}
	return nil
}

type memoryHTTPService struct {
	path            string
	handler         http.Handler
	shutdownTimeout time.Duration
	server          *http.Server
	listener        net.Listener
	done            chan struct{}
	serveErr        error
	requestContext  context.Context
	cancelRequests  context.CancelFunc
}

func newMemoryHTTPService(path string, handler http.Handler, shutdownTimeout time.Duration) *memoryHTTPService {
	requestContext, cancelRequests := context.WithCancel(context.Background())
	return &memoryHTTPService{
		path: path, handler: handler, shutdownTimeout: shutdownTimeout, requestContext: requestContext, cancelRequests: cancelRequests,
		server: &http.Server{
			Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
			WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
			BaseContext: func(net.Listener) context.Context { return requestContext },
		},
		done: make(chan struct{}),
	}
}

func (s *memoryHTTPService) Name() string { return "memory-http" }

func (s *memoryHTTPService) Start() error {
	if s.handler == nil || s.path == "" {
		return errors.New("memory HTTP: socket path and handler are required")
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("memory HTTP: create socket directory: %w", err)
	}
	if err := os.Chmod(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("memory HTTP: secure socket directory: %w", err)
	}
	if info, err := os.Lstat(s.path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("memory HTTP: socket path is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", s.path, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return errors.New("memory HTTP: socket is already active")
		}
		if err := os.Remove(s.path); err != nil {
			return fmt.Errorf("memory HTTP: remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("memory HTTP: inspect socket path: %w", err)
	}
	listener, err := net.Listen("unix", s.path)
	if err != nil {
		return fmt.Errorf("memory HTTP: listen on Unix socket: %w", err)
	}
	if err := os.Chmod(s.path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(s.path)
		return fmt.Errorf("memory HTTP: secure Unix socket: %w", err)
	}
	s.listener = listener
	go func() {
		err := s.server.Serve(listener)
		if !errors.Is(err, http.ErrServerClosed) {
			s.serveErr = err
		}
		close(s.done)
	}()
	return nil
}

func (s *memoryHTTPService) Stop() error {
	if s.listener == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()
	shutdownErr := s.server.Shutdown(ctx)
	var closeErr error
	if shutdownErr != nil {
		s.cancelRequests()
		closeErr = s.server.Close()
	} else {
		s.cancelRequests()
	}
	<-s.done
	removeErr := os.Remove(s.path)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(shutdownErr, closeErr, s.serveErr, removeErr)
}
