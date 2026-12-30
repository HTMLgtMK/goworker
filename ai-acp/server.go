package aiacp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/tinguo/goworker/ai-acp/protocol"
	aisession "github.com/tinguo/goworker/ai-session"
)

// Reporter is the transport-independent way a session handler emits ACP
// events or asks the client for a permission decision. During session/new,
// updates are buffered until the new-session response is written; permission
// requests before that point fail with ErrSessionNotPublished.
type Reporter interface {
	Update(sessionID string, body protocol.SessionUpdateBody)
	MessageChunk(sessionID, text string)
	RequestPermission(ctx context.Context, sessionID string, req protocol.PermissionRequest) (string, error)
}

// ClientCapabilitiesProvider exposes capabilities declared by the ACP client.
type ClientCapabilitiesProvider interface {
	ClientCapabilities() protocol.ClientCapabilities
}

// ReverseCaller issues an application-defined reverse request to the ACP peer.
type ReverseCaller interface {
	Call(ctx context.Context, method string, params, result any) error
}

// SessionCreationAbortRegistrar lets a creator attach safe cleanup for a session
// whose session/new response is later proven not to have been sent.
type SessionCreationAbortRegistrar interface {
	SetSessionCreationAbort(abort func() error)
}

// SessionHandler handles session/prompt. It contains no task or daemon
// concepts; applications decide what a prompt means.
type SessionHandler interface {
	Prompt(ctx context.Context, sessionID string, prompt []protocol.ContentBlock, reporter Reporter) (string, error)
}

// InitializeReady runs after the successful initialize response is written to the
// transport. Clients must register reverse request handlers before initialize;
// a completed write does not mean the client has processed the response.
type InitializeReady interface {
	InitializeReady(ctx context.Context, reporter Reporter)
}

// SessionCreator is the application-owned session/new lifecycle adapter. It
// returns the canonical identity selected by the application; ACP never mints
// or translates session IDs. During creation, Reporter.Update calls are buffered
// until the response is published. RequestPermission is intentionally rejected
// before publication with ErrSessionNotPublished to avoid creation/client wait deadlocks.
type SessionCreator interface {
	CreateSession(ctx context.Context, req protocol.NewSessionRequest, reporter Reporter) (aisession.ID, error)
}

// SessionLoader is optional and is advertised during initialize when present.
// It receives the exact canonical ID requested on the wire.
type SessionLoader interface {
	LoadSession(ctx context.Context, sessionID aisession.ID, req protocol.LoadSessionRequest, reporter Reporter) error
}

// SessionLister is optional. A missing implementation makes session/list
// return a protocol error instead of inventing persistence semantics.
type SessionLister interface {
	ListSessions(ctx context.Context, req protocol.ListSessionsRequest) ([]protocol.SessionInfo, error)
}

// SessionModesProvider is optional and supplies the modes included in
// session/new and session/load responses.
type SessionModesProvider interface {
	SessionModes() *protocol.SessionModeState
}

type serverConfig struct {
	creator      SessionCreator
	loader       SessionLoader
	lister       SessionLister
	modes        SessionModesProvider
	capabilities []protocol.Capability
	creatorSet   bool
	loaderSet    bool
	listerSet    bool
	modesSet     bool
}

// ServerOption customizes optional session lifecycle adapters.
type ServerOption func(*serverConfig)

// WithAgentCapability adds a typed application capability to initialize.agentCapabilities.
// Capability implementations remain owned by the application package; ai-acp only marshals them.
func WithAgentCapability(capability protocol.Capability) ServerOption {
	return func(config *serverConfig) {
		config.capabilities = append(config.capabilities, capability)
	}
}

// WithSessionCreator registers the session/new adapter.
func WithSessionCreator(creator SessionCreator) ServerOption {
	return func(config *serverConfig) {
		config.creatorSet = true
		config.creator = creator
	}
}

// WithSessionLoader registers the session/load adapter. Passing nil explicitly
// disables handler auto-discovery, which is useful for compatibility adapters.
func WithSessionLoader(loader SessionLoader) ServerOption {
	return func(config *serverConfig) {
		config.loaderSet = true
		config.loader = loader
	}
}

// WithSessionLister registers the session/list adapter.
func WithSessionLister(lister SessionLister) ServerOption {
	return func(config *serverConfig) {
		config.listerSet = true
		config.lister = lister
	}
}

// WithSessionModesProvider registers the optional session modes provider.
func WithSessionModesProvider(modes SessionModesProvider) ServerOption {
	return func(config *serverConfig) {
		config.modesSet = true
		config.modes = modes
	}
}

// SessionCreatorCapabilities advertises capabilities belonging to the selected creator.
// Replacing or disabling that creator also removes its advertised capabilities.
type SessionCreatorCapabilities interface {
	SessionCreatorCapabilities() []protocol.Capability
}

// Server is the ACP Agent role. The application-facing handler only receives
// protocol session data; task routing stays outside this package.
type Server struct {
	*Peer
	handler SessionHandler
	config  serverConfig

	mu      sync.Mutex
	closed  bool
	cancels map[string]context.CancelFunc
	prompts sync.WaitGroup

	startOnce sync.Once
	doneOnce  sync.Once
	done      chan struct{}
	started   bool

	// initMu guards clientCaps: handleInitialize writes it from the read
	// loop while applications read it from prompt goroutines.
	initMu     sync.Mutex
	clientCaps protocol.ClientCapabilities
}

// NewServer constructs a server but does not start its read loop. Use Start
// after all application adapters have been installed, or use ServeConn.
func NewServer(rwc io.ReadWriteCloser, handler SessionHandler, options ...ServerOption) (*Server, error) {
	if handler == nil {
		return nil, errors.New("acp: nil session handler")
	}
	peer, err := NewPeer(rwc)
	if err != nil {
		return nil, err
	}
	config := serverConfig{}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	if !config.loaderSet {
		if loader, ok := handler.(SessionLoader); ok {
			config.loader = loader
		}
	}
	if !config.listerSet {
		if lister, ok := handler.(SessionLister); ok {
			config.lister = lister
		}
	}
	if !config.creatorSet {
		if creator, ok := handler.(SessionCreator); ok {
			config.creator = creator
		}
	}
	if provider, ok := config.creator.(SessionCreatorCapabilities); ok {
		config.capabilities = append(config.capabilities, provider.SessionCreatorCapabilities()...)
	}
	if !config.modesSet {
		if modes, ok := handler.(SessionModesProvider); ok {
			config.modes = modes
		}
	}

	s := &Server{
		Peer:    peer,
		handler: handler,
		config:  config,
		cancels: make(map[string]context.CancelFunc),
		done:    make(chan struct{}),
	}
	peer.Handle(protocol.MethodInitialize, s.handleInitialize)
	peer.Handle(protocol.MethodSessionList, s.handleSessionList)
	peer.Handle(protocol.MethodSessionNew, s.handleSessionNew)
	peer.Handle(protocol.MethodSessionLoad, s.handleSessionLoad)
	peer.Handle(protocol.MethodSessionPrompt, s.handlePrompt)
	peer.HandleNotification(protocol.MethodSessionCancel, s.handleCancel)
	return s, nil
}

// Start begins serving and closes Done only after the connection and all
// in-flight prompt handlers have stopped. A client disconnect no longer cancels
// in-flight prompts: they keep running detached until session/cancel or an
// explicit Server.Close (daemon shutdown).
func (s *Server) Start() {
	s.startOnce.Do(func() {
		s.mu.Lock()
		s.started = true
		s.mu.Unlock()
		s.Peer.Start()
		go func() {
			<-s.Peer.Done()
			s.prompts.Wait()
			s.doneOnce.Do(func() { close(s.done) })
		}()
	})
}

// Done signals that the transport and every active prompt have stopped.
func (s *Server) Done() <-chan struct{} { return s.done }

// ServeConn constructs and starts a server on an existing transport.
func ServeConn(rwc io.ReadWriteCloser, handler SessionHandler, options ...ServerOption) *Server {
	server, err := NewServer(rwc, handler, options...)
	if err != nil {
		panic(err)
	}
	server.Start()
	return server
}

// Close stops the transport and cancels active prompts.
func (s *Server) Close() error {
	s.cancelAll()
	err := s.Peer.Close()
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if !started {
		s.doneOnce.Do(func() { close(s.done) })
	}
	return err
}

type initializeResult struct {
	protocol.InitializeResponse
	ready func(ctx context.Context) `json:"-"`
}

func (r initializeResult) AfterResponseWritten(ctx context.Context) {
	if r.ready != nil {
		r.ready(ctx)
	}
}

func (s *Server) handleInitialize(_ context.Context, params json.RawMessage) (any, error) {
	var req protocol.InitializeRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, fmt.Errorf("acp: decode initialize: %w", err)
	}
	caps := protocol.AgentCapabilities{}
	if s.config.loader != nil {
		var err error
		caps, err = caps.With(protocol.LoadSessionCapability{})
		if err != nil {
			return nil, fmt.Errorf("acp: advertise loadSession: %w", err)
		}
	}
	for _, capability := range s.config.capabilities {
		var err error
		caps, err = caps.With(capability)
		if err != nil {
			return nil, fmt.Errorf("acp: advertise application capability: %w", err)
		}
	}
	s.initMu.Lock()
	s.clientCaps = req.ClientCapabilities
	s.initMu.Unlock()
	result := initializeResult{InitializeResponse: protocol.InitializeResponse{
		ProtocolVersion:   protocol.Version,
		AgentCapabilities: caps,
	}}
	if ready, ok := s.handler.(InitializeReady); ok {
		result.ready = func(ctx context.Context) { ready.InitializeReady(ctx, s) }
	}
	return result, nil
}

// ClientCapabilities returns the capabilities the peer declared during
// initialize. Before initialize it returns the zero value, whose Has reports
// false for every key.
func (s *Server) ClientCapabilities() protocol.ClientCapabilities {
	s.initMu.Lock()
	defer s.initMu.Unlock()
	return s.clientCaps
}

type sessionNewResult struct {
	protocol.NewSessionResponse
	reporter *sessionCreationReporter `json:"-"`
}

func (r sessionNewResult) AfterResponseWritten(ctx context.Context) {
	r.reporter.AfterResponseWritten(ctx)
}

func (r sessionNewResult) AfterResponseWriteFailed(ctx context.Context) {
	r.reporter.AfterResponseWriteFailed(ctx)
}

func (r sessionNewResult) AfterResponseWriteFailedWithOutcome(ctx context.Context, outcome protocol.ResponseWriteOutcome) {
	r.reporter.AfterResponseWriteFailedWithOutcome(ctx, outcome)
}

func (s *Server) handleSessionNew(ctx context.Context, params json.RawMessage) (any, error) {
	var req protocol.NewSessionRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, fmt.Errorf("acp: decode session/new: %w", err)
	}
	if s.config.creator == nil {
		return nil, &protocol.RPCError{Code: -32000, Message: "acp: session creation not supported"}
	}
	reporter := newSessionCreationReporter(ctx, s)
	sessionID, err := s.config.creator.CreateSession(ctx, req, reporter)
	if err != nil {
		reporter.discard()
		return nil, err
	}
	if err := sessionID.Validate(); err != nil {
		reporter.discard()
		return nil, fmt.Errorf("acp: session creator returned invalid session ID: %w", err)
	}
	response := sessionNewResult{
		NewSessionResponse: protocol.NewSessionResponse{SessionID: sessionID.String()},
		reporter:           reporter,
	}
	if s.config.modes != nil {
		response.Modes = s.config.modes.SessionModes()
	}
	return response, nil
}

func (s *Server) handleSessionList(ctx context.Context, params json.RawMessage) (any, error) {
	if s.config.lister == nil {
		return nil, &protocol.RPCError{Code: -32000, Message: "acp: session list not supported"}
	}
	var req protocol.ListSessionsRequest
	if len(params) != 0 && string(params) != "null" {
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, fmt.Errorf("acp: decode session/list: %w", err)
		}
	}
	sessions, err := s.config.lister.ListSessions(ctx, req)
	if err != nil {
		return nil, err
	}
	if sessions == nil {
		sessions = []protocol.SessionInfo{}
	}
	return protocol.ListSessionsResponse{Sessions: sessions}, nil
}

func (s *Server) handleSessionLoad(ctx context.Context, params json.RawMessage) (any, error) {
	var req protocol.LoadSessionRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, fmt.Errorf("acp: decode session/load: %w", err)
	}
	if req.SessionID == "" {
		return nil, errors.New("acp: session/load requires sessionId")
	}
	sessionID, err := aisession.ParseID(req.SessionID)
	if err != nil {
		return nil, fmt.Errorf("acp: session/load requires a valid sessionId: %w", err)
	}
	if s.config.loader == nil {
		return nil, &protocol.RPCError{Code: -32000, Message: "acp: session load not supported"}
	}
	if err := s.config.loader.LoadSession(ctx, sessionID, req, s); err != nil {
		return nil, err
	}
	response := protocol.LoadSessionResponse{}
	if s.config.modes != nil {
		response.Modes = s.config.modes.SessionModes()
	}
	return response, nil
}

func (s *Server) handlePrompt(ctx context.Context, params json.RawMessage) (any, error) {
	var req protocol.PromptRequest
	if err := json.Unmarshal(params, &req); err != nil {
		return nil, fmt.Errorf("acp: decode session/prompt: %w", err)
	}
	if req.SessionID == "" || len(req.Prompt) == 0 {
		return nil, errors.New("acp: session/prompt requires sessionId and prompt")
	}

	// Detach the run context from the request context: protocol.Conn cancels
	// request contexts when the transport closes, but a prompt run must survive
	// client disconnect/reconnect (脱管继续). Values (binding, client identity)
	// are preserved; cancellation is controlled by session/cancel or Close.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		return nil, protocol.ErrClosed
	}
	if _, active := s.cancels[req.SessionID]; active {
		s.mu.Unlock()
		cancel()
		return nil, &protocol.RPCError{Code: -32000, Message: fmt.Sprintf("acp: session %q already has an active prompt", req.SessionID)}
	}
	s.cancels[req.SessionID] = cancel
	s.prompts.Add(1)
	s.mu.Unlock()
	defer s.prompts.Done()
	defer func() {
		s.mu.Lock()
		delete(s.cancels, req.SessionID)
		s.mu.Unlock()
		cancel()
	}()

	stopReason, err := s.handler.Prompt(runCtx, req.SessionID, req.Prompt, s)
	if err != nil {
		return nil, err
	}
	if stopReason == "" {
		stopReason = protocol.StopEndTurn
	}
	return protocol.PromptResponse{StopReason: stopReason}, nil
}

func (s *Server) cancelAll() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	cancels := make([]context.CancelFunc, 0, len(s.cancels))
	for sessionID, cancel := range s.cancels {
		delete(s.cancels, sessionID)
		cancels = append(cancels, cancel)
	}
	s.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (s *Server) handleCancel(params json.RawMessage) {
	var req protocol.CancelNotification
	if err := json.Unmarshal(params, &req); err != nil || req.SessionID == "" {
		return
	}
	s.mu.Lock()
	cancel := s.cancels[req.SessionID]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Update sends a session/update notification to the client. Raw update bodies
// are forwarded without dropping extension fields.
func (s *Server) Update(sessionID string, body protocol.SessionUpdateBody) {
	if body.Raw != nil {
		_ = s.Notify(protocol.MethodSessionUpdate, struct {
			SessionID string          `json:"sessionId"`
			Update    json.RawMessage `json:"update"`
		}{SessionID: sessionID, Update: body.Raw})
		return
	}
	_ = s.Notify(protocol.MethodSessionUpdate, protocol.SessionUpdate{
		SessionID: sessionID,
		Update:    body,
	})
}

// MessageChunk is a convenience for the common agent message update.
func (s *Server) MessageChunk(sessionID, text string) {
	s.Update(sessionID, protocol.SessionUpdateBody{
		SessionUpdate: protocol.UpdateAgentMessageChunk,
		Content:       &protocol.ContentBlock{Type: "text", Text: text},
	})
}

// RequestPermission asks the client for a decision and returns its selected
// option ID. A cancelled or unknown outcome is treated as a denial.
func (s *Server) RequestPermission(ctx context.Context, sessionID string, req protocol.PermissionRequest) (string, error) {
	response, err := s.RequestPermissionResponse(ctx, sessionID, req)
	if err != nil {
		return "", err
	}
	if response.Outcome.Outcome != "selected" || response.Outcome.Content != nil {
		return "", nil
	}
	return response.Outcome.OptionID, nil
}

// RequestPermissionResponse preserves the structured response, including feedback.
func (s *Server) RequestPermissionResponse(ctx context.Context, sessionID string, req protocol.PermissionRequest) (protocol.PermissionResponse, error) {
	req.SessionID = sessionID
	var response protocol.PermissionResponse
	if err := s.Call(ctx, protocol.MethodSessionRequestPermission, req, &response); err != nil {
		var rpcErr *protocol.RPCError
		if errors.As(err, &rpcErr) && rpcErr.Code == protocol.CodeMethodNotFound {
			return protocol.PermissionResponse{}, ErrPermissionUnsupported
		}
		return protocol.PermissionResponse{}, fmt.Errorf("acp: request permission: %w", err)
	}
	return response, nil
}

// Call issues an application-defined reverse request over the same ACP peer.
func (s *Server) Call(ctx context.Context, method string, params, result any) error {
	return s.Peer.Call(ctx, method, params, result)
}

// ErrPermissionUnsupported distinguishes an agent that cannot answer a
// permission request from a client that explicitly denied it.
var ErrPermissionUnsupported = errors.New("acp: peer does not support session/request_permission")

// ErrSessionNotPublished means a creator attempted a permission request before
// the session/new response identified the session to the client.
var ErrSessionNotPublished = errors.New("acp: session/new response has not been written")

// ErrReverseCallUnsupported means a reporter target cannot issue peer requests.
var ErrReverseCallUnsupported = errors.New("acp: reporter target does not support reverse calls")
