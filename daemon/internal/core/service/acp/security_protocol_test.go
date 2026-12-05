package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-acp/protocol"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func TestSessionSecurityRoutesAreCapabilityGated(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		security              model.SessionSecuritySource
		runs                  model.RunControlSource
		securityNotifications bool
		clientNotifications   bool
		want                  []string
		wantNotification      bool
	}{
		{name: "backend available", security: &protocolSecuritySource{}, want: []string{
			XMethodSessionSecurityGet, XMethodSessionSecuritySet,
			XMethodSessionSecurityRulesList, XMethodSessionSecurityRuleRevoke,
		}},
		{name: "event sender available", security: &protocolSecuritySource{}, runs: newFakeRunControl(), securityNotifications: true, clientNotifications: true, wantNotification: true},
		{name: "event sender with legacy client", security: &protocolSecuritySource{}, runs: newFakeRunControl(), securityNotifications: true},
		{name: "backend unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverConn, clientConn := net.Pipe()
			defer clientConn.Close()
			handler := &FrontendHandler{connectionID: "conn-test", security: tc.security, securityNotifications: tc.securityNotifications, clientSecurityNotifications: tc.clientNotifications, runs: tc.runs}
			server, err := aiacp.NewServer(serverConn, securityProtocolPromptHandler{})
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			defer server.Close()
			registerXGWMethods(server, handler)

			result, err := handler.xgwCapabilities(context.Background(), nil)
			if err != nil {
				t.Fatalf("xgwCapabilities: %v", err)
			}
			got := result.(xgwprotocol.CapabilitiesResult)
			for _, method := range tc.want {
				if !containsString(got.Methods, method) {
					t.Errorf("capabilities omit %q: %v", method, got.Methods)
				}
			}
			for _, method := range []string{xgwprotocol.MethodLegacyRulesImport} {
				if containsString(got.Methods, method) {
					t.Errorf("unimplemented legacy method %q advertised", method)
				}
			}
			if containsString(got.Methods, XMethodLegacyRulesPreview) {
				t.Errorf("legacy preview advertised without a preview backend: %v", got.Methods)
			}
			hasNotification := containsString(got.Notifications, xgwprotocol.NotificationSessionSecurityUpdated)
			if hasNotification != tc.wantNotification {
				t.Fatalf("security update notification advertised = %v, want %v: %v", hasNotification, tc.wantNotification, got.Notifications)
			}
			if (tc.security == nil) == containsString(got.Methods, XMethodSessionSecurityGet) {
				t.Fatalf("security get registration does not match backend availability: %v", got.Methods)
			}
		})
	}
}

func TestSessionSecurityInvalidationUsesAttachedSessionSubscription(t *testing.T) {
	const sessionID = "session-a"
	events := make(chan session.SessionEvent, 1)
	notifications := make(chan struct {
		method string
		params any
	}, 1)
	sink := securityNotificationSink{notifications: notifications}
	handler := &FrontendHandler{securityNotifications: true}
	handler.InitializeReady(context.Background(), &capsReporter{caps: decodeCaps(t, `{"x-goworker.session-security-notifications":{"version":1}}`)})
	sub := &xgwSubscription{sub: &trackedEventSubscription{events: events}, done: make(chan struct{})}
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		handler.pumpSessionEvents(sessionID, sub, events, sink)
	}()
	defer func() { sub.stop(); <-pumpDone }()

	events <- session.SessionEvent{
		SessionID: sessionID,
		Type:      "session.security.updated",
		Payload:   json.RawMessage(`{"sessionId":"session-a","revision":8}`),
	}
	select {
	case got := <-notifications:
		if got.method != xgwprotocol.NotificationSessionSecurityUpdated {
			t.Fatalf("notification method = %q", got.method)
		}
		notice, ok := got.params.(xgwprotocol.XSessionSecurityUpdatedNotification)
		if !ok {
			t.Fatalf("notification params type = %T", got.params)
		}
		if notice.Version != xgwprotocol.SessionSecurityVersion || notice.SessionID != sessionID || notice.Revision != 8 {
			t.Fatalf("notification = %+v", notice)
		}
	case <-time.After(time.Second):
		t.Fatal("security invalidation was not forwarded")
	}
}

func TestSessionSecurityInvalidationReachesEveryAttachedClient(t *testing.T) {
	const sessionID = "session-shared"
	hub, err := runtimeagent.NewEventHub(sessionID, nil)
	if err != nil {
		t.Fatalf("NewEventHub: %v", err)
	}
	defer hub.Close()
	runs := newFakeRunControl()
	runs.attachHub = hub

	clients := make([]chan struct {
		method string
		params any
	}, 2)
	handlers := make([]*FrontendHandler, 2)
	for i := range handlers {
		clients[i] = make(chan struct {
			method string
			params any
		}, 1)
		handler := &FrontendHandler{
			connectionID:          fmt.Sprintf("conn-%d", i),
			runs:                  runs,
			events:                securityNotificationSink{notifications: clients[i]},
			securityNotifications: true,
		}
		handler.InitializeReady(context.Background(), &capsReporter{caps: decodeCaps(t, `{"x-goworker.session-security-notifications":{"version":1}}`)})
		handlers[i] = handler
		if _, err := handler.xgwSessionAttach(context.Background(), mustJSON(t, XSessionAttachParams{
			SessionID: sessionID,
			Mode:      XAttachModeObserve,
		})); err != nil {
			t.Fatalf("client %d attach: %v", i, err)
		}
	}
	defer func() {
		for _, handler := range handlers {
			handler.Close()
		}
	}()

	payload, err := json.Marshal(sessionSecurityUpdatedTestPayload{SessionID: sessionID, Revision: 12})
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}
	if err := hub.Publish(runtimeagent.IngressEvent{Type: agentSessionSecurityUpdatedEvent, Payload: payload}); err != nil {
		t.Fatalf("publish security update: %v", err)
	}
	for i, notifications := range clients {
		select {
		case got := <-notifications:
			if got.method != xgwprotocol.NotificationSessionSecurityUpdated {
				t.Fatalf("client %d notification method = %q", i, got.method)
			}
			notice, ok := got.params.(xgwprotocol.XSessionSecurityUpdatedNotification)
			if !ok || notice.SessionID != sessionID || notice.Revision != 12 {
				t.Fatalf("client %d notification = %#v", i, got.params)
			}
		case <-time.After(time.Second):
			t.Fatalf("client %d did not receive security update", i)
		}
	}
}

type sessionSecurityUpdatedTestPayload struct {
	SessionID string `json:"sessionId"`
	Revision  uint64 `json:"revision"`
}

func TestSessionSecurityHandlersRejectUnauthorizedSessionAndClient(t *testing.T) {
	source := &protocolSecuritySource{
		clientID:  "authorized-client",
		sessionID: "session-a",
		state: session.SecurityState{
			ApprovalMode: session.ApprovalModeManual,
			Revision:     7,
			Rules:        []session.ScopedRule{{ID: "rule-a", ToolID: "bash", Scope: json.RawMessage(`{"command":"git status"}`)}},
		},
	}
	h := &FrontendHandler{connectionID: "unauthorized-client", security: source}
	expected := uint64(7)
	requests := []struct {
		name   string
		method func() (any, error)
	}{
		{name: "get", method: func() (any, error) {
			return h.xgwSessionSecurityGet(context.Background(), mustJSON(t, XSessionSecurityGetParams{Version: 1, SessionID: "session-a"}))
		}},
		{name: "set", method: func() (any, error) {
			return h.xgwSessionSecuritySet(context.Background(), mustJSON(t, XSessionSecuritySetParams{
				Version: 1, SessionID: "session-a", ExpectedRevision: &expected, ApprovalMode: xgwprotocol.SessionApprovalModeAuto,
			}))
		}},
	}
	for _, request := range requests {
		t.Run(request.name, func(t *testing.T) {
			if _, err := request.method(); err == nil || !strings.Contains(err.Error(), "control lease denied") {
				t.Fatalf("unauthorized request error = %v", err)
			}
		})
	}
	if source.state.Revision != expected || source.state.ApprovalMode != session.ApprovalModeManual || len(source.state.Rules) != 1 {
		t.Fatalf("unauthorized requests changed security state: %+v", source.state)
	}
	if source.calls != len(requests) {
		t.Fatalf("authorized source calls = %d, want one fenced denial per request", source.calls)
	}
}

func TestSessionSecurityInvalidationRequiresServerAndClientNegotiation(t *testing.T) {
	const sessionID = "session-a"
	event := session.SessionEvent{
		SessionID: sessionID,
		Type:      "session.security.updated",
		Payload:   json.RawMessage(`{"sessionId":"session-a","revision":8}`),
	}
	for _, tc := range []struct {
		name           string
		serverSupports bool
		clientCaps     string
		wantNotify     bool
	}{
		{name: "both sides support notification", serverSupports: true, clientCaps: `{"x-goworker.session-security-notifications":{"version":1}}`, wantNotify: true},
		{name: "server sender unavailable", clientCaps: `{"x-goworker.session-security-notifications":{"version":1}}`},
		{name: "legacy client did not negotiate", serverSupports: true, clientCaps: `{}`},
		{name: "client negotiated unsupported version", serverSupports: true, clientCaps: `{"x-goworker.session-security-notifications":{"version":2}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notifications := make(chan struct {
				method string
				params any
			}, 1)
			handler := &FrontendHandler{securityNotifications: tc.serverSupports}
			handler.InitializeReady(context.Background(), &capsReporter{caps: decodeCaps(t, tc.clientCaps)})
			if err := handler.notifySessionEvent(sessionID, event, securityNotificationSink{notifications: notifications}); err != nil {
				t.Fatalf("notifySessionEvent: %v", err)
			}
			if tc.wantNotify {
				if len(notifications) != 1 {
					t.Fatalf("notification count = %d, want 1", len(notifications))
				}
				if got := (<-notifications).method; got != xgwprotocol.NotificationSessionSecurityUpdated {
					t.Fatalf("notification method = %q", got)
				}
				return
			}
			if len(notifications) != 0 {
				t.Fatalf("unsupported notification was sent: %+v", <-notifications)
			}
		})
	}
}

type securityNotificationSink struct {
	notifications chan<- struct {
		method string
		params any
	}
}

func (s securityNotificationSink) Notify(method string, params any) error {
	s.notifications <- struct {
		method string
		params any
	}{method: method, params: params}
	return nil
}

func TestLegacyRulesPreviewRouteIsCapabilityGatedAndRoutesIdentity(t *testing.T) {
	candidate := xgwprotocol.XLegacyRuleCandidate{
		ID: "legacy_abc", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
		CommandPrefix: []string{"git", "status"}, Scope: json.RawMessage(`{"kind":"legacy_command_prefix","match":"git status"}`),
		Risk: "medium", Effects: []string{"file_read", "network"}, Importable: false,
		Reason: "legacy command scope has no verified session-tool binding",
	}
	source := &protocolLegacyRulesSource{candidates: []xgwprotocol.XLegacyRuleCandidate{candidate}}
	h := NewFrontendHandlerFactory(nil, nil, source, nil)().(*FrontendHandler)
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	server, err := aiacp.NewServer(serverConn, securityProtocolPromptHandler{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer server.Close()
	registerXGWMethods(server, h)

	capabilitiesValue, err := h.xgwCapabilities(context.Background(), nil)
	if err != nil {
		t.Fatalf("xgwCapabilities: %v", err)
	}
	if got := capabilitiesValue.(xgwprotocol.CapabilitiesResult); !containsString(got.Methods, XMethodLegacyRulesPreview) {
		t.Fatalf("legacy preview method not advertised: %v", got.Methods)
	}

	req := XLegacyRulesPreviewParams{Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a"}
	value, err := h.xgwLegacyRulesPreview(context.Background(), mustJSON(t, req))
	if err != nil {
		t.Fatalf("legacy preview: %v", err)
	}
	result := value.(XLegacyRulesPreviewResult)
	if result.Version != xgwprotocol.SessionSecurityVersion || result.SessionID != req.SessionID || len(result.Candidates) != 1 || !reflect.DeepEqual(result.Candidates[0], candidate) {
		t.Fatalf("legacy preview result = %+v", result)
	}
	if source.calls != 1 || source.lastSessionID != req.SessionID || source.lastClientID != h.connectionID {
		t.Fatalf("preview source called %d times with session/client %q/%q", source.calls, source.lastSessionID, source.lastClientID)
	}

	req.Version++
	if _, err := h.xgwLegacyRulesPreview(context.Background(), mustJSON(t, req)); err == nil {
		t.Fatal("legacy preview accepted unsupported version")
	}
	if source.calls != 1 {
		t.Fatalf("invalid version reached legacy preview source; calls = %d", source.calls)
	}
}

type protocolLegacyRulesSource struct {
	model.SessionSource
	candidates    []xgwprotocol.XLegacyRuleCandidate
	lastSessionID string
	lastClientID  string
	calls         int
}

func (s *protocolLegacyRulesSource) PreviewLegacyRules(sessionID, clientID string) ([]xgwprotocol.XLegacyRuleCandidate, error) {
	s.calls++
	s.lastSessionID = sessionID
	s.lastClientID = clientID
	return append([]xgwprotocol.XLegacyRuleCandidate(nil), s.candidates...), nil
}

func TestSessionSecurityInitializeCapabilityMatchesBackendAvailability(t *testing.T) {
	for _, tc := range []struct {
		name     string
		security model.SessionSecuritySource
		want     bool
	}{
		{name: "backend available", security: &protocolSecuritySource{}, want: true},
		{name: "backend unavailable", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverConn, clientConn := net.Pipe()
			frontend := &FrontendHandler{connectionID: "conn-test", security: tc.security}
			service := NewService(func() aiacp.SessionHandler { return frontend }, nil)
			accepted := make(chan struct{})
			go func() {
				service.accept(serverConn)
				close(accepted)
			}()

			client, err := aiacp.NewClient("test", clientConn, nil)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			initialized, err := client.Initialize(ctx)
			if err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if got := initialized.AgentCapabilities.Has(xgwprotocol.SessionSecurityCapabilityKey); got != tc.want {
				t.Fatalf("session security capability advertised = %v, want %v", got, tc.want)
			}
			if tc.want {
				capability, ok := initialized.AgentCapabilities.Get(xgwprotocol.SessionSecurityCapabilityKey)
				if !ok {
					t.Fatal("session security capability missing from initialize response")
				}
				encoded, err := json.Marshal(capability)
				if err != nil {
					t.Fatalf("marshal session security capability: %v", err)
				}
				if strings.Contains(string(encoded), "persistence") {
					t.Fatalf("API capability falsely claims persistence: %s", encoded)
				}
			}
			_ = client.Close()
			select {
			case <-accepted:
			case <-ctx.Done():
				t.Fatal("service accept did not finish after client close")
			}
		})
	}
}

func TestSessionSecurityHandlersValidateVersionAndFenceRevision(t *testing.T) {
	source := &protocolSecuritySource{
		clientID:  "conn-test",
		sessionID: "session-a",
		state: session.SecurityState{
			ApprovalMode: session.ApprovalModeManual,
			Revision:     7,
			Rules: []session.ScopedRule{{
				ID: "rule-a", ToolID: "fs_write", Scope: json.RawMessage(`{"path":"workspace/**"}`),
				Risk: "low", Effects: []string{"write"},
			}},
		},
	}
	h := &FrontendHandler{connectionID: "conn-test", security: source}

	var versionedGet XSessionSecurityGetParams
	if err := json.Unmarshal([]byte(`{"version":1,"sessionId":"session-a"}`), &versionedGet); err != nil {
		t.Fatal(err)
	}
	gotValue, err := h.xgwSessionSecurityGet(context.Background(), mustJSON(t, versionedGet))
	if err != nil {
		t.Fatalf("security get: %v", err)
	}
	got := gotValue.(XSessionSecurityGetResult)
	if got.Version != xgwprotocol.SessionSecurityVersion || got.SessionID != "session-a" || got.Revision != 7 || !got.PersistenceAvailable || len(got.Rules) != 1 {
		t.Fatalf("security get result = %+v", got)
	}
	if source.lastClientID != "conn-test" || source.lastSessionID != "session-a" {
		t.Fatalf("source routed using client/session = %q/%q", source.lastClientID, source.lastSessionID)
	}

	badVersion := XSessionSecurityGetParams{Version: 999, SessionID: "session-a"}
	if _, err := h.xgwSessionSecurityGet(context.Background(), mustJSON(t, badVersion)); err == nil {
		t.Fatal("security get accepted unsupported API version")
	}
	if source.calls != 1 {
		t.Fatalf("invalid version reached security source; calls = %d", source.calls)
	}

	expected := uint64(7)
	setReq := XSessionSecuritySetParams{Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &expected, ApprovalMode: xgwprotocol.SessionApprovalModeAuto}
	setValue, err := h.xgwSessionSecuritySet(context.Background(), mustJSON(t, setReq))
	if err != nil {
		t.Fatalf("security set: %v", err)
	}
	setResult := setValue.(XSessionSecuritySetResult)
	if setResult.Revision != 8 || setResult.ApprovalMode != xgwprotocol.SessionApprovalModeAuto {
		t.Fatalf("security set result = %+v", setResult)
	}

	stale := uint64(7)
	setReq.ExpectedRevision = &stale
	if _, err := h.xgwSessionSecuritySet(context.Background(), mustJSON(t, setReq)); err == nil {
		t.Fatal("security set accepted stale revision")
	}
	if source.state.Revision != 8 || source.state.ApprovalMode != session.ApprovalModeAuto {
		t.Fatalf("stale write changed state: %+v", source.state)
	}

	listValue, err := h.xgwSessionSecurityRulesList(context.Background(), mustJSON(t, XSessionSecurityRulesListParams{Version: 1, SessionID: "session-a"}))
	if err != nil {
		t.Fatalf("security rules list: %v", err)
	}
	listed := listValue.(XSessionSecurityRulesListResult)
	if listed.Revision != 8 || len(listed.Rules) != 1 || listed.Rules[0].ID != "rule-a" {
		t.Fatalf("security rules list result = %+v", listed)
	}

	revokeRevision := uint64(8)
	revokeReq := XSessionSecurityRuleRevokeParams{Version: 1, SessionID: "session-a", RuleID: "rule-a", ExpectedRevision: &revokeRevision}
	revokeValue, err := h.xgwSessionSecurityRuleRevoke(context.Background(), mustJSON(t, revokeReq))
	if err != nil {
		t.Fatalf("security rule revoke: %v", err)
	}
	if result := revokeValue.(XSessionSecurityRuleRevokeResult); result.Revision != 9 {
		t.Fatalf("security rule revoke result = %+v", result)
	}

	manualRevision := uint64(9)
	manualReq := XSessionSecuritySetParams{Version: 1, SessionID: "session-a", ExpectedRevision: &manualRevision, ApprovalMode: xgwprotocol.SessionApprovalModeManual}
	manualValue, err := h.xgwSessionSecuritySet(context.Background(), mustJSON(t, manualReq))
	if err != nil {
		t.Fatalf("security set manual: %v", err)
	}
	manualResult := manualValue.(XSessionSecuritySetResult)
	if manualResult.Revision != 10 || manualResult.ApprovalMode != xgwprotocol.SessionApprovalModeManual {
		t.Fatalf("manual security set result = %+v", manualResult)
	}
}

func TestSessionSecuritySetAcceptEdits(t *testing.T) {
	expected := uint64(7)
	source := &protocolSecuritySource{
		clientID:  "conn-test",
		sessionID: "session-a",
		state: session.SecurityState{
			ApprovalMode: session.ApprovalModeManual,
			Revision:     expected,
		},
	}
	h := &FrontendHandler{connectionID: "conn-test", security: source}
	req := XSessionSecuritySetParams{
		Version:          xgwprotocol.SessionSecurityVersion,
		SessionID:        "session-a",
		ExpectedRevision: &expected,
		ApprovalMode:     xgwprotocol.SessionApprovalModeAcceptEdits,
	}

	value, err := h.xgwSessionSecuritySet(context.Background(), mustJSON(t, req))
	if err != nil {
		t.Fatalf("accept_edits set error = %v", err)
	}
	result := value.(XSessionSecuritySetResult)
	if result.ApprovalMode != xgwprotocol.SessionApprovalModeAcceptEdits || result.Revision != expected+1 {
		t.Fatalf("result = %+v", result)
	}
	if source.calls != 1 || source.state.ApprovalMode != session.ApprovalModeAcceptEdits || source.state.Revision != expected+1 {
		t.Fatalf("source calls=%d state=%+v", source.calls, source.state)
	}
}

func TestSessionSecurityGetDoesNotClaimPersistenceForMemorySession(t *testing.T) {
	const sessionID = "session-memory"
	manager := runtimeagent.NewSessionManager()
	runtime := runtimeagent.NewSessionRuntime(sessionID, runtimeagent.NewSession(runtimeagent.SessionDeps{}))
	if err := manager.Register(runtime); err != nil {
		t.Fatalf("Register: %v", err)
	}
	control := agentcontrol.NewService(manager, protocolSecurityRouter{runtime: runtime}, nil)
	h := &FrontendHandler{connectionID: "conn-test", security: control}
	req := XSessionSecurityGetParams{Version: xgwprotocol.SessionSecurityVersion, SessionID: sessionID}

	result, err := h.xgwSessionSecurityGet(context.Background(), mustJSON(t, req))
	if err != nil {
		t.Fatalf("memory session get: %v", err)
	}
	state := result.(XSessionSecurityGetResult)
	if state.PersistenceAvailable || state.ApprovalMode != xgwprotocol.SessionApprovalModeManual {
		t.Fatalf("memory session get = %+v", state)
	}
}

func TestSessionSecurityHandlersRejectMissingExpectedRevision(t *testing.T) {
	source := &protocolSecuritySource{clientID: "conn-test", sessionID: "session-a", state: session.SecurityState{ApprovalMode: session.ApprovalModeManual}}
	h := &FrontendHandler{connectionID: "conn-test", security: source}
	setReq := XSessionSecuritySetParams{Version: 1, SessionID: "session-a", ApprovalMode: xgwprotocol.SessionApprovalModeAuto}
	if _, err := h.xgwSessionSecuritySet(context.Background(), mustJSON(t, setReq)); err == nil {
		t.Fatal("security set accepted missing expectedRevision")
	}
	revokeReq := XSessionSecurityRuleRevokeParams{Version: 1, SessionID: "session-a", RuleID: "rule-a"}
	if _, err := h.xgwSessionSecurityRuleRevoke(context.Background(), mustJSON(t, revokeReq)); err == nil {
		t.Fatal("security rule revoke accepted missing expectedRevision")
	}
	if source.calls != 0 {
		t.Fatalf("invalid requests reached source; calls = %d", source.calls)
	}
}

type protocolSecurityRouter struct {
	runtime *runtimeagent.SessionRuntime
}

func (r protocolSecurityRouter) RouteSession(sessionID string) *runtimeagent.SessionRuntime {
	if r.runtime != nil && r.runtime.ID == sessionID {
		return r.runtime
	}
	return nil
}

type protocolSecuritySource struct {
	clientID      string
	sessionID     string
	lastClientID  string
	lastSessionID string
	state         session.SecurityState
	calls         int
}

func (*protocolSecuritySource) SecurityPersistenceAvailable(string) bool { return true }

func (s *protocolSecuritySource) GetSecurityState(sessionID, clientID string) (session.SecurityState, error) {
	s.calls++
	if err := s.authorize(sessionID, clientID); err != nil {
		return session.SecurityState{}, err
	}
	return cloneProtocolSecurityState(s.state), nil
}

func (s *protocolSecuritySource) SetApprovalModeAtRevision(sessionID, clientID string, expectedRevision uint64, mode session.ApprovalMode) (session.SecurityState, error) {
	s.calls++
	if err := s.authorize(sessionID, clientID); err != nil {
		return session.SecurityState{}, err
	}
	if s.state.Revision != expectedRevision {
		return session.SecurityState{}, session.ErrSecurityRevisionConflict
	}
	s.state.ApprovalMode = mode
	s.state.Revision++
	return cloneProtocolSecurityState(s.state), nil
}

func (s *protocolSecuritySource) RevokeScopedRuleAtRevision(sessionID, clientID, ruleID string, expectedRevision uint64) (session.SecurityState, error) {
	s.calls++
	if err := s.authorize(sessionID, clientID); err != nil {
		return session.SecurityState{}, err
	}
	if s.state.Revision != expectedRevision {
		return session.SecurityState{}, session.ErrSecurityRevisionConflict
	}
	for i, rule := range s.state.Rules {
		if rule.ID == ruleID {
			s.state.Rules = append(s.state.Rules[:i], s.state.Rules[i+1:]...)
			s.state.Revision++
			return cloneProtocolSecurityState(s.state), nil
		}
	}
	return session.SecurityState{}, errors.New("rule not found")
}

func (s *protocolSecuritySource) authorize(sessionID, clientID string) error {
	s.lastSessionID, s.lastClientID = sessionID, clientID
	if sessionID != s.sessionID || clientID != s.clientID {
		return errors.New("control lease denied")
	}
	return nil
}

type securityProtocolPromptHandler struct{}

func (securityProtocolPromptHandler) Prompt(context.Context, string, []protocol.ContentBlock, aiacp.Reporter) (string, error) {
	return "", nil
}

func mustJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal params: %v", err)
	}
	return data
}

func cloneProtocolSecurityState(state session.SecurityState) session.SecurityState {
	state.Rules = append([]session.ScopedRule(nil), state.Rules...)
	return state
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
