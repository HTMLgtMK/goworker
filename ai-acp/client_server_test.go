package aiacp

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	aisession "github.com/tinguo/goworker/ai-session"
)

type lifecycleHandler struct {
	mu       sync.Mutex
	created  string
	cwd      string
	prompt   string
	updates  int
	loaded   string
	blocking bool
	entered  chan struct{}
	createdN int
}

func (h *lifecycleHandler) CreateSession(_ context.Context, req protocol.NewSessionRequest, _ Reporter) (aisession.ID, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.createdN++
	sessionID := aisession.ID("managed-" + strconv.Itoa(h.createdN))
	h.created, h.cwd = sessionID.String(), req.Cwd
	return sessionID, nil
}

func (h *lifecycleHandler) LoadSession(_ context.Context, sessionID aisession.ID, req protocol.LoadSessionRequest, _ Reporter) error {
	h.mu.Lock()
	h.loaded = sessionID.String()
	h.mu.Unlock()
	return nil
}

func (h *lifecycleHandler) ListSessions(context.Context, protocol.ListSessionsRequest) ([]protocol.SessionInfo, error) {
	return []protocol.SessionInfo{{SessionID: "archived", Cwd: "/repo"}}, nil
}

func (h *lifecycleHandler) SessionModes() *protocol.SessionModeState {
	return &protocol.SessionModeState{
		CurrentModeID:  "default",
		AvailableModes: []protocol.SessionMode{{ID: "default", Name: "Default"}},
	}
}

func (h *lifecycleHandler) sessionValues() (created, cwd, loaded, prompt string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.created, h.cwd, h.loaded, h.prompt
}

func (h *lifecycleHandler) Prompt(ctx context.Context, sessionID string, prompt []protocol.ContentBlock, reporter Reporter) (string, error) {
	if h.entered != nil {
		select {
		case <-h.entered:
		default:
			close(h.entered)
		}
	}
	for _, block := range prompt {
		if block.Type == "text" {
			h.mu.Lock()
			h.prompt = block.Text
			h.mu.Unlock()
		}
	}
	reporter.MessageChunk(sessionID, "working")
	if h.blocking {
		<-ctx.Done()
		return protocol.StopCancelled, nil
	}
	option, err := reporter.RequestPermission(ctx, sessionID, protocol.PermissionRequest{
		ToolCall: protocol.ToolCallInfo{
			ToolCallID: "tool-1", Title: "shell", Name: "bash",
			RawInput: json.RawMessage(`{"command":"ls","accountId":9007199254740993}`),
			Meta:     map[string]any{"goworker": map[string]any{"riskReason": "review"}},
		},
		Options: []protocol.PermissionOption{{OptionID: "allow", Kind: "allow_once"}},
	})
	if err != nil {
		return "", err
	}
	if option != "allow" {
		return protocol.StopRefusal, nil
	}
	return protocol.StopEndTurn, nil
}

func newTestClientServer(t *testing.T, handler *lifecycleHandler) *Client {
	t.Helper()
	serverEnd, clientEnd := net.Pipe()
	server := ServeConn(serverEnd, handler)
	t.Cleanup(func() { _ = server.Close() })
	client, err := NewClient("test-agent", clientEnd, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestClientServerSessionLifecycleAndPermission(t *testing.T) {
	handler := &lifecycleHandler{}
	client := newTestClientServer(t, handler)

	init, err := client.Initialize(context.Background())
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if init.ProtocolVersion != protocol.Version || !init.AgentCapabilities.Has("loadSession") {
		t.Fatalf("initialize = %+v, want protocol %d and loadSession", init, protocol.Version)
	}

	sessionID, err := client.NewSession(context.Background(), "/repo")
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	created, cwd, _, _ := handler.sessionValues()
	if sessionID == "" || sessionID != created {
		t.Fatalf("session id = %q, handler saw %q", sessionID, created)
	}
	if cwd != "/repo" {
		t.Fatalf("session cwd = %q, want /repo", cwd)
	}

	listed, err := client.ListSessions(context.Background(), protocol.ListSessionsRequest{})
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(listed.Sessions) != 1 || listed.Sessions[0].SessionID != "archived" {
		t.Fatalf("sessions = %+v", listed.Sessions)
	}

	loaded, err := client.LoadSession(context.Background(), protocol.LoadSessionRequest{SessionID: sessionID, Cwd: "/repo"})
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	_, _, loadedID, _ := handler.sessionValues()
	if loaded != sessionID || loadedID != sessionID {
		t.Fatalf("loaded = %q, handler saw %q", loaded, loadedID)
	}

	var update protocol.SessionUpdate
	var updateMu sync.Mutex
	permissions := make(chan protocol.PermissionRequest, 1)
	client.SetCallbacks(ClientCallbacks{
		OnUpdate: func(value protocol.SessionUpdate) {
			updateMu.Lock()
			update = value
			updateMu.Unlock()
		},
		OnPermission: func(_ context.Context, req protocol.PermissionRequest) (string, error) {
			permissions <- req
			return "allow", nil
		},
	})
	stop, err := client.Prompt(context.Background(), sessionID, []protocol.ContentBlock{protocol.TextBlock("run it")})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if stop != protocol.StopEndTurn {
		t.Fatalf("stop reason = %q, want %q", stop, protocol.StopEndTurn)
	}
	select {
	case permission := <-permissions:
		encoded, err := json.Marshal(permission)
		if err != nil {
			t.Fatalf("marshal forwarded permission: %v", err)
		}
		var forwarded struct {
			ToolCall struct {
				RawInput struct {
					Command   string      `json:"command"`
					AccountID json.Number `json:"accountId"`
				} `json:"rawInput"`
			} `json:"toolCall"`
		}
		if err := json.Unmarshal(encoded, &forwarded); err != nil {
			t.Fatalf("decode forwarded permission: %v", err)
		}
		if permission.SessionID != sessionID || permission.ToolCall.Name != "bash" || forwarded.ToolCall.RawInput.Command != "ls" || forwarded.ToolCall.RawInput.AccountID != "9007199254740993" {
			t.Fatalf("forwarded permission = %s", encoded)
		}
		meta, ok := permission.ToolCall.Meta["goworker"].(map[string]any)
		if !ok || meta["riskReason"] != "review" {
			t.Fatalf("permission meta = %#v", permission.ToolCall.Meta)
		}
	default:
		t.Fatal("permission callback not received")
	}
	updateMu.Lock()
	defer updateMu.Unlock()
	if update.SessionID != sessionID || update.Update.Content == nil || update.Update.Content.Text != "working" {
		t.Fatalf("update = %+v", update)
	}
}

func TestSessionResponsesUseApplicationCanonicalIDWithoutRuntimeMetadata(t *testing.T) {
	handler := &lifecycleHandler{}
	client := newTestClientServer(t, handler)

	response, err := client.NewSessionWithResponse(context.Background(), protocol.NewSessionRequest{Cwd: "/repo"})
	if err != nil {
		t.Fatalf("NewSessionWithResponse: %v", err)
	}
	created, _, _, _ := handler.sessionValues()
	if response.SessionID != created || response.SessionID != "managed-1" {
		t.Fatalf("session/new ID = %q, creator returned %q", response.SessionID, created)
	}
	if value, exists := response.Meta["x-goworker.runtimeSessionId"]; exists {
		t.Fatalf("session/new unexpectedly returned a second runtime ID: %#v", value)
	}

	requestedID := "persisted-session"
	loaded, err := client.LoadSessionWithResponse(context.Background(), protocol.LoadSessionRequest{SessionID: requestedID})
	if err != nil {
		t.Fatalf("LoadSessionWithResponse: %v", err)
	}
	_, _, loadedID, _ := handler.sessionValues()
	if loadedID != requestedID {
		t.Fatalf("session/load passed ID %q to creator, want exact requested ID %q", loadedID, requestedID)
	}
	if value, exists := loaded.Meta["x-goworker.runtimeSessionId"]; exists {
		t.Fatalf("session/load unexpectedly returned a second runtime ID: %#v", value)
	}
}

func TestClientCancelStopsPrompt(t *testing.T) {
	handler := &lifecycleHandler{blocking: true, entered: make(chan struct{})}
	client := newTestClientServer(t, handler)
	sessionID, err := client.NewSession(context.Background(), "/repo")
	if err != nil {
		t.Fatal(err)
	}

	result := make(chan struct {
		stop string
		err  error
	}, 1)
	go func() {
		stop, promptErr := client.Prompt(context.Background(), sessionID, []protocol.ContentBlock{protocol.TextBlock("wait")})
		result <- struct {
			stop string
			err  error
		}{stop: stop, err: promptErr}
	}()
	select {
	case <-handler.entered:
	case <-time.After(time.Second):
		t.Fatal("prompt did not enter handler")
	}
	if err := client.Cancel(sessionID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	select {
	case outcome := <-result:
		if outcome.err != nil || outcome.stop != protocol.StopCancelled {
			t.Fatalf("prompt outcome = %+v", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not stop prompt")
	}
}

func TestSessionHandleNewAndPromptText(t *testing.T) {
	handler := &lifecycleHandler{}
	client := newTestClientServer(t, handler)
	client.SetCallbacks(ClientCallbacks{
		OnPermission: func(context.Context, protocol.PermissionRequest) (string, error) {
			return "allow", nil
		},
	})

	session, err := client.NewSessionHandle(context.Background(), "/repo")
	if err != nil {
		t.Fatalf("NewSessionHandle: %v", err)
	}
	created, cwd, _, _ := handler.sessionValues()
	if session.ID() == "" || session.ID() != created {
		t.Fatalf("session id = %q, handler saw %q", session.ID(), created)
	}
	if cwd != "/repo" {
		t.Fatalf("session cwd = %q, want /repo", cwd)
	}

	stop, err := session.PromptText(context.Background(), "run it")
	if err != nil {
		t.Fatalf("PromptText: %v", err)
	}
	if stop != protocol.StopEndTurn {
		t.Fatalf("stop reason = %q, want %q", stop, protocol.StopEndTurn)
	}
	_, _, _, prompt := handler.sessionValues()
	if prompt != "run it" {
		t.Fatalf("prompt = %q, want run it", prompt)
	}
}

func TestSessionHandleLoad(t *testing.T) {
	handler := &lifecycleHandler{}
	client := newTestClientServer(t, handler)

	session, err := client.LoadSessionHandle(context.Background(), protocol.LoadSessionRequest{
		SessionID: "archived",
		Cwd:       "/repo",
	})
	if err != nil {
		t.Fatalf("LoadSessionHandle: %v", err)
	}
	_, _, loaded, _ := handler.sessionValues()
	if session.ID() != "archived" || loaded != "archived" {
		t.Fatalf("session id = %q, handler loaded %q", session.ID(), loaded)
	}
}

func TestSessionHandleCancel(t *testing.T) {
	handler := &lifecycleHandler{blocking: true, entered: make(chan struct{})}
	client := newTestClientServer(t, handler)
	session, err := client.NewSessionHandle(context.Background(), "/repo")
	if err != nil {
		t.Fatalf("NewSessionHandle: %v", err)
	}

	result := make(chan struct {
		stop string
		err  error
	}, 1)
	go func() {
		stop, promptErr := session.PromptText(context.Background(), "wait")
		result <- struct {
			stop string
			err  error
		}{stop: stop, err: promptErr}
	}()
	select {
	case <-handler.entered:
	case <-time.After(time.Second):
		t.Fatal("prompt did not enter handler")
	}
	if err := session.Cancel(); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	select {
	case outcome := <-result:
		if outcome.err != nil || outcome.stop != protocol.StopCancelled {
			t.Fatalf("prompt outcome = %+v", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not stop prompt")
	}
}

// TestNotificationsDeliveredInWireOrder verifies the dispatch-order contract: handlers must
// observe the wire order, even for back-to-back notifications. The regression was caused by
// goroutine scheduling after FIFO position assignment; assigning positions in the read loop fixes it.
func TestNotificationsDeliveredInWireOrder(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	server := ServeConn(serverEnd, &lifecycleHandler{})
	t.Cleanup(func() { _ = server.Close() })
	client, err := NewClient("wire-order", clientEnd, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	var mu sync.Mutex
	var got []int
	client.HandleNotification("test/ordered", func(params json.RawMessage) {
		var n int
		_ = json.Unmarshal(params, &n)
		time.Sleep(50 * time.Microsecond) // handler 耗时放大链位竞争窗口(对齐真实消费者)
		mu.Lock()
		got = append(got, n)
		mu.Unlock()
	})

	// 与真实消费方同构的 c.mu 争用:客户端同时在飞请求(daemon 的 run/get
	// 轮询与事件流同连接并发),响应分发与通知 goroutine 的 registerRequest
	// 竞争同一把 c.mu,调度交错放大链位竞争窗口。
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = client.ListSessions(context.Background(), protocol.ListSessionsRequest{})
		}
	}()

	const total = 200
	for i := 0; i < total; i++ {
		if err := server.Notify("test/ordered", i); err != nil {
			t.Fatalf("notify %d: %v", i, err)
		}
	}
	close(stop)
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= total {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d/%d notifications (无缺无重)", n, total)
		}
		time.Sleep(2 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != total {
		t.Fatalf("delivered %d notifications, want exactly %d (无缺无重)", len(got), total)
	}
	for i, n := range got {
		if n != i {
			t.Fatalf("handler order at %d = %d, want wire order (dispatchNotif 契约:送达顺序与线上顺序一致)", i, n)
		}
	}
}
