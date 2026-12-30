package dispatch

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	aisession "github.com/tinguo/goworker/ai-session"
)

// listingHandler 实现 TaskHandler + SessionLoader + SessionLister：具备 load/list 能力。
// loadCwd 非 nil 时记录最近一次 load 收到的 cwd，供「req.Cwd 透传给 loader」断言
// （值接收器 + 共享指针：serveWith 持结构体副本也能把观测结果带出来）。
type listingHandler struct {
	loadCwd *string
}

func (h listingHandler) Run(_ context.Context, _, _ string, _ Reporter) (string, error) {
	return protocol.StopEndTurn, nil
}

func (h listingHandler) LoadSession(sessionID, cwd string, _ Reporter) error {
	if h.loadCwd != nil {
		*h.loadCwd = cwd
	}
	if sessionID != "sess_current" {
		return &protocol.RPCError{Code: -32000, Message: "dispatch: no such session " + sessionID}
	}
	return nil
}

func (h listingHandler) ListSessions() []protocol.SessionInfo {
	return []protocol.SessionInfo{{SessionID: "sess_current", Title: "current work"}}
}

// emptyListHandler 能力同 listingHandler，但清单为空（验证空清单序列化为 []）。
type emptyListHandler struct{ listingHandler }

func (emptyListHandler) ListSessions() []protocol.SessionInfo { return nil }

// plainHandler 只实现 TaskHandler：无 load/list 能力（能力协商应为 false）。
type plainHandler struct{}

func (plainHandler) Run(_ context.Context, _, _ string, _ Reporter) (string, error) {
	return protocol.StopEndTurn, nil
}

type awareHandler struct {
	mu        sync.Mutex
	createdID string
	runID     string
}

func (h *awareHandler) Run(_ context.Context, sessionID, _ string, _ Reporter) (string, error) {
	h.mu.Lock()
	h.runID = sessionID
	h.mu.Unlock()
	return protocol.StopEndTurn, nil
}

func (h *awareHandler) SetSession(sessionID, _ string) {
	h.mu.Lock()
	h.createdID = sessionID
	h.mu.Unlock()
}

func (h *awareHandler) sessionSnapshot() (string, string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.createdID, h.runID
}

type fixedSessionCreator struct {
	mu    sync.Mutex
	id    aisession.ID
	calls int
}

func (c *fixedSessionCreator) CreateSession(context.Context, protocol.NewSessionRequest, Reporter) (aisession.ID, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return c.id, nil
}

func (c *fixedSessionCreator) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

type cancelingSessionCreator struct {
	cancel context.CancelFunc
	id     aisession.ID
}

func (c cancelingSessionCreator) CreateSession(context.Context, protocol.NewSessionRequest, Reporter) (aisession.ID, error) {
	c.cancel()
	return c.id, nil
}

type lifecycleAwareHandler struct {
	mu          sync.Mutex
	createErr   error
	nextID      int
	events      []string
	initialized map[string]string
	serverCalls map[string]int
	plainCalls  map[string]int
}

func newLifecycleAwareHandler() *lifecycleAwareHandler {
	return &lifecycleAwareHandler{
		initialized: make(map[string]string),
		serverCalls: make(map[string]int),
		plainCalls:  make(map[string]int),
	}
}

func (h *lifecycleAwareHandler) CreateSession(context.Context, protocol.NewSessionRequest, Reporter) (aisession.ID, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.createErr != nil {
		return "", h.createErr
	}
	h.nextID++
	id := aisession.ID(fmt.Sprintf("shared-session-%d", h.nextID))
	h.events = append(h.events, "create:"+id.String())
	return id, nil
}

func (h *lifecycleAwareHandler) Run(_ context.Context, sessionID, _ string, _ Reporter) (string, error) {
	return protocol.StopEndTurn, nil
}

func (h *lifecycleAwareHandler) SetSession(sessionID, cwd string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.plainCalls[sessionID]++
	h.initialized[sessionID] = cwd
	h.events = append(h.events, "session:"+sessionID)
}

func (h *lifecycleAwareHandler) SetSessionServer(sessionID, cwd string, server *Server) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.serverCalls[sessionID]++
	h.initialized[sessionID] = cwd
	h.events = append(h.events, "server:"+sessionID)
}

func (h *lifecycleAwareHandler) lifecycleSnapshot() ([]string, map[string]string, map[string]int, map[string]int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	events := append([]string(nil), h.events...)
	initialized := make(map[string]string, len(h.initialized))
	for id, cwd := range h.initialized {
		initialized[id] = cwd
	}
	serverCalls := make(map[string]int, len(h.serverCalls))
	for id, count := range h.serverCalls {
		serverCalls[id] = count
	}
	plainCalls := make(map[string]int, len(h.plainCalls))
	for id, count := range h.plainCalls {
		plainCalls[id] = count
	}
	return events, initialized, serverCalls, plainCalls
}

type modesHandler struct{ listingHandler }

func (modesHandler) SessionModes() *protocol.SessionModeState {
	return &protocol.SessionModeState{
		CurrentModeID: "deepseek",
		AvailableModes: []protocol.SessionMode{
			{ID: "deepseek", Name: "deepseek (deepseek-chat)"},
		},
	}
}

// serveWith 在 net.Pipe 上启动 Server，返回已开始 Serve 的客户端侧 Conn。
func serveWith(t *testing.T, handler TaskHandler, options ...ServerOption) *protocol.Conn {
	t.Helper()
	serverEnd, clientEnd := net.Pipe()
	server := ServeConn(serverEnd, handler, options...)
	t.Cleanup(func() { _ = server.Close() })
	conn := protocol.NewConn(clientEnd)
	t.Cleanup(func() { _ = conn.Close() })
	go func() { _ = conn.Serve() }()
	return conn
}

func initialize(t *testing.T, conn *protocol.Conn) protocol.InitializeResponse {
	t.Helper()
	var resp protocol.InitializeResponse
	err := conn.Call(context.Background(), protocol.MethodInitialize,
		protocol.InitializeRequest{ProtocolVersion: protocol.Version}, &resp)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return resp
}

func TestTaskAdapterSkipsAwarenessWhenCreatorCancelsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	handler := &awareHandler{}
	adapter := &taskAdapter{
		handler:               handler,
		applicationCreator:    cancelingSessionCreator{cancel: cancel, id: aisession.ID("canonical-session")},
		applicationCreatorSet: true,
	}

	_, err := adapter.CreateSession(ctx, protocol.NewSessionRequest{Cwd: "/workspace"}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CreateSession error = %v, want %v", err, context.Canceled)
	}
	createdID, _ := handler.sessionSnapshot()
	if createdID != "" {
		t.Fatalf("canceled creator initialized handler as %q", createdID)
	}
}

func TestServerUsesInjectedApplicationSessionCreator(t *testing.T) {
	handler := &awareHandler{}
	creator := &fixedSessionCreator{id: aisession.ID("application-session")}
	conn := serveWith(t, handler, WithSessionCreator(creator))
	initialize(t, conn)

	var created protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/repo"}, &created); err != nil {
		t.Fatalf("session/new: %v", err)
	}
	if created.SessionID != creator.id.String() || creator.callCount() != 1 {
		t.Fatalf("session/new ID = %q, creator ID = %q, calls = %d", created.SessionID, creator.id, creator.callCount())
	}
	createdID, _ := handler.sessionSnapshot()
	if createdID != created.SessionID {
		t.Fatalf("SessionAware initialized ID %q, want injected ID %q", createdID, created.SessionID)
	}

	var prompt protocol.PromptResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionPrompt,
		protocol.PromptRequest{SessionID: created.SessionID, Prompt: []protocol.ContentBlock{protocol.TextBlock("hello")}}, &prompt); err != nil {
		t.Fatalf("session/prompt: %v", err)
	}
	_, runID := handler.sessionSnapshot()
	if runID != created.SessionID {
		t.Fatalf("prompt routed to %q, want injected canonical ID %q", runID, created.SessionID)
	}
}

type metadataAwareHandler struct {
	*lifecycleAwareHandler
	metadata map[string]json.RawMessage
}

func (h *metadataAwareHandler) SetSessionMetadata(_ string, metadata map[string]json.RawMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.metadata = make(map[string]json.RawMessage, len(metadata))
	for key, value := range metadata {
		h.metadata[key] = append(json.RawMessage(nil), value...)
	}
}

func (h *metadataAwareHandler) metadataSnapshot() map[string]json.RawMessage {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]json.RawMessage, len(h.metadata))
	for key, value := range h.metadata {
		out[key] = append(json.RawMessage(nil), value...)
	}
	return out
}

func TestServerForwardsSessionMetadataToAwareHandler(t *testing.T) {
	handler := &metadataAwareHandler{lifecycleAwareHandler: newLifecycleAwareHandler()}
	conn := serveWith(t, handler, WithSessionCreator(handler))
	initialize(t, conn)
	want := map[string]json.RawMessage{"goworker": json.RawMessage(`{"role":"viewer"}`)}
	var response protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew, protocol.NewSessionRequest{Cwd: "/repo", Meta: want}, &response); err != nil {
		t.Fatalf("session/new: %v", err)
	}
	got := handler.metadataSnapshot()
	if string(got["goworker"]) != string(want["goworker"]) {
		t.Fatalf("session metadata = %s, want %s", got["goworker"], want["goworker"])
	}
}

func TestInjectedCreatorInitializesBothAwareHandlerOnceConcurrently(t *testing.T) {
	handler := newLifecycleAwareHandler()
	conn := serveWith(t, handler, WithSessionCreator(handler))
	initialize(t, conn)

	const count = 8
	results := make(chan string, count)
	for i := 0; i < count; i++ {
		go func() {
			var response protocol.NewSessionResponse
			err := conn.Call(context.Background(), protocol.MethodSessionNew,
				protocol.NewSessionRequest{Cwd: "/workspace"}, &response)
			if err != nil {
				results <- "error: " + err.Error()
				return
			}
			results <- response.SessionID
		}()
	}

	ids := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		id := <-results
		if strings.HasPrefix(id, "error: ") {
			t.Fatal(id)
		}
		ids[id] = struct{}{}
	}
	if len(ids) != count {
		t.Fatalf("created %d unique IDs, want %d", len(ids), count)
	}

	events, initialized, serverCalls, plainCalls := handler.lifecycleSnapshot()
	if len(events) != count*2 || len(initialized) != count {
		t.Fatalf("events=%v initialized=%v, want one creator and one init event per session", events, initialized)
	}
	createdAt := make(map[string]int, count)
	initializedAt := make(map[string]int, count)
	for index, event := range events {
		kind, id, ok := strings.Cut(event, ":")
		if !ok {
			t.Fatalf("malformed lifecycle event %q", event)
		}
		switch kind {
		case "create":
			createdAt[id] = index
		case "server":
			initializedAt[id] = index
		case "session":
			t.Fatalf("SessionAware was also called for SessionServerAware handler: %v", events)
		default:
			t.Fatalf("unexpected lifecycle event %q", event)
		}
	}
	for id := range ids {
		if initialized[id] != "/workspace" || serverCalls[id] != 1 || plainCalls[id] != 0 {
			t.Fatalf("session %q initialization cwd=%q serverCalls=%d plainCalls=%d", id, initialized[id], serverCalls[id], plainCalls[id])
		}
		createIndex, created := createdAt[id]
		initIndex, initializedOnce := initializedAt[id]
		if !created || !initializedOnce || initIndex <= createIndex {
			t.Fatalf("session %q creator/init order missing or reversed: %v", id, events)
		}
	}
}

func TestInjectedCreatorFailureDoesNotInitializeAwareHandler(t *testing.T) {
	creatorErr := errors.New("creator failed")
	handler := newLifecycleAwareHandler()
	handler.createErr = creatorErr
	conn := serveWith(t, handler, WithSessionCreator(handler))
	initialize(t, conn)

	var response protocol.NewSessionResponse
	err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/workspace"}, &response)
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || !strings.Contains(rpcErr.Message, creatorErr.Error()) {
		t.Fatalf("session/new error = %v, want creator failure", err)
	}
	events, initialized, _, _ := handler.lifecycleSnapshot()
	if len(events) != 0 || len(initialized) != 0 {
		t.Fatalf("failed creator initialized handler: events=%v initialized=%v", events, initialized)
	}
}

func TestNilInjectedCreatorDoesNotFallbackToLocalID(t *testing.T) {
	handler := &awareHandler{}
	conn := serveWith(t, handler, WithSessionCreator(nil))
	initialize(t, conn)

	var response protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/workspace"}, &response); err == nil {
		t.Fatalf("session/new generated fallback ID %q despite explicit nil creator", response.SessionID)
	}
	createdID, _ := handler.sessionSnapshot()
	if createdID != "" {
		t.Fatalf("nil injected creator initialized handler as %q", createdID)
	}
}

func TestInvalidInjectedIDDoesNotInitializeAwareHandler(t *testing.T) {
	handler := &awareHandler{}
	creator := &fixedSessionCreator{id: aisession.ID("invalid/id")}
	conn := serveWith(t, handler, WithSessionCreator(creator))
	initialize(t, conn)

	var response protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/workspace"}, &response); err == nil {
		t.Fatal("session/new succeeded with invalid creator ID")
	}
	createdID, _ := handler.sessionSnapshot()
	if createdID != "" {
		t.Fatalf("invalid ID initialized handler as %q", createdID)
	}
}

func TestServer_AdvertisesLoadSessionOnlyWhenHandlerImplementsLoader(t *testing.T) {
	if resp := initialize(t, serveWith(t, listingHandler{})); !resp.AgentCapabilities.Has("loadSession") {
		t.Errorf("LoadSession capability = false with SessionLoader handler, want true")
	}
	if resp := initialize(t, serveWith(t, plainHandler{})); resp.AgentCapabilities.Has("loadSession") {
		t.Errorf("LoadSession capability = true without SessionLoader handler, want false")
	}
}

func TestServer_SessionListDelegatesToHandler(t *testing.T) {
	conn := serveWith(t, listingHandler{})
	initialize(t, conn)

	var resp protocol.ListSessionsResponse
	err := conn.Call(context.Background(), protocol.MethodSessionList,
		protocol.ListSessionsRequest{Cwd: "/repo"}, &resp)
	if err != nil {
		t.Fatalf("session/list: %v", err)
	}
	want := []protocol.SessionInfo{{SessionID: "sess_current", Cwd: "", Title: "current work", UpdatedAt: ""}}
	if len(resp.Sessions) != len(want) || resp.Sessions[0] != want[0] {
		t.Errorf("sessions = %+v, want %+v", resp.Sessions, want)
	}
	if resp.NextCursor != "" {
		t.Errorf("nextCursor = %q, want empty (清单一次给全，不翻页)", resp.NextCursor)
	}
}

func TestServer_SessionListEmptyMarshalsAsJSONArray(t *testing.T) {
	conn := serveWith(t, emptyListHandler{})
	initialize(t, conn)

	var raw json.RawMessage
	if err := conn.Call(context.Background(), protocol.MethodSessionList,
		protocol.ListSessionsRequest{}, &raw); err != nil {
		t.Fatalf("session/list: %v", err)
	}
	var probe struct {
		Sessions json.RawMessage `json:"sessions"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatalf("unmarshal result %s: %v", raw, err)
	}
	if strings.TrimSpace(string(probe.Sessions)) != "[]" {
		t.Errorf("sessions = %s, want [] (空清单不得序列化为 null)", probe.Sessions)
	}
}

func TestServer_SessionListRejectedWithoutLister(t *testing.T) {
	conn := serveWith(t, plainHandler{})
	initialize(t, conn)

	err := conn.Call(context.Background(), protocol.MethodSessionList,
		protocol.ListSessionsRequest{}, &protocol.ListSessionsResponse{})
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32000 || !strings.Contains(rpcErr.Message, "not supported") {
		t.Errorf("session/list error = %v, want RPCError(-32000, not supported)", err)
	}
}

func TestServer_SessionLoadDelegatesToHandler(t *testing.T) {
	var gotCwd string
	conn := serveWith(t, listingHandler{loadCwd: &gotCwd})
	initialize(t, conn)

	// 成功路径：result 按 ACP 序列化为 {}（modes 可省）
	req := protocol.LoadSessionRequest{SessionID: "sess_current", Cwd: "/repo", McpServers: []map[string]any{}}
	var raw json.RawMessage
	if err := conn.Call(context.Background(), protocol.MethodSessionLoad, req, &raw); err != nil {
		t.Fatalf("session/load: %v", err)
	}
	if strings.TrimSpace(string(raw)) != "{}" {
		t.Errorf("session/load result = %s, want {}", raw)
	}
	if gotCwd != "/repo" {
		t.Errorf("loader cwd = %q, want req.Cwd 透传 /repo", gotCwd)
	}

	// handler 拒绝的错误原样透传给客户端
	req.SessionID = "sess_missing"
	err := conn.Call(context.Background(), protocol.MethodSessionLoad, req, &raw)
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || !strings.Contains(rpcErr.Message, "no such session") {
		t.Errorf("session/load error = %v, want handler RPCError mentioning no such session", err)
	}
}

func TestServer_SessionLoadValidatesAndRequiresCapability(t *testing.T) {
	conn := serveWith(t, listingHandler{})
	initialize(t, conn)
	err := conn.Call(context.Background(), protocol.MethodSessionLoad,
		protocol.LoadSessionRequest{Cwd: "/repo"}, &protocol.LoadSessionResponse{})
	var rpcErr *protocol.RPCError
	if !errors.As(err, &rpcErr) || !strings.Contains(rpcErr.Message, "requires sessionId") {
		t.Errorf("session/load without sessionId error = %v, want requires sessionId", err)
	}

	unsupported := serveWith(t, plainHandler{})
	initialize(t, unsupported)
	err = unsupported.Call(context.Background(), protocol.MethodSessionLoad,
		protocol.LoadSessionRequest{SessionID: "sess_current"}, &protocol.LoadSessionResponse{})
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32000 || !strings.Contains(rpcErr.Message, "not supported") {
		t.Errorf("session/load without loader error = %v, want RPCError(-32000, not supported)", err)
	}
}

// replayHandler 在 load 处理期间经 rep 推两条历史通知（user/agent 各一）。
type replayHandler struct{}

func (replayHandler) Run(_ context.Context, _, _ string, _ Reporter) (string, error) {
	return protocol.StopEndTurn, nil
}

func (replayHandler) LoadSession(sessionID, _ string, rep Reporter) error {
	rep.Update(sessionID, protocol.SessionUpdateBody{
		SessionUpdate: protocol.UpdateUserMessageChunk,
		Content:       &protocol.ContentBlock{Type: "text", Text: "历史问题"},
	})
	rep.MessageChunk(sessionID, "历史回答")
	return nil
}

// TestServer_SessionLoadReplaysNotificationsBeforeResponse 验证 load 处理期间
// handler 经 rep 推送的通知在 wire 上先于 load 响应写出。不走 protocol.Conn 读：
// 其 notification 回调经 go 异步派发，回调到达顺序无保证；net.Pipe 同步传递且
// 每个通知/响应各占一次底层 Write，直接顺序读 raw 行才是 wire 真实顺序。
func TestServer_SessionLoadReplaysNotificationsBeforeResponse(t *testing.T) {
	serverEnd, clientEnd := net.Pipe()
	server := ServeConn(serverEnd, replayHandler{})
	t.Cleanup(func() { _ = server.Close() })
	t.Cleanup(func() { _ = clientEnd.Close() })
	_ = clientEnd.SetDeadline(time.Now().Add(5 * time.Second))

	req, err := json.Marshal(protocol.LoadSessionRequest{SessionID: "sess_current", Cwd: "/repo"})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	line := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`+"\n", protocol.MethodSessionLoad, req)
	if _, err := clientEnd.Write([]byte(line)); err != nil {
		t.Fatalf("write session/load request: %v", err)
	}

	reader := bufio.NewReader(clientEnd)
	type frame struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
		Params struct {
			Update protocol.SessionUpdateBody `json:"update"`
		} `json:"params"`
		Error *protocol.RPCError `json:"error"`
	}
	readFrame := func() frame {
		t.Helper()
		raw, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read wire frame: %v", err)
		}
		var f frame
		if err := json.Unmarshal(raw, &f); err != nil {
			t.Fatalf("unmarshal wire frame %s: %v", raw, err)
		}
		return f
	}

	first := readFrame()
	if first.Method != protocol.MethodSessionUpdate || first.Params.Update.SessionUpdate != protocol.UpdateUserMessageChunk {
		t.Errorf("first frame = %+v, want session/update user_message_chunk", first)
	}
	second := readFrame()
	if second.Method != protocol.MethodSessionUpdate || second.Params.Update.SessionUpdate != protocol.UpdateAgentMessageChunk {
		t.Errorf("second frame = %+v, want session/update agent_message_chunk", second)
	}
	response := readFrame()
	if string(response.ID) != "1" || response.Error != nil {
		t.Errorf("load response = %+v, want success response for id 1", response)
	}
}

// TestServer_ModesFilledOnlyWhenHandlerImplementsProvider 验证 modes 探测：
// 实现 SessionModesProvider 的 handler 在 session/new 与 session/load 响应携带
// modes；未实现者响应不含 modes 字段（new）或序列化为 {}（load）。
func TestServer_ModesFilledOnlyWhenHandlerImplementsProvider(t *testing.T) {
	// 实现方：new 与 load 响应都带 modes
	conn := serveWith(t, modesHandler{})
	initialize(t, conn)
	var newResp protocol.NewSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/repo"}, &newResp); err != nil {
		t.Fatalf("session/new: %v", err)
	}
	if newResp.Modes == nil || newResp.Modes.CurrentModeID != "deepseek" ||
		len(newResp.Modes.AvailableModes) != 1 || newResp.Modes.AvailableModes[0].ID != "deepseek" {
		t.Errorf("session/new modes = %+v, want deepseek mode state", newResp.Modes)
	}
	var loadResp protocol.LoadSessionResponse
	if err := conn.Call(context.Background(), protocol.MethodSessionLoad,
		protocol.LoadSessionRequest{SessionID: "sess_current"}, &loadResp); err != nil {
		t.Fatalf("session/load: %v", err)
	}
	if loadResp.Modes == nil || loadResp.Modes.CurrentModeID != "deepseek" {
		t.Errorf("session/load modes = %+v, want deepseek mode state", loadResp.Modes)
	}

	// 未实现方：new 响应 modes 缺省，load 响应仍序列化为 {}
	plain := serveWith(t, listingHandler{})
	initialize(t, plain)
	var raw json.RawMessage
	if err := plain.Call(context.Background(), protocol.MethodSessionNew,
		protocol.NewSessionRequest{Cwd: "/repo"}, &raw); err != nil {
		t.Fatalf("session/new: %v", err)
	}
	if strings.Contains(string(raw), "modes") {
		t.Errorf("session/new result = %s, want no modes without SessionModesProvider", raw)
	}
	if err := plain.Call(context.Background(), protocol.MethodSessionLoad,
		protocol.LoadSessionRequest{SessionID: "sess_current"}, &raw); err != nil {
		t.Fatalf("session/load: %v", err)
	}
	if strings.TrimSpace(string(raw)) != "{}" {
		t.Errorf("session/load result = %s, want {} without SessionModesProvider", raw)
	}
}
