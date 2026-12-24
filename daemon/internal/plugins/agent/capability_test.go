package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
	"github.com/tinguo/goworker/daemon/internal/core/acpworker"
)

// 本文件是 P5-9 设备工具切 CapabilityRegistry + proxy 的 daemon 集成测试：经真实
// binder、Capabilities 注册表和 deviceToolExecutor 编排「绑定 → 断连 → 重绑 →
// 完成」与「超时 → 明确失败」；Provider 与 caller 均为模拟实现，零真实 LLM。
// fake caller 的工具按统一策略请求审批；测试明确批准，再验证设备绑定行为。
func approveTestTool(req *hitl.InterruptRequest) hitl.Decision {
	return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionApprove}
}

// deviceToolName 是 fake caller 声明并归一后的注册工具名(与原始中继同名:
// sys_ 前缀 + 客户端原名)。
const deviceToolName = "sys_vibrate"

// deviceToolsPayload 是 fake caller 对 x-device/tools 的应答:单个 benign 设备工具。
const deviceToolsPayload = `{"tools":[{"name":"vibrate","description":"buzz the device","schema":"{\"type\":\"object\"}","risk_level":"benign"}]}`

// scriptedDeviceCaller 是 x-device 端点的测试桩:x-device/tools 回放预置清单
// (toolsErr 注入探测失败),x-device/call 回放预置结果或断连错误。callCalls
// 只数工具执行转发、不计探测——「dead executor Invoke 计数==0」断言用它钉死
// (绝不静默路由到已断开连接,总方案 §8 :650 的 daemon 对偶)。
type scriptedDeviceCaller struct {
	mu        sync.Mutex
	toolsJSON string
	toolsErr  error
	callRes   string
	callErr   error
	callCalls int
}

func (f *scriptedDeviceCaller) Call(_ context.Context, method string, _, result any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch method {
	case acpworker.MethodDeviceTools:
		if f.toolsErr != nil {
			return f.toolsErr
		}
		return json.Unmarshal([]byte(f.toolsJSON), result)
	case acpworker.MethodDeviceCall:
		f.callCalls++
		if f.callErr != nil {
			return f.callErr
		}
		return json.Unmarshal([]byte(f.callRes), result)
	default:
		return fmt.Errorf("unexpected client-ward method %q", method)
	}
}

func (f *scriptedDeviceCaller) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callCalls
}

func (f *scriptedDeviceCaller) failCalls(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callErr = err
}

// scriptedToolProvider 按调用序回放预置 assistant 消息(第 i 轮 = msgs[i],越界
// 回落最终文本)。ChatStream 恒报错 → Session 回退非流式,tool call 经真实
// kernel 循环 + 沙箱/HITL 中间件链执行(形态对齐 SDK 侧 scriptedChatProvider,
// approval_test.go:233)。
type scriptedToolProvider struct {
	mu    sync.Mutex
	calls int
	msgs  []core.Message
}

func (p *scriptedToolProvider) Name() string  { return "scripted-tool" }
func (p *scriptedToolProvider) Model() string { return "m" }

func (p *scriptedToolProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	p.mu.Lock()
	i := p.calls
	p.calls++
	p.mu.Unlock()
	msg := core.Message{Role: "assistant", Content: "done"}
	if i < len(p.msgs) {
		msg = p.msgs[i]
	}
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: msg}}}, nil
}

func (p *scriptedToolProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}

// deviceToolCallRound 构造一轮对设备工具的 tool call 消息。
func deviceToolCallRound(id string) core.Message {
	return core.Message{Role: "assistant", ToolCalls: []core.ToolCall{{
		ID:       id,
		Type:     "function",
		Function: core.ToolCallFunction{Name: deviceToolName, Arguments: `{"duration":1}`},
	}}}
}

// newDeviceToolPlugin 构造本文件共用的插件编排:纯内存会话(Session.Enabled=false,
// 与 newAgentPluginP 的既有用法一致)+ scripted provider(fake caller 经
// ClientToolSource 注入工具,CollectTools 恒 nil)。等待预算由调用方经
// cfg.Session.CapabilityWaitTimeout 设定。
func newDeviceToolPlugin(t *testing.T, waitTimeoutSecs int, pv core.Provider) *AgentPlugin {
	t.Helper()
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	cfg.Memory.Enabled = false
	cfg.Session.CapabilityWaitTimeout = waitTimeoutSecs
	hub, _ := testHub(cfg)
	return newAgentPluginP(hub, pv)
}

// waitRunState 轮询句柄直至到达 want 状态(onWait(true) 的迁移在执行 goroutine
// 上,观察点异步可达,有界等待防挂死;形态对齐 SDK 侧 waitRunState)。
func waitRunState(t *testing.T, h runtimeagent.RunHandle, want runtimeagent.RunState) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for h.State() != want {
		if time.Now().After(deadline) {
			t.Fatalf("run state never reached %q (now %q)", want, h.State())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitToolResultCollect 返回 EmitToken 回调与断连通知通道：首个本工具 tool_call
// token 到达时执行 disconnect 并关闭 done，tool_result 文本收集进 toolResults。
// 注意 token 发送是执行 goroutine 到消费 goroutine 的通道交接，发送方交接后即
// 返回，disconnect 相对 Execute 没有时序保证；严格先于 Execute 的编排不得放进
// 本钩子，钩子只承载无时序要求的通知与收集。
func waitToolResultCollect(disconnect func(), toolResults *[]string) (cb runtimeagent.RunCallbacks, done chan struct{}) {
	done = make(chan struct{})
	fired := false // 仅执行 goroutine 读写(EmitToken 单调用面)
	cb = runtimeagent.RunCallbacks{
		Decide: approveTestTool,
		EmitToken: func(tok core.Token) {
			if tok.Type == core.TokenTypeToolCall && tok.ToolCall.Function.Name == deviceToolName && !fired {
				fired = true
				disconnect()
				close(done)
			}
			if tok.Type == core.TokenTypeToolResult {
				*toolResults = append(*toolResults, tok.Content)
			}
		},
	}
	return cb, done
}

// TestDeviceToolSourceBindsProxyAndExecutes(P5-9 构造面):binder 闭包经
// SpecDeviceTools 探测 → Bind(rt.ID, connID, 注册名, ttl=2*wait, x-device/call
// 执行通道) → NewClientToolProxy;注册名与门控元数据与原始中继同面(sys_ 前缀
// + benign 透传),另带 goworker.capability_wait 内部标记;通过 SessionManager.StartRun
// 执行(绑定在),以有效 run identity 调用 x-device/call 并返回客户端结果。
func TestDeviceToolSourceBindsProxyAndExecutes(t *testing.T) {
	p := newDeviceToolPlugin(t, 0, &scriptedToolProvider{msgs: []core.Message{
		deviceToolCallRound("call-dev-source"),
		{Role: "assistant", Content: "buzzed the device"},
	}})
	sid := p.currentSession().ID // 纯内存形态 = "current"(Bind/Lookup 同键)

	caller := &scriptedDeviceCaller{toolsJSON: deviceToolsPayload, callRes: `{"result":"buzzed"}`}
	src := p.ClientToolSource("conn-A", caller)
	if src == nil {
		t.Fatal("binder must return the lazy tool source closure")
	}
	tools := src(context.Background())
	if len(tools) != 1 {
		t.Fatalf("tool source returned %d tools, want 1", len(tools))
	}
	tool := tools[0]
	if tool.Name != deviceToolName {
		t.Fatalf("tool name = %q, want %q (注册名与原始中继同名)", tool.Name, deviceToolName)
	}
	if tool.Metadata["risk_level"] != "benign" || tool.Metadata["requires_permission"] != "true" || tool.Metadata["allow_always_key"] != deviceToolName {
		t.Fatalf("metadata = %#v, want benign + requires_permission + allow_always_key(门控面透传)", tool.Metadata)
	}
	if tool.Metadata["goworker.capability_wait"] != "true" {
		t.Fatalf("metadata missing goworker.capability_wait marker: %#v", tool.Metadata)
	}

	// 绑定登记面:注册表按 (rt.ID, 注册名) 可见,执行通道即 x-device/call 适配。
	if _, ok := p.manager.Capabilities().Lookup(sid, deviceToolName); !ok {
		t.Fatalf("binding for (%q, %q) must be registered after a successful probe", sid, deviceToolName)
	}

	var toolResults []string
	h, err := p.manager.StartRun(sid, runtimeagent.RunRequest{
		Input:      core.TextInput("vibrate the device"),
		ToolSource: func(context.Context) []core.Tool { return tools },
	}, runtimeagent.RunCallbacks{
		Decide: approveTestTool,
		EmitToken: func(tok core.Token) {
			if tok.Type == core.TokenTypeToolResult {
				toolResults = append(toolResults, tok.Content)
			}
		},
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	wctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := h.Wait(wctx)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if res.State != runtimeagent.RunCompleted {
		t.Fatalf("state = %q, want RunCompleted", res.State)
	}
	if len(toolResults) != 1 || toolResults[0] != "buzzed" {
		t.Fatalf("tool results = %v, want [buzzed] (结果来自 x-device/call)", toolResults)
	}
	if got := caller.callCount(); got != 1 {
		t.Fatalf("x-device/call forwarded %d time(s), want 1", got)
	}
}

// TestDeviceToolSourceProbeFailureCollapses:探测失败(method-not-found/断连/
// 超时)→ 现状收缩语义「无能力即无工具」:工具源闭包返回 nil,不登记任何绑定。
func TestDeviceToolSourceProbeFailureCollapses(t *testing.T) {
	p := newDeviceToolPlugin(t, 0, fixedProvider{content: "unused"})
	sid := p.currentSession().ID

	caller := &scriptedDeviceCaller{toolsErr: errors.New("method not found")}
	src := p.ClientToolSource("conn-A", caller)
	if src == nil {
		t.Fatal("binder must return the lazy closure even when the probe will fail")
	}
	if got := src(context.Background()); got != nil {
		t.Fatalf("probe failure must collapse to a nil tool source, got %d tools", len(got))
	}
	if _, ok := p.manager.Capabilities().Lookup(sid, deviceToolName); ok {
		t.Fatal("collapsed probe must not register any binding")
	}
}

// TestDeviceToolBindingRebindAfterDisconnect 验证设备工具重绑的 daemon 集成面：
// 连接 A 断连（dead executor 陷阱）→ run 工具 lookup 落空并迁移到
// RunWaitingCapability → 连接 B 重绑后工具完成。dead executor 的 call 计数必须
// 为 0，证明请求未被静默路由到未重绑连接。断连必须先于 StartRun，因为 token
// 钩子的消费调度无保证，满载 -race 下 Invoke 可能先命中绑定而误判断言。
func TestDeviceToolBindingRebindAfterDisconnect(t *testing.T) {
	p := newDeviceToolPlugin(t, 0, &scriptedToolProvider{msgs: []core.Message{
		deviceToolCallRound("call-dev-1"),
		{Role: "assistant", Content: "buzzed the device"},
	}})
	sid := p.currentSession().ID

	callerA := &scriptedDeviceCaller{toolsJSON: deviceToolsPayload, callRes: `{"result":"from-A"}`}
	srcA := p.ClientToolSource("conn-A", callerA)
	tools := srcA(context.Background()) // 绑定 conn-A

	// 断连编排:死执行器陷阱(若被静默路由,Invoke 必失败留下计数证据)+
	// Unbind——handler.Close 的断连收口等价物,先于 StartRun(见上注)。
	callerA.failCalls(errors.New("connection dead"))
	p.UnbindCapabilities("conn-A")

	var toolResults []string
	cb, _ := waitToolResultCollect(func() {}, &toolResults) // 只收集 tool_result

	h, err := p.manager.StartRun(sid, runtimeagent.RunRequest{
		Input:      core.TextInput("vibrate the device"),
		ToolSource: func(context.Context) []core.Tool { return tools },
	}, cb)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	waitRunState(t, h, runtimeagent.RunWaitingCapability) // 断连 → waiting_capability

	// 重绑:新连接 conn-B 声明同一工具(binder 探测 + Bind,就绪通知唤醒等待者)。
	callerB := &scriptedDeviceCaller{toolsJSON: deviceToolsPayload, callRes: `{"result":"from-B"}`}
	srcB := p.ClientToolSource("conn-B", callerB)
	if got := srcB(context.Background()); len(got) != 1 {
		t.Fatalf("rebind probe returned %d tools, want 1", len(got))
	}

	wctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := h.Wait(wctx) // 工具在 conn-B 执行完成 → RunCompleted
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}

	if got := callerA.callCount(); got != 0 {
		t.Fatalf("dead executor forwarded %d x-device/call(s), want 0(绝不静默路由到已断开连接)", got)
	}
	if got := callerB.callCount(); got != 1 {
		t.Fatalf("conn-B forwarded %d x-device/call(s), want 1(重绑后恰执行一次)", got)
	}
	if len(toolResults) != 1 || toolResults[0] != "from-B" {
		t.Fatalf("tool results = %v, want [from-B](结果来自 conn-B)", toolResults)
	}
	if res.State != runtimeagent.RunCompleted {
		t.Fatalf("state = %q, want RunCompleted", res.State)
	}
}

// TestDeviceToolBindingTimeoutFails:绑定 → 断连(Unbind,无重绑)→ 短窗等待
// (capability_wait_timeout=1s)→ 超时返回明确失败文本交 Agent → run 正常
// RunCompleted(失败是工具结果不是执行异常;有界,不挂死)。
func TestDeviceToolBindingTimeoutFails(t *testing.T) {
	p := newDeviceToolPlugin(t, 1, &scriptedToolProvider{msgs: []core.Message{
		deviceToolCallRound("call-dev-t"),
		{Role: "assistant", Content: "handled unavailable tool"},
	}})
	sid := p.currentSession().ID

	caller := &scriptedDeviceCaller{toolsJSON: deviceToolsPayload, callRes: `{"result":"from-A"}`}
	src := p.ClientToolSource("conn-A", caller)
	tools := src(context.Background())

	p.UnbindCapabilities("conn-A") // 断连:等待预算耗尽是唯一出口(无重绑)

	var toolResults []string
	cb, _ := waitToolResultCollect(func() {}, &toolResults) // 只收集 tool_result

	h, err := p.manager.StartRun(sid, runtimeagent.RunRequest{
		Input:      core.TextInput("vibrate the device"),
		ToolSource: func(context.Context) []core.Tool { return tools },
	}, cb)
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	wctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := h.Wait(wctx)
	if err != nil {
		t.Fatalf("Wait: %v(超时必须收敛,不挂死)", err)
	}

	if len(toolResults) != 1 {
		t.Fatalf("tool results = %v, want exactly 1", toolResults)
	}
	if !strings.Contains(toolResults[0], "device tool "+deviceToolName+" unavailable: connection lost") ||
		!strings.Contains(toolResults[0], "waited") {
		t.Fatalf("tool result %q missing explicit failure text", toolResults[0])
	}
	if got := caller.callCount(); got != 0 {
		t.Fatalf("unbound executor forwarded %d x-device/call(s), want 0", got)
	}
	if res.State != runtimeagent.RunCompleted {
		t.Fatalf("state = %q, want RunCompleted(失败结果交给 Agent,run 不失败)", res.State)
	}
}
