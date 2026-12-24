// Package model 定义 daemon 内部插件、命令与前端上下文协议。
package model

import (
	"context"
	"errors"

	"github.com/tinguo/goworker/ai-core/core"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/hitl"
)

// ErrConfigRevisionConflict reports an optimistic configuration update based on a stale revision.
var ErrConfigRevisionConflict = errors.New("configuration revision conflict")

// Plugin 是每个插件必须实现的接口。
//
// 生命周期：
//  1. Init(hub) — 注册命令、建立连接
//  2. Start()   — 启动后台 goroutine
//  3. Stop()    — 优雅关闭资源
type Plugin interface {
	Name() string
	Init(h *Hub) error
	Start() error
	Stop() error
}

// DependentPlugin 是可选接口，声明依赖的其他插件。
// Hub 会在 Init 前校验依赖是否已注册。
type DependentPlugin interface {
	Plugin
	Dependencies() []string
}

// EventAwarePlugin 是可选接口，接收生命周期事件通知。
type EventAwarePlugin interface {
	Plugin
	OnEvent(event Event) error
}

// Hub 是插件注册、事件广播的抽象接口。
// 具体实现由 daemon/internal/core.Engine 完成，插件在 Init 时通过 *Hub 注册命令。
type Hub struct {
	RegisterCommand            func(cmd Command) error
	RegisterTool               func(tool Tool) error
	AddEventListener           func(fn func(Event))
	Plugin                     func(name string) Plugin
	Plugins                    func() []string
	Tools                      func() []Tool
	Notify                     func(event Event)
	Eval                       func(ctx *Context, input string) error
	Config                     any // Deprecated: legacy construction-time config pointer; use ConfigSnapshot.
	ConfigSnapshot             func() *runtimeconfig.Config
	ConfigSnapshotWithRevision func() (*runtimeconfig.Config, string)
	UpdateConfig               func(func(*runtimeconfig.Config) error) (*runtimeconfig.Config, error)
	UpdateConfigAtRevision     func(string, func(*runtimeconfig.Config) error) (*runtimeconfig.Config, string, error)
	SaveConfig                 func(any) error                // Compatibility replacement API; prefer UpdateConfig.
	SetFallbackHandler         func(func(ctx *Context) error) // 设置未匹配命令的兜底处理器
	RegisterCapability         func(name string, capability any) error
	Capability                 func(name string) (any, bool)
	UnregisterCapability       func(name string)
}

// ---- 命令 ----

// Command 是一个命名的可执行操作。
type Command struct {
	Name        string
	Aliases     []string
	Description string
	// LocalOnly restricts command discovery to local frontends (including aliases).
	// It is not an authorization check: handlers must still enforce their context requirements.
	LocalOnly bool
	// Authorize runs after arguments are parsed and before middleware or handler execution.
	Authorize func(ctx *Context) error
	Handler   func(ctx *Context) error
}

// ---- MCP / AI Tool ----

// Tool 是给 LLM 调用的工具（MCP 风格）。
type Tool struct {
	Name        string
	Description string
	Schema      []byte // JSON Schema
	Metadata    map[string]string
	Handler     func(ctx *Context, params []byte) (any, error)
}

// ---- 事件 ----

type EventType string

const (
	EventPluginStarted EventType = "plugin:started"
	EventPluginStopped EventType = "plugin:stopped"
	EventLogin         EventType = "login"
	EventLogout        EventType = "logout"
	EventQuit          EventType = "quit"
)

type Event struct {
	Type    EventType
	Payload any
}

// ---- 执行上下文 ----

// PageColumn describes a display column. A positive MaxWidth permits
// the presentation layer to shorten that column; other columns stay intact.
type PageColumn struct {
	Header   string
	MaxWidth int
}

// PageList is a presentation request for a fixed snapshot of tabular rows.
type PageList struct {
	Title    string
	Columns  []PageColumn
	Rows     [][]string
	PageSize int
	Footer   string
}

type FrontendContext struct {
	Paginate    func(context.Context, PageList) error            // optional frontend-owned list navigation
	Decide      func(*hitl.InterruptRequest) hitl.Decision       // 前端注入：执行一次 HITL 决策会话（nil 表示不支持交互式确认）
	ToolSource  func(ctx context.Context) []core.Tool            // 前端注入：本轮请求的连接级工具源（nil = 无），惰性调用
	ToolOptions ToolCollectionOptions                            // 前端注入：runtime 默认工具收集选项
	Writer      func(string)                                     // 输出回调，由前端注入
	WriteToken  func(kind RenderKind, content string, done bool) // 前端注入：terminal renderer 兼容回调
	EmitToken   func(core.Token)                                 // 前端注入：保留结构化语义的用户可见 token 流
	Publish     func(event string, data any)                     // 可选：广播事件（status bar 用），线程安全
}

// Context 是命令执行的上下文。
// 由前端创建，经 Engine 传入命令 Handler。
type Context struct {
	FrontendContext
	Ctx     context.Context // 请求上下文，用于超时/取消传播（从请求链继承）
	Args    []string        // 命令参数，由 Engine.Eval 解析填入
	Session Session         // 用户会话，由前端/中间件注入
	Values  map[string]any  // 扩展数据，中间件间传递
}

// Session 是只读的用户会话信息。
type Session struct {
	UserID   string
	Username string
	Token    string
}

func (s Session) IsValid() bool {
	return s.UserID != ""
}

// ---- 拦截器 ----

// PluginInterceptor 是命令执行拦截器。
// 可以读取/修改 Context，或提前返回错误中断执行。
type PluginInterceptor func(ctx *Context, next func() error) error

// SessionProvider 根据凭证还原 Session。
type SessionProvider interface {
	Resume(token string) (Session, bool)
}
