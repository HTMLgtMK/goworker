package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/ai-memory"
	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/mcp"
	runtimeopenai "github.com/tinguo/goworker/ai-runtime/provider/openai"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-runtime/skills"
	"github.com/tinguo/goworker/ai-sandbox"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// testHub 构造一个最小可用的 model.Hub。UpdateConfig 模拟 engine 的事务语义：
// mutate 作用于深拷贝候选，经 SaveConfig 提交（失败不落、原配置不变）——测试
// 通过覆写 SaveConfig 制造持久化失败。saved 记录每次成功提交的候选。
func testHub(cfg *runtimeconfig.Config) (*model.Hub, *[]*runtimeconfig.Config) {
	var saved []*runtimeconfig.Config
	clone := func() *runtimeconfig.Config {
		next := *cfg
		next.LLM = cfg.LLM.Clone()
		next.Sandbox.DeniedPatterns = append([]string(nil), cfg.Sandbox.DeniedPatterns...)
		next.Sandbox.RiskyPatterns = append([]sandbox.RiskPatternConfig(nil), cfg.Sandbox.RiskyPatterns...)
		next.Sandbox.SafeCommands = append([]string(nil), cfg.Sandbox.SafeCommands...)
		next.Sandbox.AllowRules = append([]sandbox.AllowRuleConfig(nil), cfg.Sandbox.AllowRules...)
		next.Sandbox.ToolAllowRules = append([]sandbox.ToolAllowRuleConfig(nil), cfg.Sandbox.ToolAllowRules...)
		return &next
	}
	hub := &model.Hub{}
	hub.Config = cfg
	hub.SaveConfig = func(c any) error {
		rc, ok := c.(*runtimeconfig.Config)
		if !ok {
			return errors.New("unexpected config type")
		}
		*cfg = *rc
		saved = append(saved, rc)
		return nil
	}
	hub.ConfigSnapshot = clone
	hub.ConfigSnapshotWithRevision = func() (*runtimeconfig.Config, string) { return clone(), "test-rev-1" }
	hub.UpdateConfig = func(mutate func(*runtimeconfig.Config) error) (*runtimeconfig.Config, error) {
		next := clone()
		if err := mutate(next); err != nil {
			return nil, err
		}
		if err := hub.SaveConfig(next); err != nil {
			return nil, err
		}
		return next, nil
	}
	hub.UpdateConfigAtRevision = func(_ string, mutate func(*runtimeconfig.Config) error) (*runtimeconfig.Config, string, error) {
		next, err := hub.UpdateConfig(mutate)
		if err != nil {
			return nil, "test-rev-1", err
		}
		return next, "test-rev-1", nil
	}
	hub.Tools = func() []model.Tool { return nil } // collectTools 依赖，缺了会 nil 函数 panic
	return hub, &saved
}

func TestValidateSessionCWDUsesCurrentConfigSnapshot(t *testing.T) {
	oldBoundary := t.TempDir()
	oldCWD := filepath.Join(oldBoundary, "old")
	if err := os.Mkdir(oldCWD, 0o700); err != nil {
		t.Fatalf("mkdir old cwd: %v", err)
	}
	currentBoundary := t.TempDir()
	currentCWD := filepath.Join(currentBoundary, "current")
	if err := os.Mkdir(currentCWD, 0o700); err != nil {
		t.Fatalf("mkdir current cwd: %v", err)
	}

	legacy := &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{AllowedWorkDir: oldBoundary}}
	current := &runtimeconfig.Config{Sandbox: sandbox.SandboxConfig{AllowedWorkDir: currentBoundary}}
	p := &AgentPlugin{
		cfg: legacy,
		hub: &model.Hub{ConfigSnapshot: func() *runtimeconfig.Config { return current }},
	}

	if err := p.validateSessionCWD(currentCWD); err != nil {
		t.Errorf("CWD inside current boundary rejected: %v", err)
	}
	if err := p.validateSessionCWD(oldCWD); err == nil {
		t.Errorf("CWD allowed only by construction-time config was accepted")
	}
}

func TestCollectToolsCanOmitOnlyRuntimeDefaults(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	hub.Tools = func() []model.Tool {
		return []model.Tool{
			{Name: "bash", Description: "plugin bash"},
			{Name: "read_file", Description: "plugin reader"},
			{Name: "plugin_tool", Description: "plugin tool"},
		}
	}
	p := &AgentPlugin{hub: hub, cfg: cfg}
	resources := &sessionResources{mcpTools: []core.Tool{{Name: "mcp_tool"}}}

	tools := p.collectToolsWithResources(nil, resources, runtimeagent.ToolCollectionOptions{DisableDefaultTools: true})
	got := make(map[string]int, len(tools))
	for _, tool := range tools {
		got[tool.Name]++
	}
	for _, name := range []string{"bash", "read_file", "plugin_tool", "mcp_tool"} {
		if got[name] != 1 {
			t.Errorf("tool %q count = %d, want exactly one custom tool", name, got[name])
		}
	}
	if got["write_file"] != 0 {
		t.Errorf("default write_file tool should be omitted, got count %d", got["write_file"])
	}

	collector := &core.HostToolCollector{}
	allTools := p.collectToolsWithResources(nil, resources, runtimeagent.ToolCollectionOptions{HostTools: collector})
	allTools = append(allTools, collector.Tools()...)
	for name, want := range map[string]int{"bash": 2, "read_file": 2, "write_file": 1} {
		if count := countCoreTools(allTools, name); count != want {
			t.Errorf("tool %q count = %d, want %d including registered same-name tools", name, count, want)
		}
	}
}

func countCoreTools(tools []core.Tool, name string) int {
	count := 0
	for _, tool := range tools {
		if tool.Name == name {
			count++
		}
	}
	return count
}

func TestCollectToolsExecutesRegisteredHandlerWithStructuredArguments(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	want := map[string]any{"feature_id": "feat_test", "request_key": "agent-import-1"}
	hub.Tools = func() []model.Tool {
		return []model.Tool{{
			Name: "feature_import",
			Metadata: map[string]string{
				"risk_level": "critical", "requires_permission": "true", "permission_policy": "always_hitl",
			},
			Handler: func(ctx *model.Context, params []byte) (any, error) {
				if ctx.Ctx == nil {
					t.Fatal("request context was not forwarded")
				}
				var got map[string]any
				if err := json.Unmarshal(params, &got); err != nil {
					return nil, err
				}
				return map[string]any{"received": got}, nil
			},
		}}
	}
	p := &AgentPlugin{hub: hub, cfg: cfg}
	tools := p.collectToolsWithResources(nil, nil, runtimeagent.ToolCollectionOptions{DisableDefaultTools: true})
	if len(tools) != 1 {
		t.Fatalf("tools = %d, want one", len(tools))
	}
	if tools[0].Metadata["permission_policy"] != "always_hitl" || tools[0].Metadata["risk_level"] != "critical" {
		t.Fatalf("tool metadata = %#v, explicit approval policy was lost", tools[0].Metadata)
	}
	got, err := tools[0].Execute(context.Background(), want)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	var result map[string]map[string]any
	if err := json.Unmarshal([]byte(got), &result); err != nil {
		t.Fatalf("result %q is not JSON: %v", got, err)
	}
	if !reflect.DeepEqual(result["received"], want) {
		t.Fatalf("handler args = %#v, want %#v", result["received"], want)
	}
}

func TestCollectToolsFallsBackToCommandForHandlerlessTools(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	var evaluated string
	hub.Tools = func() []model.Tool { return []model.Tool{{Name: "legacy_tool"}} }
	hub.Eval = func(_ *model.Context, input string) error {
		evaluated = input
		return nil
	}
	p := &AgentPlugin{hub: hub, cfg: cfg}
	tools := p.collectToolsWithResources(nil, nil, runtimeagent.ToolCollectionOptions{DisableDefaultTools: true})
	if _, err := tools[0].Execute(context.Background(), map[string]any{"ignored": true}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if evaluated != "/legacy_tool" {
		t.Fatalf("evaluated = %q, want /legacy_tool", evaluated)
	}
}

func TestCollectToolsPreservesRegisteredToolMetadata(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	hub.Tools = func() []model.Tool {
		return []model.Tool{{
			Name:        "custom_write",
			Description: "custom tool",
			Metadata: map[string]string{
				"risk_level":          "medium",
				"requires_permission": "true",
				"allow_always_key":    "custom_write",
			},
		}}
	}
	p := &AgentPlugin{hub: hub, cfg: cfg}

	for _, tool := range p.collectTools(nil, runtimeagent.ToolCollectionOptions{HostTools: &core.HostToolCollector{}}) {
		if tool.Name != "custom_write" {
			continue
		}
		if tool.Metadata["risk_level"] != "medium" || tool.Metadata["requires_permission"] != "true" || tool.Metadata["allow_always_key"] != "custom_write" {
			t.Fatalf("metadata = %#v, want registered policy metadata", tool.Metadata)
		}
		return
	}
	t.Fatal("custom tool was not collected")
}

func TestAgentPluginPersistAllowRule(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, saved := testHub(cfg)
	p := &AgentPlugin{hub: hub, cfg: cfg}
	rule := sandbox.AllowRule{
		MatchTokens: []string{"git", "push"},
		MaxRisk:     sandbox.RiskHigh,
		Effects:     sandbox.Effects(sandbox.EffectNetwork),
	}

	if err := p.persistAllowRule(rule); err != nil {
		t.Fatalf("persistAllowRule: %v", err)
	}
	if len(cfg.Sandbox.AllowRules) != 1 || len(*saved) != 1 {
		t.Fatalf("rules=%v saves=%d, want one rule and one save", cfg.Sandbox.AllowRules, len(*saved))
	}
	got := cfg.Sandbox.AllowRules[0]
	if got.Match != "git push" || got.MaxRisk != "high" || len(got.Effects) != 1 || got.Effects[0] != "network" {
		t.Errorf("persisted rule = %+v", got)
	}
	if err := p.persistAllowRule(rule); err != nil {
		t.Fatalf("duplicate persistAllowRule: %v", err)
	}
	if len(cfg.Sandbox.AllowRules) != 1 || len(*saved) != 1 {
		t.Errorf("duplicate rule was persisted: rules=%v saves=%d", cfg.Sandbox.AllowRules, len(*saved))
	}
}

func TestAgentPluginPersistToolAllowRule(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, saved := testHub(cfg)
	p := &AgentPlugin{hub: hub, cfg: cfg}
	rule := sandbox.ToolAllowRule{Key: "mcp_filesystem_write", MaxRisk: sandbox.RiskElevated, Desc: "trusted writer"}

	if err := p.persistToolAllowRule(rule); err != nil {
		t.Fatalf("persistToolAllowRule: %v", err)
	}
	if len(cfg.Sandbox.ToolAllowRules) != 1 || len(*saved) != 1 {
		t.Fatalf("rules=%v saves=%d, want one rule and one save", cfg.Sandbox.ToolAllowRules, len(*saved))
	}
	got := cfg.Sandbox.ToolAllowRules[0]
	if got.Key != rule.Key || got.MaxRisk != "elevated" || got.Desc != rule.Desc {
		t.Errorf("persisted rule = %+v", got)
	}
	if err := p.persistToolAllowRule(rule); err != nil {
		t.Fatalf("duplicate persistToolAllowRule: %v", err)
	}
	if len(cfg.Sandbox.ToolAllowRules) != 1 || len(*saved) != 1 {
		t.Errorf("duplicate rule was persisted: rules=%v saves=%d", cfg.Sandbox.ToolAllowRules, len(*saved))
	}
}

func TestAgentPluginPersistToolAllowRuleConcurrentDeduplicates(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, saved := testHub(cfg)
	p := &AgentPlugin{hub: hub, cfg: cfg}
	rule := sandbox.ToolAllowRule{Key: "mcp_filesystem_write", MaxRisk: sandbox.RiskElevated}

	const calls = 16
	var wg sync.WaitGroup
	errs := make(chan error, calls)
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- p.persistToolAllowRule(rule)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("persistToolAllowRule: %v", err)
		}
	}
	if len(cfg.Sandbox.ToolAllowRules) != 1 || len(*saved) != 1 {
		t.Fatalf("concurrent rules=%v saves=%d, want one rule and one save", cfg.Sandbox.ToolAllowRules, len(*saved))
	}
}

func TestAgentPluginPersistToolAllowRuleRollsBackOnSaveFailure(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	hub.SaveConfig = func(any) error { return errors.New("disk full") }
	p := &AgentPlugin{hub: hub, cfg: cfg}

	err := p.persistToolAllowRule(sandbox.ToolAllowRule{Key: "mcp_write", MaxRisk: sandbox.RiskMedium})
	if err == nil {
		t.Fatal("save failure should be returned")
	}
	if len(cfg.Sandbox.ToolAllowRules) != 0 {
		t.Fatalf("failed save mutated tool rules: %+v", cfg.Sandbox.ToolAllowRules)
	}
}

// 需要固定 provider 的测试用 newAgentPluginP。
func newAgentPlugin(hub *model.Hub) *AgentPlugin {
	cfg, _ := hub.Config.(*runtimeconfig.Config)
	p := &AgentPlugin{hub: hub, cfg: cfg, manager: runtimeagent.NewSessionManager()}
	// PR1:与 NewPlugin 同形装配 Application Control Plane(runcontrol_test 等经
	// 委托面调用控制操作;直接构造 AgentPlugin 的测试桩必须自行接线,否则委托
	// 面解引用 nil control)。
	p.control = agentcontrol.NewService(p.manager, p, p)
	// 与 Init 编排一致：资源确认后组装 deps + 创建会话
	p.deps = runtimeagent.SessionDeps{
		Config:       cfg,
		AuditDir:     "",
		Memory:       p.memory,
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider: func(cfg *runtimeconfig.Config) (core.Provider, error) {
			provider, _, err := cfg.LLM.ResolveCurrent()
			if err != nil {
				return nil, err
			}
			return runtimeopenai.NewProvider("mock", provider.Endpoint, provider.APIKey, cfg.LLM.Current.Model, &http.Client{}), nil
		},
		PersistAllowRule: p.persistAllowRule,
	}
	p.providerFactory = p.deps.NewProvider
	p.refreshSession()
	return p
}

// newAgentPluginP 注入固定 provider：深播种测试不依赖真实 LLM 端点。
func newAgentPluginP(hub *model.Hub, pv core.Provider) *AgentPlugin {
	cfg, _ := hub.Config.(*runtimeconfig.Config)
	p := &AgentPlugin{hub: hub, cfg: cfg, manager: runtimeagent.NewSessionManager()}
	p.providerFactory = func(*runtimeconfig.Config) (core.Provider, error) { return pv, nil }
	// PR1:与 NewPlugin 同形装配 Application Control Plane(控制操作的委托面
	// 消费方;直接构造 AgentPlugin 的测试桩必须自行接线)。
	p.control = agentcontrol.NewService(p.manager, p, p)
	p.deps = runtimeagent.SessionDeps{
		Config:       cfg,
		AuditDir:     "",
		Memory:       p.memory,
		CollectTools: func(*sandbox.Config, runtimeagent.ToolCollectionOptions) []core.Tool { return nil },
		NewProvider: func(*runtimeconfig.Config) (core.Provider, error) {
			return pv, nil
		},
		PersistAllowRule: p.persistAllowRule,
	}
	p.refreshSession()
	return p
}

// fixedProvider 每次调用返回固定 assistant 内容，用于播种会话/压缩。
type fixedProvider struct{ content string }

func (p fixedProvider) Name() string  { return "fixed" }
func (p fixedProvider) Model() string { return "m" }
func (p fixedProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	return &core.ChatResponse{Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: p.content}}}}, nil
}
func (p fixedProvider) ChatStream(context.Context, *core.ChatRequest) (<-chan core.Token, error) {
	return nil, errors.New("not implemented")
}

// ensureDefaultSession is a test fixture helper for legacy tests that need an explicitly
// selected runtime. Production requests never call this; user-facing session creation is
// owned by CLI prompt submission or ACP session/new.
func (p *AgentPlugin) ensureDefaultSession() (*runtimeagent.SessionRuntime, error) {
	if rt := p.currentSession(); rt != nil {
		return rt, nil
	}
	resources := p.currentResources()
	if p.repo == nil {
		rt := runtimeagent.NewSessionRuntime("current", runtimeagent.NewSession(p.deps))
		p.associateResources(rt.ID, resources)
		if err := p.swapCurrentRuntime(rt); err != nil {
			return nil, err
		}
		return rt, nil
	}
	id, rollback, err := p.createPendingBoundSession("", resources)
	if err != nil {
		return nil, err
	}
	defer p.releasePendingSession(id)
	rt := p.manager.Get(id)
	if rt == nil {
		return nil, errors.Join(errors.New("test session has no runtime"), rollback())
	}
	if err := p.swapCurrentRuntime(rt); err != nil {
		return nil, errors.Join(err, rollback())
	}
	return rt, nil
}

// seedRuns 走公开 Run API 播种会话：每轮追加 user input + assistant 回复。
// daemon 拿不到 Session 内部字段，这是唯一正当的填充路径。
func seedRuns(p *AgentPlugin, inputs ...string) {
	var out strings.Builder
	s := p.boundSession()
	for _, in := range inputs {
		_, _ = s.Run(context.Background(), runtimeagent.RunRequest{Input: in}, runtimeagent.RunCallbacks{
			Write: func(s string) { out.WriteString(s) },
		})
	}
}

// setMemory 设置插件 memory 并重建会话，模拟 Init 的编排顺序（资源就绪后创建会话）。
// SessionDeps 是值拷贝：直接改 p.memory 不会传导到已创建会话的 deps，必须重建。
func (p *AgentPlugin) setMemory(c *memory.Client) {
	p.memory = c
	p.deps.Memory = c
	p.refreshSession()
}

// refreshSession 重建会话 runtime（同 id 换轨，与旧 helper 语义一致）：memory
// 等基座变更是值拷贝，必须重建 runtime 才传导（setMemory 同款）。无 current 时
// 走惰性首边界（ensureDefaultSession：持久化建边界或内存态降级）。Panic 保持
// helper 的 fail-fast 契约。
func (p *AgentPlugin) refreshSession() {
	if rt := p.currentSession(); rt != nil {
		resources := p.refreshResources()
		st := p.storeFor(rt)
		if st == nil {
			rt = runtimeagent.NewSessionRuntime("current", runtimeagent.NewSession(p.deps))
			p.associateResources(rt.ID, resources)
			if err := p.swapCurrentRuntime(rt); err != nil {
				panic(err)
			}
			return
		}
		rebuilt, err := p.buildRuntimeWithResources(st, resources)
		if err != nil {
			panic(err)
		}
		if err := p.swapCurrentRuntime(rebuilt); err != nil {
			panic(err)
		}
		return
	}
	if _, err := p.ensureDefaultSession(); err != nil {
		panic(err)
	}
}

// newContext 构造带输出捕获的 model.Context。
// WriteToken 与 Writer 都写进同一 buffer —— Session.Run 的流式输出测试需要它。
func newContext(args ...string) (*model.Context, *strings.Builder) {
	var buf strings.Builder
	return &model.Context{
		Ctx:  context.Background(),
		Args: args,
		FrontendContext: model.FrontendContext{
			Writer:     func(s string) { buf.WriteString(s) },
			WriteToken: func(_ model.RenderKind, s string, _ bool) { buf.WriteString(s) },
		},
	}, &buf
}

func TestHandleModel_SetProviderAndGlobalKeys(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, saved := testHub(cfg)
	p := newAgentPlugin(hub)

	for _, setting := range []string{
		"global.compress_at=0.9",
		"global.compact_keep=25",
		"global.thinking_show=false",
		"thinking_request_mode=reasoning_effort",
		"thinking_effort=high",
	} {
		ctx, buf := newContext("set", setting)
		if err := p.handleModel(ctx); err != nil {
			t.Fatalf("handleModel(%s): %v", setting, err)
		}
		if !strings.Contains(buf.String(), "✔") {
			t.Errorf("handleModel(%s) output = %q, want success", setting, buf.String())
		}
	}
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	model := provider.Models[cfg.LLM.Current.Model]
	if cfg.LLM.CompressAt != 0.9 || cfg.LLM.CompactKeep != 25 || cfg.LLM.Thinking.Show {
		t.Errorf("global LLM config = %+v", cfg.LLM)
	}
	if model.Thinking.RequestMode != runtimeconfig.ThinkingRequestEffort {
		t.Errorf("RequestMode = %q, want reasoning_effort", model.Thinking.RequestMode)
	}
	if model.Thinking.Effort != runtimeconfig.ThinkingEffortHigh {
		t.Errorf("Effort = %q, want high", model.Thinking.Effort)
	}
	if len(*saved) != 5 {
		t.Errorf("SaveConfig called %d times, want 5", len(*saved))
	}
}

func TestHandleModel_ListUseAndFailedSaveRollback(t *testing.T) {
	cfg := runtimeconfig.Default()
	// 新 schema 种子：模型属性挂在 Models map，Current 记录全局选择。
	cfg.LLM.Providers["cc-switch"] = runtimeconfig.ProviderConfig{
		Type:     runtimeconfig.ProviderTypeAnthropic,
		Endpoint: "http://127.0.0.1:15721",
		APIKey:   "PROXY_MANAGED",
		AuthType: runtimeconfig.AnthropicAuthBearer,
		Models: map[string]runtimeconfig.ModelConfig{
			"claude-sonnet-4-6": {ContextWindow: 1048576, MaxTokens: 8192},
			"claude-opus-4-8":   {ContextWindow: 1048576, MaxTokens: 8192},
		},
	}
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	ctx, list := newContext("list")
	if err := p.handleModel(ctx); err != nil {
		t.Fatalf("handleModel(list): %v", err)
	}
	if !strings.Contains(list.String(), "* openai") || !strings.Contains(list.String(), "cc-switch") || strings.Contains(list.String(), "PROXY_MANAGED") {
		t.Errorf("list output = %q", list.String())
	}

	ctx, out := newContext("use", "cc-switch")
	if err := p.handleModel(ctx); err != nil {
		t.Fatalf("handleModel(use): %v", err)
	}
	if cfg.LLM.Current.Provider != "cc-switch" || !strings.Contains(out.String(), "已切换") {
		t.Errorf("use output = %q, current = %+v", out.String(), cfg.LLM.Current)
	}

	originalModel := cfg.LLM.Current.Model
	p.hub.SaveConfig = func(any) error { return errors.New("disk full") }
	ctx, out = newContext("set", "model=claude-opus-4-8")
	if err := p.handleModel(ctx); err != nil {
		t.Fatalf("handleModel(set): %v", err)
	}
	if cfg.LLM.Current.Model != originalModel || !strings.Contains(out.String(), "保存失败") {
		t.Errorf("failed save mutated live config or missed error: %q", out.String())
	}
}

func TestHandleModel_ThinkingHelpStatusAndValidation(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	ctx, help := newContext("help")
	if err := p.handleModel(ctx); err != nil {
		t.Fatalf("handleModel(help): %v", err)
	}
	for _, key := range []string{"thinking_show", "thinking_request_mode", "thinking_effort"} {
		if !strings.Contains(help.String(), key) {
			t.Errorf("help missing %q:\n%s", key, help.String())
		}
	}

	ctx, status := newContext()
	if err := p.handleModel(ctx); err != nil {
		t.Fatalf("handleModel(status): %v", err)
	}
	for _, value := range []string{"Thinking Show:", "Thinking Mode:", "Thinking Effort:"} {
		if !strings.Contains(status.String(), value) {
			t.Errorf("status missing %q:\n%s", value, status.String())
		}
	}

	for _, setting := range []string{
		"global.thinking_show=sometimes",
		"thinking_request_mode=guess",
		"thinking_effort=extreme",
	} {
		beforeGlobal := cfg.LLM.Thinking
		beforeProvider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
		ctx, out := newContext("set", setting)
		if err := p.handleModel(ctx); err != nil {
			t.Fatalf("handleModel(%s): %v", setting, err)
		}
		if !strings.Contains(out.String(), "✘") {
			t.Errorf("handleModel(%s) output = %q, want rejection", setting, out.String())
		}
		// ProviderConfig 含 Models map，不可直接 == 比较（编译期拒绝），用 DeepEqual。
		if cfg.LLM.Thinking != beforeGlobal || !reflect.DeepEqual(cfg.LLM.Providers[cfg.LLM.Current.Provider], beforeProvider) {
			t.Errorf("handleModel(%s) mutated config after rejection", setting)
		}
	}
}

func TestHandleModel_RejectsBadCompressionKeys(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	for _, bad := range []string{"compress_at=1.5", "compress_at=abc", "compact_keep=0", "compact_keep=-2"} {
		ctx, buf := newContext("set", bad)
		if err := p.handleModel(ctx); err != nil {
			t.Fatalf("handleModel(%s): %v", bad, err)
		}
		if !strings.Contains(buf.String(), "✘") {
			t.Errorf("handleModel(%s) should reject, output = %q", bad, buf.String())
		}
	}
}

func TestHandleCompact_CompressesConversation(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.LLM.CompactKeep = 2
	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "COMPACTED"})

	// 播种 3 轮 user/assistant 对（走公开 Run API）
	seedRuns(p, "q", "q", "q")
	if n := len(p.boundSession().Conversation()); n != 6 {
		t.Fatalf("seeded conversation = %d msgs, want 6", n)
	}

	ctx, buf := newContext()
	if err := p.handleCompact(ctx); err != nil {
		t.Fatalf("handleCompact: %v", err)
	}

	conv := p.boundSession().Conversation()
	if len(conv) >= 6 {
		t.Fatalf("conversation not shrunk: %d → %d", 6, len(conv))
	}
	if conv[0].Role != "system" {
		t.Errorf("conversation[0] = %+v, want system summary", conv[0])
	}
	if !strings.Contains(buf.String(), "✔ 已压缩") {
		t.Errorf("output = %q, want success message", buf.String())
	}
}

func TestHandleUsage_ShowsCompaction(t *testing.T) {
	// /compact 后 /usage 必须能看出压缩：消耗进账 + 当前历史占用
	cfg := runtimeconfig.Default()
	cfg.LLM.CompactKeep = 2
	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "COMPACTED"})

	seedRuns(p, "q", "q", "q")

	compactCtx, _ := newContext()
	if err := p.handleCompact(compactCtx); err != nil {
		t.Fatalf("handleCompact: %v", err)
	}
	_, compactions, _ := p.boundSession().UsageSnapshot()
	if len(compactions) != 1 || compactions[0].ContextWindow != selectedContextWindow(cfg) {
		t.Fatalf("compactions = %+v, want one summary call with window %d", compactions, selectedContextWindow(cfg))
	}

	ctx, buf := newContext()
	if err := p.handleUsage(ctx); err != nil {
		t.Fatalf("handleUsage: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "compact: 1 time") {
		t.Errorf("usage output missing compact record:\n%s", out)
	}
	if !strings.Contains(out, "history:") {
		t.Errorf("usage output missing current history estimate:\n%s", out)
	}
}

func TestHandleUsage_UsesCallWindowAndCurrentSnapshot(t *testing.T) {
	cfg := runtimeconfig.Default()
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	modelConfig := provider.Models[cfg.LLM.Current.Model]
	modelConfig.ContextWindow = 32_000
	provider.Models[cfg.LLM.Current.Model] = modelConfig
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = provider

	hub, _ := testHub(cfg)
	p := newAgentPluginP(hub, fixedProvider{content: "answer"})
	seedRuns(p, "question")

	calls, _, total := p.boundSession().UsageSnapshot()
	if len(calls) != 1 || calls[0].ContextWindow != 32_000 {
		t.Fatalf("recorded calls = %+v, want one call with window 32000", calls)
	}
	if err := p.updateRuntimeConfig(func(current *runtimeconfig.Config) error {
		provider := current.LLM.Providers[current.LLM.Current.Provider]
		modelConfig := provider.Models[current.LLM.Current.Model]
		modelConfig.ContextWindow = 64_000
		provider.Models[current.LLM.Current.Model] = modelConfig
		current.LLM.Providers[current.LLM.Current.Provider] = provider
		return nil
	}); err != nil {
		t.Fatalf("update current context window: %v", err)
	}

	ctx, buf := newContext()
	if err := p.handleUsage(ctx); err != nil {
		t.Fatalf("handleUsage: %v", err)
	}
	out := buf.String()
	wantLastPromptPercent := fmt.Sprintf("context: %.2f%%", float64(total.LastPromptTokens)/32_000*100)
	if !strings.Contains(out, wantLastPromptPercent) {
		t.Errorf("output missing previous-call percentage %q:\n%s", wantLastPromptPercent, out)
	}
	historyEstimate := core.EstimateTokens(p.boundSession().Conversation())
	wantHistoryPercent := fmt.Sprintf(", %.2f%% of window", float64(historyEstimate)/64_000*100)
	if !strings.Contains(out, wantHistoryPercent) {
		t.Errorf("output missing current-snapshot percentage %q:\n%s", wantHistoryPercent, out)
	}
}

func TestHandleHistory_ShowsMessages(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	// 长回复用于验证截断渲染
	p := newAgentPluginP(hub, fixedProvider{content: strings.Repeat("x", 300)})

	seedRuns(p, "第一个问题")

	ctx, buf := newContext()
	if err := p.handleHistory(ctx); err != nil {
		t.Fatalf("handleHistory: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "history: 2 messages") {
		t.Errorf("output missing message count:\n%s", out)
	}
	if !strings.Contains(out, "[user") || !strings.Contains(out, "第一个问题") {
		t.Errorf("output missing user message:\n%s", out)
	}
	if !strings.Contains(out, "…") {
		t.Errorf("output should Truncate long content:\n%s", out)
	}
}

func TestHandleCompact_EmptyConversation(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	ctx, buf := newContext()
	if err := p.handleCompact(ctx); err != nil {
		t.Fatalf("handleCompact: %v", err)
	}
	if !strings.Contains(buf.String(), "no conversation history yet") {
		t.Errorf("output = %q, want empty-history hint", buf.String())
	}
}

func TestCollectTools_IncludesSkills(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	p.skills = []skills.Skill{{Name: "gofmt", Description: "格式化 Go 代码", Content: "用 gofmt 清理代码。"}}
	// 惰性 ensure 已发布资源代快照：collectTools 从代快照读技能，注入要写进当前代。
	p.currentResources().skills = append([]skills.Skill(nil), p.skills...)

	tools := p.collectTools(nil, runtimeagent.ToolCollectionOptions{HostTools: &core.HostToolCollector{}})
	var found *core.Tool
	for i := range tools {
		if tools[i].Name == "skill_gofmt" {
			found = &tools[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("skill tool not registered, got: %+v", tools)
	}
	if !strings.Contains(found.Description, "格式化 Go 代码") {
		t.Errorf("description should carry skill purpose: %q", found.Description)
	}
	out, err := found.Execute(context.Background(), map[string]any{})
	if err != nil || out != "用 gofmt 清理代码。" {
		t.Errorf("Execute = %q, %v", out, err)
	}
}

func TestHandleSkills_ListsSkills(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	p.skills = []skills.Skill{
		{Name: "gofmt", Description: "格式化 Go 代码", Content: "..."},
		{Name: "db", Description: "数据库操作", Content: "..."},
	}
	// handleSkills reads the current immutable resource generation.
	resources := &sessionResources{skills: append([]skills.Skill(nil), p.skills...)}
	p.publishResources(resources)
	p.associateResources(p.CurrentSessionID(), resources)

	ctx, buf := newContext()
	ctx.Ctx = nil // Session-independent command reads the published resource generation.
	if err := p.handleSkills(ctx); err != nil {
		t.Fatalf("handleSkills: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "skills: 2 loaded") {
		t.Errorf("missing count: %q", out)
	}
	if !strings.Contains(out, "gofmt") || !strings.Contains(out, "格式化 Go 代码") {
		t.Errorf("missing skill detail: %q", out)
	}
}

func TestHandleSkills_Empty(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	ctx, buf := newContext()
	if err := p.handleSkills(ctx); err != nil {
		t.Fatalf("handleSkills: %v", err)
	}
	if !strings.Contains(buf.String(), "no skills loaded") {
		t.Errorf("output = %q, want empty hint", buf.String())
	}
}

// ---- MCP ----

// fakeMCPClient 是 mcp.Client 的内存替身，测转换逻辑不拉起真实进程。
type fakeMCPClient struct {
	callRes *mcp.CallToolResult
	callErr error
}

func (f *fakeMCPClient) Initialize(context.Context, *mcp.InitializeRequest) (*mcp.InitializeResult, error) {
	return &mcp.InitializeResult{ProtocolVersion: mcp.LatestProtocolVersion}, nil
}
func (f *fakeMCPClient) ListTools(context.Context, *mcp.ListToolsRequest) (*mcp.ListToolsResult, error) {
	return &mcp.ListToolsResult{}, nil
}
func (f *fakeMCPClient) CallTool(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return f.callRes, f.callErr
}
func (f *fakeMCPClient) Close() error { return nil }

// buildFakeMCPServer 编译 internal/mcp/testdata 的假 MCP server，返回可执行路径。
func buildFakeMCPServer(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	// daemon/internal/plugins/agent → 仓库根（4 级上溯）→ ai-runtime/mcp/testdata/fakeserver
	pkgDir := filepath.Join(wd, "..", "..", "..", "..", "ai-runtime", "mcp", "testdata", "fakeserver")
	out := filepath.Join(t.TempDir(), "fakeserver")
	cmd := exec.Command("go", "build", "-o", out, pkgDir)
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("build fakeserver: %v", err)
	}
	return out
}

func TestLoadMCP_ConnectsFakeServer(t *testing.T) {
	serverPath := buildFakeMCPServer(t)
	cfg := runtimeconfig.Default()
	cfg.MCP.Servers = []runtimeconfig.MCPServer{{Name: "fake", Command: serverPath}}
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	p.mcpClients = make(map[string]mcp.Client)

	p.loadMCP()

	if len(p.mcpClients) != 1 {
		t.Fatalf("clients = %d, want 1", len(p.mcpClients))
	}
	if len(p.mcpTools) != 1 {
		t.Fatalf("tools = %+v, want 1", p.mcpTools)
	}
	tool := p.mcpTools[0]
	if tool.Name != "mcp_fake_echo" {
		t.Errorf("tool name = %q, want mcp_fake_echo", tool.Name)
	}
	out, err := tool.Execute(context.Background(), map[string]any{"text": "hi"})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !strings.Contains(out, "hi") {
		t.Errorf("Execute output = %q, want contains hi", out)
	}
	p.Stop() // 回收子进程
}

func TestLoadMCP_UnreachableServerSkips(t *testing.T) {
	cfg := runtimeconfig.Default()
	// 不存在的命令：loadMCP 应降级跳过，不 panic 不阻塞
	cfg.MCP.Servers = []runtimeconfig.MCPServer{{Name: "ghost", Command: "/nonexistent/cmd"}}
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	p.mcpClients = make(map[string]mcp.Client)

	p.loadMCP()

	if len(p.mcpClients) != 0 || len(p.mcpTools) != 0 {
		t.Errorf("ghost server should be skipped, clients=%d tools=%d", len(p.mcpClients), len(p.mcpTools))
	}
}

func TestNewRefreshesRealResourcesWithoutChangingOldSession(t *testing.T) {
	serverPath := buildFakeMCPServer(t)
	configDir := t.TempDir()
	skillsDir := t.TempDir()
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(configDir, "AGENTS.md"), "global instruction generation one")
	write(filepath.Join(configDir, "USER.md"), "profile generation one")
	write(filepath.Join(skillsDir, "lookup", "SKILL.md"), "---\nname: lookup\ndescription: lookup data\n---\nskill generation one")

	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = true
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	cfg.MCP.Servers = []runtimeconfig.MCPServer{{Name: "first", Command: serverPath}}
	paths := runtimeconfig.Paths{ConfigDir: configDir, SkillsUser: skillsDir}
	p := NewPlugin(cfg, paths)
	if err := p.Init(initHub(cfg)); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() {
		if err := p.Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	// 惰性默认会话：Init 不落会话，首边界显式触发（资源代一随边界定格）。
	if _, err := p.ensureDefaultSession(); err != nil {
		t.Fatalf("ensureDefaultSession: %v", err)
	}
	oldID := p.currentSession().ID
	oldResources := p.resourcesForSession(oldID)
	if oldResources == nil || len(oldResources.skills) != 1 || !strings.Contains(oldResources.instruction.Snapshot(), "generation one") {
		t.Fatalf("initial session resources = %+v", oldResources)
	}

	write(filepath.Join(configDir, "AGENTS.md"), "global instruction generation two")
	write(filepath.Join(configDir, "USER.md"), "profile generation two")
	write(filepath.Join(skillsDir, "lookup", "SKILL.md"), "---\nname: lookup\ndescription: lookup data\n---\nskill generation two")
	cfg.MCP.Servers = []runtimeconfig.MCPServer{{Name: "second", Command: serverPath}}

	ctx, _ := newContext("")
	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("/new: %v", err)
	}
	newID := p.currentSession().ID
	if newID == oldID {
		t.Fatal("/new retained the old session ID")
	}
	newResources := p.resourcesForSession(newID)
	if newResources == nil || newResources == oldResources {
		t.Fatal("/new did not bind a fresh resource snapshot")
	}
	if got := oldResources.skills[0].Content; got != "skill generation one" {
		t.Fatalf("old skill snapshot changed to %q", got)
	}
	if got := newResources.skills[0].Content; got != "skill generation two" {
		t.Fatalf("new skill content = %q, want refreshed discovery", got)
	}
	if !strings.Contains(oldResources.instruction.Snapshot(), "generation one") || strings.Contains(oldResources.instruction.Snapshot(), "generation two") {
		t.Fatalf("old instruction snapshot changed: %q", oldResources.instruction.Snapshot())
	}
	if !strings.Contains(newResources.instruction.Snapshot(), "generation two") || strings.Contains(newResources.instruction.Snapshot(), "generation one") {
		t.Fatalf("new instruction snapshot = %q, want refreshed files", newResources.instruction.Snapshot())
	}
	if _, ok := oldResources.clients["first"]; !ok {
		t.Fatal("old session lost its discovered MCP client")
	}
	if _, ok := newResources.clients["second"]; !ok {
		t.Fatal("new session did not discover the updated MCP server")
	}
	if len(oldResources.mcpTools) != 1 || oldResources.mcpTools[0].Name != "mcp_first_echo" {
		t.Fatalf("old MCP tools = %+v", oldResources.mcpTools)
	}
	if len(newResources.mcpTools) != 1 || newResources.mcpTools[0].Name != "mcp_second_echo" {
		t.Fatalf("new MCP tools = %+v", newResources.mcpTools)
	}
	if got, err := oldResources.mcpTools[0].Execute(context.Background(), map[string]any{"text": "old"}); err != nil || !strings.Contains(got, "old") {
		t.Fatalf("old session MCP tool after /new = (%q, %v)", got, err)
	}
	if got, err := newResources.mcpTools[0].Execute(context.Background(), map[string]any{"text": "new"}); err != nil || !strings.Contains(got, "new") {
		t.Fatalf("new session MCP tool = (%q, %v)", got, err)
	}
}

func TestResourceSnapshotsKeepOldMCPCallsAliveAcrossRefresh(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	started := make(chan struct{})
	release := make(chan struct{})
	oldClient := &blockingMCPClient{started: started, release: release}
	oldResources := &sessionResources{
		id:       "old",
		skills:   []skills.Skill{{Name: "old_skill", Content: "old skill body"}},
		clients:  map[string]mcp.Client{"server": oldClient},
		mcpTools: []core.Tool{},
	}
	oldTool, ok := p.mcpToolToCore(oldClient, "server", mcp.Tool{Name: "call"})
	if !ok {
		t.Fatal("could not create old snapshot MCP tool")
	}
	oldResources.mcpTools = []core.Tool{oldTool}
	p.publishResources(oldResources)
	oldTools := p.collectToolsWithResources(nil, oldResources, runtimeagent.ToolCollectionOptions{HostTools: &core.HostToolCollector{}})
	foundOldSkill := false
	for _, tool := range oldTools {
		if tool.Name == "skill_old_skill" {
			foundOldSkill = true
			break
		}
	}
	if !foundOldSkill {
		t.Fatal("old snapshot lost its skill tool")
	}

	newClient := &fakeMCPClient{callRes: &mcp.CallToolResult{Content: []mcp.ContentBlock{{Text: "new"}}}}
	newTool, ok := p.mcpToolToCore(newClient, "server", mcp.Tool{Name: "call"})
	if !ok {
		t.Fatal("could not create new snapshot MCP tool")
	}
	newResources := &sessionResources{
		id:       "new",
		clients:  map[string]mcp.Client{"server": newClient},
		mcpTools: []core.Tool{newTool},
	}

	oldResult := make(chan error, 1)
	go func() {
		got, err := oldTool.Execute(context.Background(), nil)
		if err == nil && got != "old" {
			err = fmt.Errorf("old MCP result = %q, want old", got)
		}
		oldResult <- err
	}()
	<-started
	p.publishResources(newResources)
	if got, err := newTool.Execute(context.Background(), nil); err != nil || got != "new" {
		t.Fatalf("new MCP tool returned (%q, %v), want (new, nil)", got, err)
	}
	select {
	case err := <-oldResult:
		t.Fatalf("old MCP call finished before release: %v", err)
	default:
	}
	close(release)
	if err := <-oldResult; err != nil {
		t.Fatalf("old MCP call after refresh: %v", err)
	}
	if oldClient.closed {
		t.Fatal("refresh closed the old MCP client")
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !oldClient.closed {
		t.Fatal("Stop did not close the retained old MCP client")
	}
}

type blockingMCPClient struct {
	started chan struct{}
	release chan struct{}
	closed  bool
}

func (c *blockingMCPClient) Initialize(context.Context, *mcp.InitializeRequest) (*mcp.InitializeResult, error) {
	return &mcp.InitializeResult{}, nil
}
func (c *blockingMCPClient) ListTools(context.Context, *mcp.ListToolsRequest) (*mcp.ListToolsResult, error) {
	return &mcp.ListToolsResult{}, nil
}
func (c *blockingMCPClient) CallTool(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	close(c.started)
	select {
	case <-c.release:
		return &mcp.CallToolResult{Content: []mcp.ContentBlock{{Text: "old"}}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (c *blockingMCPClient) Close() error {
	c.closed = true
	return nil
}

func TestMCPToolToCore_ExecuteCallsServer(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	c := &fakeMCPClient{callRes: &mcp.CallToolResult{Content: []mcp.ContentBlock{{Type: "text", Text: "result!"}}}}

	tool, ok := p.mcpToolToCore(c, "db", mcp.Tool{Name: "query", Description: "run sql", InputSchema: map[string]any{"type": "object"}, Meta: map[string]any{"x-goworker/risk_level": "elevated"}})
	if !ok {
		t.Fatal("conversion failed")
	}
	if tool.Metadata["risk_level"] != "unclassified" || tool.Metadata["x-goworker/risk_level"] != "elevated" || tool.Metadata["requires_permission"] != "true" || tool.Metadata["allow_always_key"] != tool.Name {
		t.Errorf("metadata = %#v, want canonical MCP policy metadata", tool.Metadata)
	}
	out, err := tool.Execute(context.Background(), map[string]any{"sql": "select 1"})
	if err != nil || out != "result!" {
		t.Errorf("Execute = %q, %v", out, err)
	}
}

func TestMCPToolToCore_LongNameSkipped(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	c := &fakeMCPClient{}

	// name 超长 → 工具名 > 64 会被 OpenAI 拒绝，这里应跳过
	_, ok := p.mcpToolToCore(c, "server", mcp.Tool{Name: strings.Repeat("x", 60)})
	if ok {
		t.Fatal("long tool name should be skipped")
	}
}

func TestMCPToolToCore_InvalidNameSkipped(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	c := &fakeMCPClient{}

	// 工具名带空格 → 合成名含非法字符，OpenAI 会 400 整个 tools 数组，必须跳过
	if _, ok := p.mcpToolToCore(c, "server", mcp.Tool{Name: "my tool"}); ok {
		t.Fatal("tool name with space should be skipped")
	}
	// server 名带点同样拦截
	if _, ok := p.mcpToolToCore(c, "my.server", mcp.Tool{Name: "read"}); ok {
		t.Fatal("server name with dot should be skipped")
	}
}

func TestMCPToolToCore_EmptySchemaNormalized(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	c := &fakeMCPClient{callRes: &mcp.CallToolResult{}}

	tool, ok := p.mcpToolToCore(c, "db", mcp.Tool{Name: "query"}) // InputSchema 为空
	if !ok {
		t.Fatal("conversion failed")
	}
	if tool.Parameters["type"] != "object" {
		t.Errorf("empty schema should be normalized to object, got %+v", tool.Parameters)
	}
}

func TestHandleMCP_NoServers(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)

	ctx, buf := newContext()
	if err := p.handleMCP(ctx); err != nil {
		t.Fatalf("handleMCP: %v", err)
	}
	if !strings.Contains(buf.String(), "no MCP servers configured") {
		t.Errorf("output = %q, want no-server hint", buf.String())
	}
}

func TestHandleMCP_ShowsServers(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.MCP.Servers = []runtimeconfig.MCPServer{{Name: "filesystem", Command: "npx", Args: []string{"-y", "x"}}}
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	p.mcpClients = make(map[string]mcp.Client)
	p.mcpTools = []core.Tool{{Name: "mcp_filesystem_read", Description: "x"}}
	// 惰性 ensure 已发布资源代快照：handleMCP 从代快照读 MCP 工具，注入要写进当前代。
	if res := p.currentResources(); res != nil {
		res.clients = p.mcpClients
		res.mcpTools = append([]core.Tool(nil), p.mcpTools...)
	}

	ctx, buf := newContext()
	if err := p.handleMCP(ctx); err != nil {
		t.Fatalf("handleMCP: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "mcp: 1 configured") {
		t.Errorf("missing count: %q", out)
	}
	if !strings.Contains(out, "filesystem") || !strings.Contains(out, "❌") {
		t.Errorf("missing server/status: %q", out)
	}
	if !strings.Contains(out, "tools: 1 loaded") {
		t.Errorf("missing tool count: %q", out)
	}
}

// newMemoryPlugin 构造带真实 memory Client 的插件，供 /memory 命令测试。
func newMemoryPlugin(t *testing.T) *AgentPlugin {
	t.Helper()
	cfg := runtimeconfig.Default()
	// 测试必须关会话持久化：handleNew 会走真实 startSession，若 Enabled 默认 true
	// 会 Open 用户真实 sessions 目录并恢复 ActiveView，污染数据 + 断言错乱。
	cfg.Session.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	c, err := memory.NewClient(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	p.setMemory(c)
	return p
}

func enableTestSessionPersistence(t *testing.T, p *AgentPlugin) {
	t.Helper()
	root := t.TempDir()
	repo, err := session.OpenRepository(root)
	if err != nil {
		t.Fatalf("OpenRepository: %v", err)
	}
	p.repo = repo
	p.cfg.Session.Enabled = true
	p.cfg.Session.Dir = root
	t.Cleanup(func() {
		if err := p.Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
}

type testCapabilityExecutor struct {
	value string
}

func (e testCapabilityExecutor) Invoke(context.Context, string, []byte) (string, error) {
	return e.value, nil
}

type blockingTestProvider struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingTestProvider) Name() string  { return "blocking-test" }
func (p *blockingTestProvider) Model() string { return "test-model" }
func (p *blockingTestProvider) Chat(context.Context, *core.ChatRequest) (*core.ChatResponse, error) {
	return nil, errors.New("unexpected non-streaming call")
}
func (p *blockingTestProvider) ChatStream(ctx context.Context, _ *core.ChatRequest) (<-chan core.Token, error) {
	p.once.Do(func() { close(p.started) })
	ch := make(chan core.Token)
	go func() {
		defer close(ch)
		select {
		case <-p.release:
		case <-ctx.Done():
			return
		}
		ch <- core.Token{Type: core.TokenTypeText, Done: true, Response: &core.ChatResponse{
			Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: "done"}}},
		}}
	}()
	return ch, nil
}

func TestCreateBoundSessionRollbackDoesNotDeleteDuringActiveRun(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	enableTestSessionPersistence(t, p)
	provider := &blockingTestProvider{started: make(chan struct{}), release: make(chan struct{})}
	p.deps.NewProvider = func(*runtimeconfig.Config) (core.Provider, error) { return provider, nil }

	sessionID, rollback, err := p.CreateBoundSessionWithRollbackFromDraft(t.TempDir(), "creator-connection", agentcontrol.SessionDraft{})
	if err != nil {
		t.Fatalf("CreateBoundSessionWithRollbackFromDraft: %v", err)
	}
	if got := p.control.SessionBindings(sessionID); len(got) != 1 || got[0] != "creator-connection" {
		t.Fatalf("created session references = %v, want creator connection", got)
	}
	handle, err := p.manager.StartRun(sessionID, runtimeagent.RunRequest{Input: "run"}, runtimeagent.RunCallbacks{})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	select {
	case <-provider.started:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not start")
	}

	if err := rollback(); err == nil {
		t.Fatal("rollback deleted a session with an active run")
	}
	if p.manager.Get(sessionID) == nil {
		t.Fatal("rollback removed the active runtime")
	}
	if got := p.control.SessionBindings(sessionID); len(got) != 0 {
		t.Fatalf("creator reference remains after scoped rollback: %v", got)
	}

	close(provider.release)
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := handle.Wait(waitCtx); err != nil {
		t.Fatalf("wait for active run: %v", err)
	}
	if err := rollback(); err != nil {
		t.Fatalf("retry rollback after run completed: %v", err)
	}
	if p.manager.Get(sessionID) != nil {
		t.Fatal("retry rollback left runtime registered")
	}
}

func TestCreateBoundSessionRollbackIsConnectionScoped(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = false
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	enableTestSessionPersistence(t, p)

	workspace := t.TempDir()
	const creator, other = "creator-connection", "other-connection"
	sessionID, rollback, err := p.CreateBoundSessionWithRollbackFromDraft(workspace, creator, agentcontrol.SessionDraft{})
	if err != nil {
		t.Fatalf("CreateBoundSessionWithRollbackFromDraft: %v", err)
	}
	if sessionID == "" || rollback == nil {
		t.Fatalf("creator returned sessionID=%q rollback=%v", sessionID, rollback != nil)
	}

	p.control.BindSessionReference(other, sessionID)
	capabilities := p.manager.Capabilities()
	capabilities.BindConnection(sessionID, creator, []string{"device_call"}, testCapabilityExecutor{value: creator})
	capabilities.BindConnection(sessionID, other, []string{"device_call"}, testCapabilityExecutor{value: other})

	if err := rollback(); err == nil {
		t.Fatal("rollback deleted a session still referenced by another connection")
	}
	bindings := p.control.SessionBindings(sessionID)
	if len(bindings) != 1 || bindings[0] != other {
		t.Fatalf("session bindings after scoped rollback = %v, want only %q", bindings, other)
	}
	executor, ok := capabilities.Lookup(sessionID, "device_call")
	if !ok {
		t.Fatal("scoped rollback removed the other connection's capability")
	}
	if got, err := executor.Invoke(context.Background(), "device_call", nil); err != nil || got != other {
		t.Fatalf("remaining capability = (%q, %v), want owner %q", got, err, other)
	}
	if p.manager.Get(sessionID) == nil {
		t.Fatal("scoped rollback removed a session retained by another connection")
	}

	p.control.UnbindSessionReference(other, sessionID)
	capabilities.Invalidate(sessionID, other)
	if err := rollback(); err != nil {
		t.Fatalf("retry rollback after remaining reference was removed: %v", err)
	}
	if p.manager.Get(sessionID) != nil {
		t.Fatal("successful retry left the created runtime registered")
	}
}

func TestHandleMemory_AddListSearch(t *testing.T) {
	p := newMemoryPlugin(t)

	ctx, _ := newContext("add", "记住：编译命令是 go build ./...")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("add: %v", err)
	}

	ctx, buf := newContext("list")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !strings.Contains(buf.String(), "go build ./...") {
		t.Errorf("list output missing fact: %q", buf.String())
	}

	ctx, buf = newContext("search", "build")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("search: %v", err)
	}
	if !strings.Contains(buf.String(), "go build ./...") {
		t.Errorf("search output missing match: %q", buf.String())
	}

	ctx, buf = newContext("search", "kafka")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("search no-match: %v", err)
	}
	if !strings.Contains(buf.String(), "no matching") {
		t.Errorf("search no-match output: %q", buf.String())
	}
}

func TestHandleMemory_Forget(t *testing.T) {
	p := newMemoryPlugin(t)
	p.memory.AddFact(&memory.Fact{Content: "manual fact", Source: "user"})
	facts, _ := p.memory.ListFacts(10)
	id := facts[0].ID

	ctx, buf := newContext("forget", id)
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if !strings.Contains(buf.String(), "✔ forgot 1") {
		t.Errorf("forget output: %q", buf.String())
	}
	left, _ := p.memory.ListFacts(10)
	if len(left) != 0 {
		t.Errorf("fact survived forget: %+v", left)
	}
}

func TestHandleMemory_DisabledShowsHint(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub) // p.memory 为 nil

	ctx, buf := newContext("list")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("handleMemory: %v", err)
	}
	if !strings.Contains(buf.String(), "未启用") {
		t.Errorf("output = %q, want disabled hint", buf.String())
	}
}

func TestHandleMemory_UnknownSubcommand(t *testing.T) {
	p := newMemoryPlugin(t)
	ctx, buf := newContext("bogus")
	if err := p.handleMemory(ctx); err != nil {
		t.Fatalf("handleMemory: %v", err)
	}
	if !strings.Contains(buf.String(), "未知子命令") {
		t.Errorf("output = %q, want unknown-subcommand hint", buf.String())
	}
}

// lockedBuf 是线程安全的字符串收集器：/new 的后台固化 goroutine 会并发写 writer，
// strings.Builder 直接写会有 data race，测试统一走它。
type lockedBuf struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedBuf) Write(s string) {
	b.mu.Lock()
	b.buf.WriteString(s)
	b.mu.Unlock()
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// waitFor 轮询 b.String() 直到包含 want 或超时。
func (b *lockedBuf) waitFor(t *testing.T, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !strings.Contains(b.String(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %q, output = %q", want, b.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHandleNew_EmptyConversationSkipsCheckpoint(t *testing.T) {
	p := newMemoryPlugin(t) // conversation 为空，不启动后台固化，不碰 LLM
	enableTestSessionPersistence(t, p)

	ctx, buf := newContext()
	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}
	if len(p.boundSession().Conversation()) != 0 {
		t.Errorf("conversation not cleared: %d", len(p.boundSession().Conversation()))
	}
	if !strings.Contains(buf.String(), "New session started") {
		t.Errorf("output = %q", buf.String())
	}
}

func TestHandleNew_CheckpointsConversation(t *testing.T) {
	// mock LLM 固化：返回一条 task + 一条 fact
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/chat/completions") {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(core.ChatResponse{
			Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: `{
				"tasks":[{"title":"fix config","summary_delta":"moved to yaml"}],
				"decisions":[{"action":"add","content":"project uses yaml config","topic":"config"}]}`}}},
		})
	}))
	defer srv.Close()

	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	provider.Endpoint = srv.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = provider
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	ms, _ := memory.NewClient(t.TempDir(), 10)
	enableTestSessionPersistence(t, p)
	p.setMemory(ms)
	seedRuns(p, "q")

	// 固化是后台 goroutine 执行的，writer 必须线程安全
	var out lockedBuf
	ctx := &model.Context{
		Ctx:  context.Background(),
		Args: nil,
		FrontendContext: model.FrontendContext{
			Writer: out.Write,
		},
	}
	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}

	// STM 立即清空（同步路径，不等后台）
	if len(p.boundSession().Conversation()) != 0 {
		t.Errorf("conversation not cleared: %d", len(p.boundSession().Conversation()))
	}
	if !strings.Contains(out.String(), "New session started") {
		t.Errorf("output = %q", out.String())
	}

	// 等后台固化完成：提示回显 + 落库
	out.waitFor(t, "Memory updated", 3*time.Second)
	tasks, _ := ms.ListTasks(10)
	if len(tasks) != 1 || tasks[0].Title != "fix config" {
		t.Errorf("task not checkpointed: %+v", tasks)
	}
	facts, _ := ms.ListFacts(10)
	if len(facts) != 1 || facts[0].Topic != "config" {
		t.Errorf("fact not extracted: %+v", facts)
	}
}

func TestHandleTask_StartListEnd(t *testing.T) {
	p := newMemoryPlugin(t)

	ctx, buf := newContext("start", "write", "docs")
	if err := p.handleTask(ctx); err != nil {
		t.Fatalf("task start: %v", err)
	}
	if !strings.Contains(buf.String(), "已创建 task") {
		t.Errorf("start output: %q", buf.String())
	}

	ctx, buf = newContext("list")
	if err := p.handleTask(ctx); err != nil {
		t.Fatalf("task list: %v", err)
	}
	if !strings.Contains(buf.String(), "write docs") {
		t.Errorf("list output missing task: %q", buf.String())
	}

	ctx, buf = newContext("end")
	if err := p.handleTask(ctx); err != nil {
		t.Fatalf("task end: %v", err)
	}
	if !strings.Contains(buf.String(), "✔ 已关闭") {
		t.Errorf("end output: %q", buf.String())
	}

	ctx, buf = newContext("list")
	if err := p.handleTask(ctx); err != nil {
		t.Fatalf("task list after end: %v", err)
	}
	if !strings.Contains(buf.String(), "no open tasks") {
		t.Errorf("list after end should be empty: %q", buf.String())
	}
}

func TestHandleTask_DisabledShowsHint(t *testing.T) {
	cfg := runtimeconfig.Default()
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub) // p.memory 为 nil

	ctx, buf := newContext("list")
	if err := p.handleTask(ctx); err != nil {
		t.Fatalf("handleTask: %v", err)
	}
	if !strings.Contains(buf.String(), "未启用") {
		t.Errorf("output = %q, want disabled hint", buf.String())
	}
}

func TestInitLeavesCLIInDraftWithoutPersistingSession(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Session.Enabled = true
	cfg.Session.Dir = t.TempDir()
	cfg.Memory.Enabled = false
	hub := &model.Hub{
		Config:             cfg,
		RegisterCommand:    func(model.Command) error { return nil },
		SetFallbackHandler: func(func(*model.Context) error) {},
		Tools:              func() []model.Tool { return nil },
	}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })

	if p.currentSession() != nil {
		t.Fatal("Init created a current runtime; CLI should remain in a session draft")
	}
	items, err := p.repo.List(context.Background())
	if err != nil {
		t.Fatalf("list sessions after Init: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("Init persisted %d sessions, want none", len(items))
	}
}

func TestInit_OpensMemory(t *testing.T) {
	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	cfg.Memory.Dir = t.TempDir()
	hub := &model.Hub{
		Config:             cfg,
		RegisterCommand:    func(model.Command) error { return nil },
		SetFallbackHandler: func(func(*model.Context) error) {},
		Tools:              func() []model.Tool { return nil },
	}
	p := NewPlugin(cfg, runtimeconfig.Paths{})
	if err := p.Init(hub); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if p.memory == nil {
		t.Fatal("memory should be opened")
	}
}

func TestCollectTools_RegistersMemorySearch(t *testing.T) {
	p := newMemoryPlugin(t)
	// 历史事件存在 closed task 里 —— memory_search 必须能捞出来
	p.memory.UpsertTask(&memory.Task{Title: "查询长沙天气", Status: "closed", Summary: "昨天查的"})

	cfg := p.sandboxConfig()
	tools := p.collectTools(&cfg, runtimeagent.ToolCollectionOptions{HostTools: &core.HostToolCollector{}})
	var ms *core.Tool
	for i := range tools {
		if tools[i].Name == "memory_search" {
			ms = &tools[i]
		}
	}
	if ms == nil {
		t.Fatal("memory_search tool not registered when memory enabled")
	}

	out, err := ms.Execute(context.Background(), map[string]any{"query": "长沙"})
	if err != nil {
		t.Fatalf("execute memory_search: %v", err)
	}
	if !strings.Contains(out, "查询长沙天气") {
		t.Errorf("memory_search output missing closed task: %q", out)
	}
	if !strings.Contains(out, "closed") {
		t.Errorf("memory_search output missing task status: %q", out)
	}

	// memory disabled：工具不注册
	hub2, _ := testHub(runtimeconfig.Default())
	p2 := newAgentPlugin(hub2)
	p2.memory = nil
	cfg2 := p2.sandboxConfig()
	for _, tl := range p2.collectTools(&cfg2, runtimeagent.ToolCollectionOptions{HostTools: &core.HostToolCollector{}}) {
		if tl.Name == "memory_search" {
			t.Fatal("memory_search should not register when memory disabled")
		}
	}
}

func TestHandleNew_LtmExtractDisabledSkipsFacts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(core.ChatResponse{
			Choices: []core.ResponseChoice{{Message: core.Message{Role: "assistant", Content: `{
				"tasks":[{"title":"fix config","summary_delta":"moved to yaml"}],
				"decisions":[{"action":"add","content":"should not land","topic":"config"}]}`}}},
		})
	}))
	defer srv.Close()

	cfg := runtimeconfig.Default()
	cfg.Memory.Backend = runtimeconfig.MemoryBackendLegacy
	provider := cfg.LLM.Providers[cfg.LLM.Current.Provider]
	provider.Endpoint = srv.URL
	cfg.LLM.Providers[cfg.LLM.Current.Provider] = provider
	cfg.Memory.LtmExtract = false
	hub, _ := testHub(cfg)
	p := newAgentPlugin(hub)
	ms, _ := memory.NewClient(t.TempDir(), 10)
	enableTestSessionPersistence(t, p)
	p.setMemory(ms)
	seedRuns(p, "q")

	var out lockedBuf
	ctx := &model.Context{
		Ctx:  context.Background(),
		Args: nil,
		FrontendContext: model.FrontendContext{
			Writer: out.Write,
		},
	}
	if err := p.handleNew(ctx); err != nil {
		t.Fatalf("handleNew: %v", err)
	}
	out.waitFor(t, "Memory updated", 3*time.Second)
	tasks, _ := ms.ListTasks(10)
	if len(tasks) != 1 {
		t.Errorf("tasks = %d, want 1 (task extraction stays on)", len(tasks))
	}
	facts, _ := ms.ListFacts(10)
	if len(facts) != 0 {
		t.Errorf("facts = %d, want 0 when ltm_extract=false", len(facts))
	}
}
