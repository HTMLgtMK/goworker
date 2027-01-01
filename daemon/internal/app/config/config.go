// Package config loads goworker's YAML configuration and centralizes config paths.
// Runtime settings are defined in ai-runtime/config; sandbox settings are converted
// here to preserve compatibility with both legacy and structured risky_patterns entries.
package config

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/logger"
	"github.com/tinguo/goworker/ai-runtime/telemetry"
	"github.com/tinguo/goworker/ai-sandbox"
	"gopkg.in/yaml.v3"
)

// Config 是 goworker 的整体配置。
type Config struct {
	Telemetry telemetry.Config             `yaml:"telemetry,omitempty"`
	Frontend  FrontendConfig               `yaml:"frontend"`
	LLM       runtimeconfig.LLMConfig      `yaml:"llm"`
	Reviewer  runtimeconfig.ReviewerConfig `yaml:"reviewer,omitempty"`
	Memory    runtimeconfig.MemoryConfig   `yaml:"memory"`
	Sandbox   SandboxConfig                `yaml:"sandbox"`
	Session   runtimeconfig.SessionConfig  `yaml:"session"`
	MCP       runtimeconfig.MCPConfig      `yaml:"mcp"`
	Dispatch  runtimeconfig.DispatchConfig `yaml:"dispatch"`
	Workflow  WorkflowConfig               `yaml:"workflow,omitempty"`
	Log       logger.Config                `yaml:"log"`
}

// WorkflowConfig 控制 durable Workflow 引擎的 daemon 内置形态。
// 显式 app.WithWorkflowService 注入（mobile 进程内装配）不受此开关影响。
type WorkflowConfig struct {
	Enabled  bool   `yaml:"enabled"`            // false = 不启动 workflow service（默认关闭）
	Socket   string `yaml:"socket,omitempty"`   // HTTP API Unix socket；空 = <DefaultDir>/dispatch/api.sock
	Database string `yaml:"database,omitempty"` // SQLite 存储文件；空 = <DefaultDir>/workflow/workflow.db
}

type FrontendConfig struct {
	Stdin StdinConfig       `yaml:"stdin"`
	ACP   ACPFrontendConfig `yaml:"acp"`
	Web   WebFrontendConfig `yaml:"web"`
}

type StdinConfig struct {
	Theme string `yaml:"theme"` // "default" 或主题 JSON 文件路径
}

// ACPFrontendConfig 是 daemon 主会话 ACP service 的解析层配置。
type ACPFrontendConfig struct {
	Enabled bool   `yaml:"enabled"`          // false = 不启动 ACP service（默认 true）
	Socket  string `yaml:"socket,omitempty"` // 完整 Unix socket 路径；空 = app 按 DefaultDir 派生
}

// WebFrontendConfig 是 `goworker web`（Node web 网关托管）的解析层配置。
// 全部字段只是解析优先级的最低一档：flag > 同名 GOWORKER_WEB_* 环境变量 > 这里的值 > 内置默认。
type WebFrontendConfig struct {
	Entry     string `yaml:"entry,omitempty"`     // gateway.js/gateway.ts 路径；空 = 自动探测（apps/web-host 布局）
	Port      int    `yaml:"port,omitempty"`      // 空 = 5177
	Host      string `yaml:"host,omitempty"`      // 空 = 127.0.0.1
	Workspace string `yaml:"workspace,omitempty"` // GOWORKER_WEB_WORKSPACE；空 = 从 entry 派生（apps/web-host 布局命中时）
}

// ---- sandbox 解析层（保留双格式兼容，运行时转 ai-sandbox）----

// RiskPatternConfig 表示一个风险命令模式及其人类可读描述。
type RiskPatternConfig struct {
	Pattern string `yaml:"pattern"`
	Desc    string `yaml:"desc"`
}

// UnmarshalYAML 兼容两种格式：
//   - "rm\s+"           ← 纯字符串（旧格式）
//   - {pattern, desc}   ← struct 格式
func (r *RiskPatternConfig) UnmarshalYAML(value *yaml.Node) error {
	// 先试纯字符串
	var s string
	if err := value.Decode(&s); err == nil {
		r.Pattern = s
		return nil
	}
	// 再试 struct
	type raw RiskPatternConfig
	return value.Decode((*raw)(r))
}

type SandboxConfig struct {
	Mode            string                `yaml:"mode"`
	ReviewerMinRisk string                `yaml:"reviewer_min_risk,omitempty"`
	ReviewerMaxRisk string                `yaml:"reviewer_max_risk,omitempty"`
	AllowedWorkDir  string                `yaml:"allowed_work_dir"`      // 空 = 使用当前目录
	DeniedPatterns  []string              `yaml:"denied_patterns"`       // 空 = 使用 sandbox 默认
	RiskyPatterns   []RiskPatternConfig   `yaml:"risky_patterns"`        // 空 = 使用 sandbox 默认
	SafeCommands    []string              `yaml:"safe_commands"`         // 追加的只读安全命令名（直接放行）
	AllowRules      []AllowRuleConfig     `yaml:"allow_rules,omitempty"` // 用户预批准规则（normal 模式免确认）
	ToolAllowRules  []ToolAllowRuleConfig `yaml:"tool_allow_rules,omitempty"`
	AuditLog        bool                  `yaml:"audit_log,omitempty"` // 决策审计 jsonl 落盘（默认关）
}

// AllowRuleConfig 是一条用户预批准规则：命令 token 前缀 + 风险上限 + 允许副作用子集。
// Match 用 token 前缀匹配（非正则，避免配置注入），如 "git push" 命中 `git push --force origin`。
type AllowRuleConfig struct {
	Match   string   `yaml:"match"`             // 归一化主命令 token 前缀："git push"
	MaxRisk string   `yaml:"max_risk"`          // "benign".."reserved"，超过该等级的命令不放行
	Effects []string `yaml:"effects,omitempty"` // 允许的副作用子集，空 = 全部允许
	Desc    string   `yaml:"desc,omitempty"`    // 人类可读描述
}

// ToolAllowRuleConfig 是外部工具的用户持久化授权。
type ToolAllowRuleConfig struct {
	Key     string `yaml:"key"`
	MaxRisk string `yaml:"max_risk"`
	Desc    string `yaml:"desc,omitempty"`
}

func (s SandboxConfig) ToSandbox() sandbox.SandboxConfig {
	out := sandbox.SandboxConfig{
		Mode:            s.Mode,
		ReviewerMinRisk: s.ReviewerMinRisk,
		ReviewerMaxRisk: s.ReviewerMaxRisk,
		AllowedWorkDir:  s.AllowedWorkDir,
		DeniedPatterns:  s.DeniedPatterns,
		SafeCommands:    s.SafeCommands,
		AuditLog:        s.AuditLog,
	}
	for _, r := range s.RiskyPatterns {
		out.RiskyPatterns = append(out.RiskyPatterns, sandbox.RiskPatternConfig{Pattern: r.Pattern, Desc: r.Desc})
	}
	for _, a := range s.AllowRules {
		out.AllowRules = append(out.AllowRules, sandbox.AllowRuleConfig{Match: a.Match, MaxRisk: a.MaxRisk, Effects: a.Effects, Desc: a.Desc})
	}
	for _, a := range s.ToolAllowRules {
		out.ToolAllowRules = append(out.ToolAllowRules, sandbox.ToolAllowRuleConfig{Key: a.Key, MaxRisk: a.MaxRisk, Desc: a.Desc})
	}
	return out
}

// fromSandbox 把 ai-sandbox 的 DTO 转回解析层。
func fromSandbox(s sandbox.SandboxConfig) SandboxConfig {
	out := SandboxConfig{
		Mode:            s.Mode,
		ReviewerMinRisk: s.ReviewerMinRisk,
		ReviewerMaxRisk: s.ReviewerMaxRisk,
		AllowedWorkDir:  s.AllowedWorkDir,
		DeniedPatterns:  s.DeniedPatterns,
		SafeCommands:    s.SafeCommands,
		AuditLog:        s.AuditLog,
	}
	for _, r := range s.RiskyPatterns {
		out.RiskyPatterns = append(out.RiskyPatterns, RiskPatternConfig{Pattern: r.Pattern, Desc: r.Desc})
	}
	for _, a := range s.AllowRules {
		out.AllowRules = append(out.AllowRules, AllowRuleConfig{Match: a.Match, MaxRisk: a.MaxRisk, Effects: a.Effects, Desc: a.Desc})
	}
	for _, a := range s.ToolAllowRules {
		out.ToolAllowRules = append(out.ToolAllowRules, ToolAllowRuleConfig{Key: a.Key, MaxRisk: a.MaxRisk, Desc: a.Desc})
	}
	return out
}

// ---- 双视图同步 ----

// ToRuntime 复制出 ai-runtime 的聚合配置，供插件消费。
func (c *Config) ToRuntime() *runtimeconfig.Config {
	return &runtimeconfig.Config{
		LLM:      c.LLM.Clone(),
		Reviewer: c.Reviewer.Clone(),
		Memory:   c.Memory,
		Sandbox:  c.Sandbox.ToSandbox(),
		Session:  c.Session,
		MCP:      c.MCP,
		Dispatch: c.Dispatch,
	}
}

// ApplyRuntime 把插件持有的 ai-runtime 配置回写到解析层（SaveConfig 双向同步）。
func (c *Config) ApplyRuntime(r *runtimeconfig.Config) {
	c.LLM = r.LLM.Clone()
	c.Reviewer = r.Reviewer.Clone()
	c.Memory = r.Memory
	c.Session = r.Session
	c.MCP = r.MCP
	c.Dispatch = r.Dispatch
	c.Sandbox = fromSandbox(r.Sandbox)
}

// ---- 默认值 ----

// Default 返回带默认值的 Config。
func Default() *Config {
	logCfg := logger.Default()
	logCfg.File = defaultLogPath()
	mem := runtimeconfig.DefaultMemory()
	mem.Dir = filepath.Join(DefaultDir(), "memory")
	return &Config{
		Frontend: FrontendConfig{
			Stdin: StdinConfig{Theme: "default"},
			// daemon 主会话 ACP service 默认开启；socket 路径留空，由 app 按 DefaultDir 派生
			ACP: ACPFrontendConfig{Enabled: true},
			// web 网关默认值在此定底：entry/workspace 留空走自动探测与派生
			Web: WebFrontendConfig{Port: 5177, Host: "127.0.0.1"},
		},
		LLM:    runtimeconfig.DefaultLLM(),
		Memory: mem,
		Sandbox: SandboxConfig{
			Mode:            "normal",
			ReviewerMinRisk: "medium",
			ReviewerMaxRisk: "medium",
		},
		Session: runtimeconfig.SessionConfig{
			Dir:     filepath.Join(DefaultDir(), "sessions"),
			Enabled: true,
		},
		Log: logCfg,
	}
}

// defaultLogPath 返回默认日志文件路径。
// 放 <tmp>/goworker/<uid>/ 下，按 uid 隔离避免多用户互相污染日志。
func defaultLogPath() string {
	base := filepath.Join(os.TempDir(), "goworker")
	if uid := os.Getuid(); uid >= 0 {
		base = filepath.Join(base, strconv.Itoa(uid))
	}
	return filepath.Join(base, "goworker.log")
}

// DefaultDir 返回配置目录。
// 优先 GOWORKER_CONFIG_DIR，否则 ~/.config/goworker。
// skill、日志等衍生路径都基于它，避免各包各自算路径。
func DefaultDir() string {
	if d := os.Getenv("GOWORKER_CONFIG_DIR"); d != "" {
		return d
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "."
	}
	return filepath.Join(home, ".config", "goworker")
}

// DefaultPath 返回默认的配置文件路径。
func DefaultPath() string {
	return filepath.Join(DefaultDir(), "config.yaml")
}

// Display returns YAML configuration text with API keys and endpoint path credentials redacted.
func (c *Config) Display() string {
	cfg := *c
	cfg.LLM = c.LLM.Clone()
	for name, provider := range cfg.LLM.Providers {
		if provider.APIKey != "" {
			provider.APIKey = "***"
		}
		provider.Endpoint = RedactEndpoint(provider.Endpoint)
		cfg.LLM.Providers[name] = provider
	}
	cfg.Reviewer = c.Reviewer.Clone()
	if cfg.Reviewer.Provider.APIKey != "" {
		cfg.Reviewer.Provider.APIKey = "***"
	}
	cfg.Reviewer.Provider.Endpoint = RedactEndpoint(cfg.Reviewer.Provider.Endpoint)
	if cfg.Telemetry.Endpoint != "" {
		cfg.Telemetry.Endpoint = RedactEndpoint(cfg.Telemetry.Endpoint)
	}
	data, _ := yaml.Marshal(cfg)
	return string(data)
}

// RedactEndpoint removes URL credentials and masks every non-root path. Endpoint
// path segments are opaque: reverse proxies commonly put bearer tokens there.
func RedactEndpoint(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "[redacted]"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.RawFragment = ""
	if parsed.Path != "" && parsed.Path != "/" {
		parsed.Path = "/[redacted]"
		parsed.RawPath = ""
	}
	return parsed.String()
}

// SetField 按点分 key 设置配置项（如 "llm.endpoint"、"sandbox.mode"）。
func (c *Config) SetField(key, value string) error {
	if strings.HasPrefix(key, "llm.") {
		return c.setLLMField(strings.TrimPrefix(key, "llm."), value)
	}

	switch key {
	case "frontend.stdin.theme":
		c.Frontend.Stdin.Theme = value
	case "frontend.web.entry":
		c.Frontend.Web.Entry = value
	case "frontend.web.port":
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 || n > 65535 {
			return fmt.Errorf("无效 frontend.web.port: %s（应为 1-65535）", value)
		}
		c.Frontend.Web.Port = n
	case "frontend.web.host":
		c.Frontend.Web.Host = value
	case "frontend.web.workspace":
		c.Frontend.Web.Workspace = value
	case "sandbox.mode":
		c.Sandbox.Mode = value
	case "sandbox.allowed_work_dir":
		c.Sandbox.AllowedWorkDir = value
	case "log.level":
		if !logger.ValidLevel(value) {
			return fmt.Errorf("无效日志等级: %s（可用: debug/info/warn/error）", value)
		}
		c.Log.Level = value
	case "log.file":
		c.Log.File = value
	case "log.max_size_mb":
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			return fmt.Errorf("无效 max_size_mb: %s", value)
		}
		c.Log.MaxSizeMB = n
	case "log.max_age_days":
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			return fmt.Errorf("无效 max_age_days: %s", value)
		}
		c.Log.MaxAgeDays = n
	case "memory.dir":
		c.Memory.Dir = value
	case "memory.enabled":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("无效 memory.enabled: %s（应为 true/false）", value)
		}
		c.Memory.Enabled = b
	case "memory.task_keep":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return fmt.Errorf("无效 task_keep: %s（应为非负整数，0=不裁剪）", value)
		}
		c.Memory.TaskKeep = n
	case "memory.task_inject_n":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return fmt.Errorf("无效 task_inject_n: %s（应为非负整数）", value)
		}
		c.Memory.TaskInjectN = n
	case "memory.ltm_inject_top_k":
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 {
			return fmt.Errorf("无效 ltm_inject_top_k: %s（应为非负整数）", value)
		}
		c.Memory.LtmInjectTopK = n
	case "memory.ltm_extract":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("无效 memory.ltm_extract: %s（应为 true/false）", value)
		}
		c.Memory.LtmExtract = b
	case "memory.inject_budget_ratio":
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(f) || f <= 0 || f > 1 {
			return fmt.Errorf("无效 inject_budget_ratio: %s（应为 0-1 的比例，如 0.15）", value)
		}
		c.Memory.InjectBudgetRatio = f
	case "session.default_approval_mode":
		candidate := c.Session
		candidate.DefaultApprovalMode = value
		if err := candidate.ValidateDefaultApprovalMode(); err != nil {
			return err
		}
		c.Session = candidate
	case "session.dir":
		c.Session.Dir = value
	case "session.enabled":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("无效 session.enabled: %s（应为 true/false）", value)
		}
		c.Session.Enabled = b
	default:
		valid := "frontend.stdin.theme, frontend.web.{entry,port,host,workspace}, llm.current.{provider,model}, llm.providers.<name>.{type,endpoint,api_key,auth_type}, llm.providers.<name>.models.<model>.{display_name,context_window,max_tokens,thinking.request_mode,thinking.effort}, llm.compress_at, llm.compact_keep, llm.max_iterations, llm.thinking.show, sandbox.mode, sandbox.allowed_work_dir, log.level, log.file, log.max_size_mb, log.max_age_days, memory.dir, memory.enabled, memory.task_keep, memory.task_inject_n, memory.ltm_inject_top_k, memory.ltm_extract, session.dir, session.enabled, session.default_approval_mode, memory.inject_budget_ratio"
		return fmt.Errorf("未知配置项: %s（可用: %s）", key, valid)
	}
	return nil
}

func (c *Config) setLLMField(key, value string) error {
	if key == "current.provider" {
		candidate := c.LLM.Clone()
		provider, ok := candidate.Providers[value]
		if !ok || len(provider.Models) == 0 {
			return fmt.Errorf("provider %q 不存在或没有可用模型", value)
		}
		modelID := candidate.Current.Model
		if _, ok := provider.Models[modelID]; !ok {
			modelIDs := make([]string, 0, len(provider.Models))
			for id := range provider.Models {
				modelIDs = append(modelIDs, id)
			}
			sort.Strings(modelIDs)
			modelID = modelIDs[0]
		}
		candidate.Current = runtimeconfig.CurrentConfig{Provider: value, Model: modelID}
		if err := candidate.Validate(); err != nil {
			return err
		}
		c.LLM = candidate
		return nil
	}
	if key == "current.model" {
		candidate := c.LLM.Clone()
		candidate.Current.Model = value
		if err := candidate.Validate(); err != nil {
			return err
		}
		c.LLM = candidate
		return nil
	}
	if key == "compress_at" {
		parsed, err := runtimeconfig.ParseCompressAt(value)
		if err != nil {
			return err
		}
		c.LLM.CompressAt = parsed
		return nil
	}
	if key == "compact_keep" {
		parsed, err := runtimeconfig.ParseCompactKeep(value)
		if err != nil {
			return err
		}
		c.LLM.CompactKeep = parsed
		return nil
	}
	if key == "max_iterations" {
		parsed, err := runtimeconfig.ParseMaxIterations(value)
		if err != nil {
			return err
		}
		c.LLM.MaxIterations = parsed
		return nil
	}
	if key == "thinking.show" {
		parsed, err := runtimeconfig.ParseThinkingShow(value)
		if err != nil {
			return err
		}
		c.LLM.Thinking.Show = parsed
		return nil
	}

	parts := strings.Split(key, ".")
	if len(parts) < 3 || parts[0] != "providers" {
		return fmt.Errorf("未知 LLM 配置项: llm.%s", key)
	}
	provider, ok := c.LLM.Providers[parts[1]]
	if !ok {
		return fmt.Errorf("provider %q does not exist", parts[1])
	}
	field := strings.Join(parts[2:], ".")
	if strings.HasPrefix(field, "models.") {
		return c.setLLMModelField(parts[1], strings.TrimPrefix(field, "models."), value)
	}
	switch field {
	case "type":
		provider.Type = runtimeconfig.ProviderType(value)
	case "endpoint":
		provider.Endpoint = value
	case "api_key":
		provider.APIKey = value
	case "auth_type":
		provider.AuthType = runtimeconfig.AnthropicAuthType(value)
	default:
		return fmt.Errorf("未知 Provider 配置项: %s", field)
	}
	candidate := c.LLM.Clone()
	candidate.Providers[parts[1]] = provider
	if err := candidate.Validate(); err != nil {
		return err
	}
	c.LLM = candidate
	return nil
}

func (c *Config) setLLMModelField(providerName, path, value string) error {
	candidate := c.LLM.Clone()
	provider := candidate.Providers[providerName]
	var modelID, field string
	for _, suffix := range []string{"thinking.request_mode", "thinking.effort", "context_window", "max_tokens", "display_name"} {
		if strings.HasSuffix(path, "."+suffix) {
			modelID, field = strings.TrimSuffix(path, "."+suffix), suffix
			break
		}
	}
	model, ok := provider.Models[modelID]
	if !ok || field == "" {
		return fmt.Errorf("未知模型配置项: %s", path)
	}
	switch field {
	case "display_name":
		model.DisplayName = value
	case "context_window":
		parsed, err := runtimeconfig.ParseContextWindow(value)
		if err != nil {
			return err
		}
		model.ContextWindow = parsed
	case "max_tokens":
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return fmt.Errorf("无效 max_tokens: %s", value)
		}
		model.MaxTokens = parsed
	case "thinking.request_mode":
		parsed, err := runtimeconfig.ParseThinkingRequestMode(value)
		if err != nil {
			return err
		}
		model.Thinking.RequestMode = parsed
	case "thinking.effort":
		parsed, err := runtimeconfig.ParseThinkingEffort(value)
		if err != nil {
			return err
		}
		model.Thinking.Effort = parsed
	}
	provider.Models[modelID] = model
	candidate.Providers[providerName] = provider
	if err := candidate.Validate(); err != nil {
		return err
	}
	c.LLM = candidate
	return nil
}

func validateMemoryHTTPTokenFile(memoryConfig runtimeconfig.MemoryConfig) error {
	httpConfig := memoryConfig.Service.HTTP
	if !httpConfig.Enabled {
		return nil
	}
	tokenPath := strings.TrimSpace(httpConfig.TokenFile)
	tokenFile, err := os.OpenFile(tokenPath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("memory HTTP token file is unavailable: %w", err)
	}
	defer tokenFile.Close()

	info, err := tokenFile.Stat()
	if err != nil {
		return fmt.Errorf("memory HTTP token file cannot be inspected: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("memory HTTP token file must be a regular file")
	}
	mode := info.Mode().Perm()
	if mode&0o077 != 0 || mode&0o400 == 0 {
		return fmt.Errorf("memory HTTP token file must be owner-readable and private")
	}
	if info.Size() > 4097 {
		return fmt.Errorf("memory HTTP token file exceeds its size limit")
	}
	data, err := io.ReadAll(io.LimitReader(tokenFile, 4098))
	if err != nil {
		return fmt.Errorf("memory HTTP token file cannot be read: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if len(token) < 32 || len(token) > 4096 {
		return fmt.Errorf("memory HTTP token must contain between 32 and 4096 bytes")
	}
	for _, char := range token {
		if char < '!' || char > '~' {
			return fmt.Errorf("memory HTTP token must contain only visible ASCII characters")
		}
	}
	if !hasHighEntropyMemoryHTTPToken(token) {
		return fmt.Errorf("memory HTTP token has insufficient character diversity")
	}
	return nil
}

func hasHighEntropyMemoryHTTPToken(token string) bool {
	counts := make(map[byte]int)
	for i := range token {
		counts[token[i]]++
	}
	entropy := 0.0
	for _, count := range counts {
		probability := float64(count) / float64(len(token))
		entropy -= probability * math.Log2(probability)
	}
	if entropy < 3.5 {
		return false
	}
	for period := 1; period <= len(token)/2; period++ {
		if len(token)%period != 0 {
			continue
		}
		repeated := true
		for i := period; i < len(token); i++ {
			if token[i] != token[i%period] {
				repeated = false
				break
			}
		}
		if repeated {
			return false
		}
	}
	return true
}

// Load 读取 YAML 配置文件，返回合并默认值后的 Config。
// 文件不存在时返回默认配置；无效配置返回 nil，调用方必须停止启动而不是带着默认值瞎跑。
func Load(path string) *Config {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return Default()
	}
	if err != nil {
		slog.Error("config: read failed", "err", err)
		return nil
	}
	cfg := Default()
	var topLevel map[string]any
	if err := yaml.Unmarshal(data, &topLevel); err != nil {
		slog.Error("config: parse failed", "err", err)
		return nil
	}
	if sandboxValue, ok := topLevel["sandbox"]; ok {
		sandboxConfig, ok := sandboxValue.(map[string]any)
		if !ok {
			slog.Error("config: sandbox must be a mapping")
			return nil
		}
		if _, exists := sandboxConfig["auto_max_risk"]; exists {
			slog.Error("config: sandbox.auto_max_risk was removed; use reviewer_min_risk and reviewer_max_risk")
			return nil
		}
		for _, field := range []string{"reviewer_min_risk", "reviewer_max_risk"} {
			if raw, exists := sandboxConfig[field]; exists {
				value, ok := raw.(string)
				if !ok || value == "" {
					slog.Error("config: invalid reviewer risk threshold", "field", "sandbox."+field, "value", raw)
					return nil
				}
			}
		}
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		slog.Error("config: parse failed", "err", err)
		return nil
	}
	cfg.LLM = cfg.LLM.WithDefaults()
	cfg.Reviewer = cfg.Reviewer.WithDefaults()
	if cfg.Sandbox.ReviewerMinRisk == "" {
		cfg.Sandbox.ReviewerMinRisk = "medium"
	}
	if cfg.Sandbox.ReviewerMaxRisk == "" {
		cfg.Sandbox.ReviewerMaxRisk = "medium"
	}
	for field, value := range map[string]string{
		"sandbox.reviewer_min_risk": cfg.Sandbox.ReviewerMinRisk,
		"sandbox.reviewer_max_risk": cfg.Sandbox.ReviewerMaxRisk,
	} {
		if value == "" {
			continue
		}
		level, err := sandbox.ParseRiskLevel(value)
		if err != nil || level > sandbox.RiskCritical {
			slog.Error("config: invalid reviewer risk threshold", "field", field, "value", value)
			return nil
		}
	}
	minRisk, maxRisk := sandbox.RiskMedium, sandbox.RiskMedium
	if cfg.Sandbox.ReviewerMinRisk != "" {
		minRisk, _ = sandbox.ParseRiskLevel(cfg.Sandbox.ReviewerMinRisk)
	}
	if cfg.Sandbox.ReviewerMaxRisk != "" {
		maxRisk, _ = sandbox.ParseRiskLevel(cfg.Sandbox.ReviewerMaxRisk)
	}
	if minRisk > maxRisk {
		slog.Error("config: sandbox.reviewer_min_risk must not exceed reviewer_max_risk")
		return nil
	}
	if err := cfg.LLM.Validate(); err != nil {
		slog.Error("config: invalid LLM configuration", "err", err)
		return nil
	}
	if err := cfg.Reviewer.ValidateWithLLM(cfg.LLM); err != nil {
		slog.Error("config: invalid reviewer configuration", "err", err)
		return nil
	}
	if err := cfg.Session.ValidateDefaultApprovalMode(); err != nil {
		slog.Error("config: invalid session configuration", "err", err)
		return nil
	}
	if err := cfg.Dispatch.Validate(); err != nil {
		slog.Error("config: invalid dispatch configuration", "err", err)
		return nil
	}
	if err := cfg.Memory.ValidateWithLLM(cfg.LLM); err != nil {
		slog.Error("config: invalid memory configuration", "err", err)
		return nil
	}
	if err := validateMemoryHTTPTokenFile(cfg.Memory); err != nil {
		slog.Error("config: invalid memory HTTP token file", "err", err)
		return nil
	}
	return cfg
}

// Save 原子写入配置文件：先写临时文件再 rename，避免 crash 丢数据。
func Save(cfg *Config, path string) error {
	if err := cfg.Session.ValidateDefaultApprovalMode(); err != nil {
		return fmt.Errorf("config: invalid session configuration: %w", err)
	}
	if err := cfg.Reviewer.ValidateWithLLM(cfg.LLM); err != nil {
		return fmt.Errorf("config: invalid reviewer configuration: %w", err)
	}
	if err := cfg.Memory.ValidateWithLLM(cfg.LLM); err != nil {
		return fmt.Errorf("config: invalid memory configuration: %w", err)
	}
	if err := validateMemoryHTTPTokenFile(cfg.Memory); err != nil {
		return fmt.Errorf("config: invalid memory HTTP token file: %w", err)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	// 写入临时文件：CreateTemp 避免并发写互踩；0600 收窄权限（文件含 API key）
	tmp, err := os.CreateTemp(dir, ".config-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath) // rename 失败时不留垃圾文件
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// rename 在 POSIX 上是原子的
	return os.Rename(tmpPath, path)
}
