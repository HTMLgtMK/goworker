package sandbox

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// ApprovalMode is a session-level approval preference, independent of sandbox Mode.
type ApprovalMode string

const (
	ApprovalModeManual      ApprovalMode = "manual"
	ApprovalModeAcceptEdits ApprovalMode = "accept_edits"
	ApprovalModeAuto        ApprovalMode = "auto"
)

func (m ApprovalMode) valid() bool {
	switch m {
	case ApprovalModeManual, ApprovalModeAcceptEdits, ApprovalModeAuto:
		return true
	default:
		return false
	}
}

// EngineDecision describes what the security engine requires before execution.
type EngineDecision string

const (
	EngineAllow  EngineDecision = "allow"
	EngineDeny   EngineDecision = "deny"
	EngineAsk    EngineDecision = "ask"
	EngineReview EngineDecision = "review"
)

type ReviewVerdict string

const (
	ReviewVerdictAllow     ReviewVerdict = "allow"
	ReviewVerdictDeny      ReviewVerdict = "deny"
	ReviewVerdictUncertain ReviewVerdict = "uncertain"
)

// Request is one invocation presented to the session security engine.
// DeclaredMetadata is the registered provider's risk declaration; it cannot
// create host resource capabilities or scope grants.
type Request struct {
	SessionID        string
	RunID            string
	ToolCallID       string
	ToolName         string
	Command          string
	ParameterSummary string
	DeclaredMetadata map[string]string
	// DeclaredTool identifies a registered tool whose provider declares the risk.
	// The engine applies the session policy to that declaration; it does not
	// infer resource scope or grant resource capabilities from metadata.
	DeclaredTool      bool
	Targets           []ToolTarget
	TrustedCapability TrustedToolCapability
}

type TargetKind string

const (
	TargetFilePath   TargetKind = "file_path"
	TargetNetworkURL TargetKind = "network_url"
)

// FileOperation identifies a host-attested filesystem operation.
type FileOperation string

// HTTPMethod identifies a host-attested HTTP method.
type HTTPMethod string

const (
	FileOperationRead   FileOperation = "read"
	FileOperationCreate FileOperation = "create"
	FileOperationModify FileOperation = "modify"
	FileOperationDelete FileOperation = "delete"
	FileOperationMove   FileOperation = "move"
	FileOperationChmod  FileOperation = "chmod"

	HTTPMethodGET     HTTPMethod = "GET"
	HTTPMethodHEAD    HTTPMethod = "HEAD"
	HTTPMethodPOST    HTTPMethod = "POST"
	HTTPMethodPUT     HTTPMethod = "PUT"
	HTTPMethodPATCH   HTTPMethod = "PATCH"
	HTTPMethodDELETE  HTTPMethod = "DELETE"
	HTTPMethodOPTIONS HTTPMethod = "OPTIONS"
	HTTPMethodCONNECT HTTPMethod = "CONNECT"
	HTTPMethodTRACE   HTTPMethod = "TRACE"
)

// ToolTarget identifies the concrete resource and operation used by a host-adapted
// invocation. The host adapter must derive these fields from the same validated
// arguments passed to Execute and re-check them at the side-effect boundary to avoid
// substitution and TOCTOU. This decision package is not an OS sandbox.
type ToolTarget struct {
	Kind           TargetKind
	Value          string
	SecondaryValue string
	Operation      FileOperation
	Method         HTTPMethod
}

// TargetScope is a validated filesystem root or network origin. Its fields are
// private so callers can only construct scopes through the validating constructors.
type TargetScope struct {
	kind   TargetKind
	root   string
	scheme string
	host   string
	port   string
	public bool
	exact  bool
}

// ToolScope is an immutable set of resource bounds for a trusted tool capability.
type ToolScope struct {
	targets []TargetScope
}

// NewFilesystemPathScope constructs a scope rooted at an existing directory.
func NewFilesystemPathScope(root string) (TargetScope, error) {
	if strings.TrimSpace(root) == "" {
		return TargetScope{}, fmt.Errorf("sandbox: filesystem scope root is required")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return TargetScope{}, fmt.Errorf("sandbox: resolve filesystem scope root: %w", err)
	}
	canonical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return TargetScope{}, fmt.Errorf("sandbox: resolve filesystem scope root symlinks: %w", err)
	}
	info, err := os.Stat(canonical)
	if err != nil {
		return TargetScope{}, fmt.Errorf("sandbox: stat filesystem scope root: %w", err)
	}
	if !info.IsDir() {
		return TargetScope{}, fmt.Errorf("sandbox: filesystem scope root is not a directory")
	}
	return TargetScope{kind: TargetFilePath, root: filepath.Clean(canonical)}, nil
}

// NewFilesystemPathTargetScope constructs an exact target bound, including paths
// that do not exist yet. The host must repeat canonicalization at execution time.
func NewFilesystemPathTargetScope(target string) (TargetScope, error) {
	canonical, err := resolveTargetPath(target)
	if err != nil {
		return TargetScope{}, fmt.Errorf("sandbox: resolve filesystem target scope: %w", err)
	}
	return TargetScope{kind: TargetFilePath, root: canonical, exact: true}, nil
}

// NewNetworkOriginScope constructs a scope for one exact HTTP(S) origin.
func NewNetworkOriginScope(origin string) (TargetScope, error) {
	scheme, host, port, err := parseNetworkOrigin(origin, true)
	if err != nil {
		return TargetScope{}, fmt.Errorf("sandbox: invalid network scope origin: %w", err)
	}
	return TargetScope{kind: TargetNetworkURL, scheme: scheme, host: host, port: port}, nil
}

// NewToolScope combines resource scopes without retaining caller-owned slices.
func NewToolScope(scopes ...TargetScope) (ToolScope, error) {
	targets := make([]TargetScope, 0, len(scopes))
	seen := make(map[string]struct{}, len(scopes))
	for _, scope := range scopes {
		key, err := scope.key()
		if err != nil {
			return ToolScope{}, err
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		targets = append(targets, scope)
	}
	return ToolScope{targets: targets}, nil
}

func (s TargetScope) key() (string, error) {
	switch s.kind {
	case TargetFilePath:
		if s.root == "" || !filepath.IsAbs(s.root) {
			return "", fmt.Errorf("sandbox: invalid filesystem target scope")
		}
		return string(s.kind) + ":" + filepath.Clean(s.root) + ":" + fmt.Sprint(s.exact), nil
	case TargetNetworkURL:
		if s.scheme == "" || s.host == "" || s.port == "" {
			return "", fmt.Errorf("sandbox: invalid network target scope")
		}
		public := "private"
		if s.public {
			public = "public"
		}
		return strings.Join([]string{string(s.kind), s.scheme, s.host, s.port, public}, ":"), nil
	default:
		return "", fmt.Errorf("sandbox: invalid target scope kind %q", s.kind)
	}
}

func (s ToolScope) clone() ToolScope {
	return ToolScope{targets: append([]TargetScope(nil), s.targets...)}
}

func (s ToolScope) hasKind(kind TargetKind) bool {
	for _, target := range s.targets {
		if target.kind == kind {
			return true
		}
	}
	return false
}

// SessionResourceScope is one host-validated resource bound for a session grant.
// File and network operations are explicit; an empty operation list grants nothing.
type SessionResourceScope struct {
	Scope          TargetScope
	FileOperations []FileOperation
	NetworkMethods []HTTPMethod
}

// SessionAllowRule is a validated authorization scoped to exactly one session.
type SessionAllowRule struct {
	ID             string
	SessionID      string
	ToolIdentity   string
	CommandTokens  []string
	MaxRisk        RiskLevel
	Effects        Effects
	Scope          string
	ResourceScopes []SessionResourceScope
}

// TrustedToolCapability is created by a host-side registry/adapter, never by parsing
// client metadata. Its fields are private so declarations cannot be cast into trust.
type TrustedToolCapability struct {
	identity       string
	scope          ToolScope
	risk           RiskLevel
	effects        Effects
	fileOperations []FileOperation
	networkMethods []HTTPMethod
	forceHuman     bool
	hardDeny       bool
}

// TrustedCapabilityOption adjusts a host-created trusted capability.
type TrustedCapabilityOption func(*TrustedToolCapability)

// WithTrustedHardDeny marks a host-registered tool capability as explicitly denied.
func WithTrustedHardDeny() TrustedCapabilityOption {
	return func(capability *TrustedToolCapability) {
		capability.hardDeny = true
	}
}

// NewTrustedToolCapability creates a trusted capability from host-owned registry data.
// Callers must not pass client-supplied metadata as the source of these values.
func NewTrustedToolCapability(identity string, scope ToolScope, risk RiskLevel, effects Effects, forceHuman bool, options ...TrustedCapabilityOption) (TrustedToolCapability, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return TrustedToolCapability{}, fmt.Errorf("sandbox: trusted tool identity is required")
	}
	if !validRiskLevel(risk) {
		return TrustedToolCapability{}, fmt.Errorf("sandbox: invalid trusted tool risk level %d", risk)
	}
	if !validEffects(effects) {
		return TrustedToolCapability{}, fmt.Errorf("sandbox: invalid trusted tool effects %d", effects)
	}
	if err := validateCapabilityScope(scope, effects); err != nil {
		return TrustedToolCapability{}, err
	}
	capability := TrustedToolCapability{
		identity:   identity,
		scope:      scope.clone(),
		risk:       risk,
		effects:    effects,
		forceHuman: forceHuman,
	}
	for _, option := range options {
		if option != nil {
			option(&capability)
		}
	}
	if err := validateCapabilityOperations(capability); err != nil {
		return TrustedToolCapability{}, err
	}
	return capability, nil
}

func NewTrustedReadOnlyToolCapability(identity string, scope ToolScope, risk RiskLevel, effects Effects) (TrustedToolCapability, error) {
	const readOnlyEffects = Effects(EffectFileRead | EffectNetwork)
	if effects&^readOnlyEffects != 0 {
		return TrustedToolCapability{}, fmt.Errorf("sandbox: read-only capability has write-capable effects")
	}
	if risk > RiskLow {
		return TrustedToolCapability{}, fmt.Errorf("sandbox: read-only capability risk must be benign or low")
	}
	return NewTrustedToolCapability(identity, scope, risk, effects, false)
}

func (c TrustedToolCapability) Identity() string { return c.identity }
func (c TrustedToolCapability) Scope() ToolScope { return c.scope.clone() }

// PolicySnapshot is an immutable view of session and legacy policy for one run.
type PolicySnapshot struct {
	sessionID    string
	approvalMode ApprovalMode
	config       Config
	rules        []SessionAllowRule
}

// NewPolicySnapshot validates and detaches mutable policy data for a run.
func NewPolicySnapshot(sessionID string, approvalMode ApprovalMode, config *Config, rules []SessionAllowRule) (PolicySnapshot, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return PolicySnapshot{}, fmt.Errorf("sandbox: session ID is required")
	}
	if !approvalMode.valid() {
		return PolicySnapshot{}, fmt.Errorf("sandbox: invalid approval mode %q", approvalMode)
	}

	compiled := cloneConfig(config)
	if compiled.Mode == "" {
		compiled.Mode = ModeNormal
	}
	if !validMode(compiled.Mode) {
		return PolicySnapshot{}, fmt.Errorf("sandbox: invalid legacy sandbox mode %q", compiled.Mode)
	}
	if compiled.Mode == ModeReadOnly {
		compiled.ReadOnly = true
	}
	if compiled.ReviewerRisk == nil {
		compiled.ReviewerRisk = &ReviewerRiskRange{Min: RiskMedium, Max: RiskMedium}
	}
	if !validRiskLevel(compiled.ReviewerRisk.Min) || compiled.ReviewerRisk.Min > RiskCritical {
		return PolicySnapshot{}, fmt.Errorf("sandbox: reviewer_min_risk must be benign through critical")
	}
	if !validRiskLevel(compiled.ReviewerRisk.Max) || compiled.ReviewerRisk.Max > RiskCritical {
		return PolicySnapshot{}, fmt.Errorf("sandbox: reviewer_max_risk must be benign through critical")
	}
	if compiled.ReviewerRisk.Min > compiled.ReviewerRisk.Max {
		return PolicySnapshot{}, fmt.Errorf("sandbox: reviewer_min_risk must not exceed reviewer_max_risk")
	}
	if len(compiled.DeniedPatterns) == 0 {
		compiled.builtinDenies = true
	}
	if len(compiled.RiskyPatterns) == 0 {
		compiled.RiskyPatterns = MustCompile(DefaultRiskyPatterns)
	}

	copiedRules := cloneSessionRules(rules)
	for i, rule := range copiedRules {
		if err := validateSessionRule(sessionID, rule); err != nil {
			return PolicySnapshot{}, fmt.Errorf("sandbox: invalid session rule %d: %w", i, err)
		}
	}

	return PolicySnapshot{
		sessionID:    sessionID,
		approvalMode: approvalMode,
		config:       compiled,
		rules:        copiedRules,
	}, nil
}

func (s PolicySnapshot) SessionID() string          { return s.sessionID }
func (s PolicySnapshot) ApprovalMode() ApprovalMode { return s.approvalMode }

// SandboxConfig returns a detached copy; callers cannot mutate the snapshot through it.
func (s PolicySnapshot) SandboxConfig() *Config {
	copy := cloneConfig(&s.config)
	return &copy
}

// SessionRules returns detached rules, including detached command token slices.
func (s PolicySnapshot) SessionRules() []SessionAllowRule {
	return cloneSessionRules(s.rules)
}

func (s PolicySnapshot) validate() error {
	if strings.TrimSpace(s.sessionID) == "" {
		return fmt.Errorf("sandbox: policy snapshot has no session ID")
	}
	if !s.approvalMode.valid() {
		return fmt.Errorf("sandbox: policy snapshot has invalid approval mode %q", s.approvalMode)
	}
	if !validMode(s.config.Mode) {
		return fmt.Errorf("sandbox: policy snapshot has invalid legacy sandbox mode %q", s.config.Mode)
	}
	for i, rule := range s.rules {
		if err := validateSessionRule(s.sessionID, rule); err != nil {
			return fmt.Errorf("sandbox: policy snapshot has invalid session rule %d: %w", i, err)
		}
	}
	return nil
}

// Validate checks request identity and separates trusted capabilities from declared tools.
func (r Request) Validate(snapshot PolicySnapshot) error {
	if err := snapshot.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(r.SessionID) == "" || strings.TrimSpace(r.RunID) == "" ||
		strings.TrimSpace(r.ToolCallID) == "" || strings.TrimSpace(r.ToolName) == "" {
		return fmt.Errorf("sandbox: request session, run, tool call, and tool identity are required")
	}
	if r.SessionID != snapshot.sessionID {
		return fmt.Errorf("sandbox: request session does not match policy snapshot")
	}
	if r.ToolName == "bash" {
		if r.DeclaredTool {
			return fmt.Errorf("sandbox: bash cannot be a declared external tool")
		}
		if strings.TrimSpace(r.Command) == "" {
			return fmt.Errorf("sandbox: command request is empty")
		}
		return nil
	}
	if r.DeclaredTool {
		if r.TrustedCapability.identity != "" || len(r.Targets) != 0 || strings.TrimSpace(r.ParameterSummary) == "" {
			return fmt.Errorf("sandbox: invalid declared tool review request")
		}
		return nil
	}
	capability := r.TrustedCapability
	if capability.identity == "" || capability.identity != r.ToolName {
		return fmt.Errorf("sandbox: external tool lacks a matching host-trusted capability")
	}
	if !validRiskLevel(capability.risk) {
		return fmt.Errorf("sandbox: external tool capability has invalid risk level")
	}
	if !validEffects(capability.effects) {
		return fmt.Errorf("sandbox: external tool capability has invalid effects")
	}
	return validateToolTargets(r.Targets, capability)
}

func cloneConfig(config *Config) Config {
	if config == nil {
		return Config{Mode: ModeNormal}
	}
	copy := *config
	if config.ReviewerRisk != nil {
		risk := *config.ReviewerRisk
		copy.ReviewerRisk = &risk
	}
	copy.DeniedPatterns = append([]*regexp.Regexp(nil), config.DeniedPatterns...)
	copy.RiskyPatterns = append([]*regexp.Regexp(nil), config.RiskyPatterns...)
	copy.PatternDescs = cloneStringMap(config.PatternDescs)
	copy.SafeCommands = cloneBoolMap(config.SafeCommands)
	copy.AllowRules = cloneAllowRules(config.AllowRules)
	copy.ToolAllowRules = append([]ToolAllowRule(nil), config.ToolAllowRules...)
	return copy
}

func cloneStringMap(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	copy := make(map[string]string, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func cloneBoolMap(source map[string]bool) map[string]bool {
	if source == nil {
		return nil
	}
	copy := make(map[string]bool, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func cloneAllowRules(source []AllowRule) []AllowRule {
	if source == nil {
		return nil
	}
	copy := make([]AllowRule, len(source))
	for i, rule := range source {
		copy[i] = rule
		copy[i].MatchTokens = append([]string(nil), rule.MatchTokens...)
	}
	return copy
}

func cloneSessionRules(source []SessionAllowRule) []SessionAllowRule {
	if source == nil {
		return nil
	}
	copy := make([]SessionAllowRule, len(source))
	for i, rule := range source {
		copy[i] = rule
		copy[i].CommandTokens = append([]string(nil), rule.CommandTokens...)
		copy[i].ResourceScopes = append([]SessionResourceScope(nil), rule.ResourceScopes...)
		for j := range copy[i].ResourceScopes {
			copy[i].ResourceScopes[j].FileOperations = append([]FileOperation(nil), rule.ResourceScopes[j].FileOperations...)
			copy[i].ResourceScopes[j].NetworkMethods = append([]HTTPMethod(nil), rule.ResourceScopes[j].NetworkMethods...)
		}
	}
	return copy
}

func validateSessionRule(sessionID string, rule SessionAllowRule) error {
	if strings.TrimSpace(rule.ID) == "" || rule.SessionID != sessionID {
		return fmt.Errorf("rule ID and matching session ID are required")
	}
	if strings.TrimSpace(rule.ToolIdentity) == "" && len(rule.CommandTokens) == 0 {
		return fmt.Errorf("tool identity or command scope is required")
	}
	if len(rule.ResourceScopes) > 0 && strings.TrimSpace(rule.ToolIdentity) == "" {
		return fmt.Errorf("typed resource grants require a tool identity")
	}
	for _, token := range rule.CommandTokens {
		if strings.TrimSpace(token) == "" {
			return fmt.Errorf("command scope contains an empty token")
		}
	}
	if !validRiskLevel(rule.MaxRisk) {
		return fmt.Errorf("invalid maximum risk level %d", rule.MaxRisk)
	}
	if !validEffects(rule.Effects) {
		return fmt.Errorf("invalid effects %d", rule.Effects)
	}
	for _, scope := range rule.ResourceScopes {
		if err := validateSessionResourceScope(scope); err != nil {
			return err
		}
		if !sessionResourceEffectsMatch(rule.Effects, scope) {
			return fmt.Errorf("session resource effects do not cover granted operations")
		}
	}
	return nil
}

func validRiskLevel(level RiskLevel) bool {
	return level >= RiskBenign && level <= RiskReserved
}

func validEffects(effects Effects) bool {
	const knownEffects = Effects(EffectFileRead | EffectFileWrite | EffectNetwork | EffectPrivileged | EffectDestructive | EffectSecretAccess | EffectProcessSpawn | EffectCodeExecution)
	return effects&^knownEffects == 0
}

type targetScopeError struct {
	code string
	err  error
}

func (e *targetScopeError) Error() string { return e.err.Error() }
func (e *targetScopeError) Unwrap() error { return e.err }

func newTargetScopeError(code, message string) error {
	return &targetScopeError{code: code, err: fmt.Errorf("sandbox: %s", message)}
}

func wrapTargetScopeError(code, message string, err error) error {
	return &targetScopeError{code: code, err: fmt.Errorf("sandbox: %s: %w", message, err)}
}

func validateCapabilityScope(scope ToolScope, effects Effects) error {
	for _, targetScope := range scope.targets {
		if _, err := targetScope.key(); err != nil {
			return err
		}
	}
	if requiresFilesystemTarget(effects) && !scope.hasKind(TargetFilePath) {
		return fmt.Errorf("sandbox: filesystem effects require a filesystem path scope")
	}
	if effects.Has(EffectNetwork) && !scope.hasKind(TargetNetworkURL) {
		return fmt.Errorf("sandbox: network effects require a network origin scope")
	}
	return nil
}

func validateToolTargets(targets []ToolTarget, capability TrustedToolCapability) error {
	requiredFile := requiresFilesystemTarget(capability.effects)
	requiredNetwork := capability.effects.Has(EffectNetwork)
	if (requiredFile || requiredNetwork) && len(targets) == 0 {
		return newTargetScopeError("target_required", "resource effects require a concrete target")
	}
	seenFile, seenNetwork := false, false
	for _, target := range targets {
		var matched bool
		switch target.Kind {
		case TargetFilePath:
			if !requiredFile {
				return newTargetScopeError("target_out_of_scope", "unexpected filesystem target")
			}
			canonical, err := resolveTargetPath(target.Value)
			if err != nil {
				return wrapTargetScopeError("target_invalid", "invalid filesystem target", err)
			}
			for _, scope := range capability.scope.targets {
				if scope.kind == TargetFilePath && scopeContainsFilesystemTarget(scope, canonical) {
					matched = true
					break
				}
			}
			if target.SecondaryValue != "" {
				secondary, err := resolveTargetPath(target.SecondaryValue)
				if err != nil {
					return wrapTargetScopeError("target_invalid", "invalid secondary filesystem target", err)
				}
				secondaryMatched := false
				for _, scope := range capability.scope.targets {
					if scope.kind == TargetFilePath && scopeContainsFilesystemTarget(scope, secondary) {
						secondaryMatched = true
						break
					}
				}
				if !secondaryMatched {
					return newTargetScopeError("target_out_of_scope", "secondary target is outside trusted tool scope")
				}
			}
			seenFile = true
		case TargetNetworkURL:
			scheme, host, port, err := parseNetworkOrigin(target.Value, false)
			if err != nil {
				return wrapTargetScopeError("target_invalid", "invalid network target", err)
			}
			if !requiredNetwork {
				return newTargetScopeError("target_out_of_scope", "unexpected network target")
			}
			for _, scope := range capability.scope.targets {
				if scope.kind == TargetNetworkURL && scope.scheme == scheme && scope.host == host && scope.port == port {
					matched = true
					break
				}
			}
			seenNetwork = true
		default:
			return newTargetScopeError("target_invalid", fmt.Sprintf("unsupported target kind %q", target.Kind))
		}
		if !matched {
			return newTargetScopeError("target_out_of_scope", "target is outside trusted tool scope")
		}
	}
	if requiredFile && !seenFile {
		return newTargetScopeError("target_required", "filesystem effects require a filesystem target")
	}
	if requiredNetwork && !seenNetwork {
		return newTargetScopeError("target_required", "network effects require a network target")
	}
	return nil
}

func requiresFilesystemTarget(effects Effects) bool {
	return effects.Has(EffectFileRead) || effects.Has(EffectFileWrite) || effects.Has(EffectDestructive)
}

func resolveTargetPath(target string) (string, error) {
	if target == "" || strings.TrimSpace(target) != target || !filepath.IsAbs(target) {
		return "", fmt.Errorf("target must be an absolute path")
	}
	for _, component := range strings.Split(target, string(filepath.Separator)) {
		if component == ".." {
			return "", fmt.Errorf("target path cannot contain parent traversal")
		}
	}
	current := filepath.Clean(target)
	var suffix []string
	for {
		_, err := os.Lstat(current)
		if err == nil {
			resolved, err := filepath.EvalSymlinks(current)
			if err != nil {
				return "", fmt.Errorf("resolve target symlinks: %w", err)
			}
			resolvedInfo, err := os.Stat(resolved)
			if err != nil {
				return "", fmt.Errorf("stat resolved target: %w", err)
			}
			if len(suffix) > 0 && !resolvedInfo.IsDir() {
				return "", fmt.Errorf("existing target ancestor is not a directory")
			}
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("inspect target path: %w", err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("target has no existing ancestor")
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}

func pathWithin(root, target string) bool {
	relative, err := filepath.Rel(root, target)
	if err != nil || filepath.IsAbs(relative) {
		return false
	}
	return relative == "." || (relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}

func parseNetworkOrigin(raw string, scope bool) (string, string, string, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", "", "", err
	}
	scheme := strings.ToLower(parsed.Scheme)
	if (scheme != "http" && scheme != "https") || parsed.Opaque != "" || parsed.User != nil || parsed.Host == "" || strings.Contains(raw, "#") {
		return "", "", "", fmt.Errorf("only absolute HTTP(S) URLs without userinfo or fragments are supported")
	}
	if scope && ((parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.ForceQuery) {
		return "", "", "", fmt.Errorf("network scope must be an origin without path or query")
	}
	host := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if !validNetworkHost(host) {
		return "", "", "", fmt.Errorf("invalid network host")
	}
	port := parsed.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	} else {
		value, err := strconv.Atoi(port)
		if err != nil || value < 1 || value > 65535 {
			return "", "", "", fmt.Errorf("invalid network port")
		}
		port = strconv.Itoa(value)
	}
	return scheme, host, port, nil
}

func validNetworkHost(host string) bool {
	if host == "" || strings.Contains(host, "%") {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, char := range label {
			if !(char >= 'a' && char <= 'z') && !(char >= '0' && char <= '9') && char != '-' {
				return false
			}
		}
	}
	return true
}

func validMode(mode Mode) bool {
	switch mode {
	case ModeNormal, ModeAuto, ModeStrict, ModeReadOnly, ModeOff:
		return true
	default:
		return false
	}
}
