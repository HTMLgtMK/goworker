package service

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	runtimeconfig "github.com/tinguo/goworker/ai-runtime/config"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/ai-sandbox"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func (p *AgentPlugin) PreviewLegacyRules(sessionID, clientID string) ([]xgwprotocol.XLegacyRuleCandidate, error) {
	if p.control == nil {
		return nil, fmt.Errorf("agent: session security control unavailable")
	}
	var candidates []xgwprotocol.XLegacyRuleCandidate
	err := p.control.WithSecurityState(sessionID, clientID, func(session.SecurityState) error {
		candidates = previewLegacyRules(p.configSnapshot())
		return nil
	})
	if err != nil {
		return nil, err
	}
	return candidates, nil
}

func previewLegacyRules(cfg *runtimeconfig.Config) []xgwprotocol.XLegacyRuleCandidate {
	if cfg == nil {
		return []xgwprotocol.XLegacyRuleCandidate{}
	}
	candidates := make([]xgwprotocol.XLegacyRuleCandidate, 0, len(cfg.Sandbox.AllowRules)+len(cfg.Sandbox.ToolAllowRules))
	seen := make(map[string]struct{}, cap(candidates))
	for _, rule := range cfg.Sandbox.AllowRules {
		candidate := previewLegacyCommandRule(rule)
		if _, duplicate := seen[candidate.ID]; duplicate {
			continue
		}
		seen[candidate.ID] = struct{}{}
		candidates = append(candidates, candidate)
	}
	for _, rule := range cfg.Sandbox.ToolAllowRules {
		candidate := previewLegacyToolRule(rule)
		if _, duplicate := seen[candidate.ID]; duplicate {
			continue
		}
		seen[candidate.ID] = struct{}{}
		candidates = append(candidates, candidate)
	}
	return candidates
}

func previewLegacyCommandRule(rule sandbox.AllowRuleConfig) xgwprotocol.XLegacyRuleCandidate {
	tokens := strings.Fields(rule.Match)
	scope, _ := json.Marshal(struct {
		Kind  string `json:"kind"`
		Match string `json:"match"`
	}{Kind: "legacy_command_prefix", Match: rule.Match})
	candidate := xgwprotocol.XLegacyRuleCandidate{
		ID:            legacyRuleID(xgwprotocol.LegacyRuleSourceSandboxAllow, rule),
		Source:        xgwprotocol.LegacyRuleSourceSandboxAllow,
		CommandPrefix: tokens,
		Scope:         scope,
		Risk:          rule.MaxRisk,
		Effects:       append([]string(nil), rule.Effects...),
		Importable:    false,
	}
	switch {
	case len(tokens) == 0:
		candidate.Reason = "legacy command scope is empty or malformed"
	case containsShellOperator(tokens):
		candidate.Reason = "complex shell command scope cannot be imported"
	case len(tokens) < 2:
		candidate.Reason = "legacy command prefix is too broad to import"
	default:
		candidate.Reason = "legacy command scope has no verified session-tool binding"
	}
	return candidate
}

func previewLegacyToolRule(rule sandbox.ToolAllowRuleConfig) xgwprotocol.XLegacyRuleCandidate {
	scope, _ := json.Marshal(struct {
		Kind string `json:"kind"`
		Key  string `json:"key"`
	}{Kind: "legacy_allow_always_key", Key: rule.Key})
	return xgwprotocol.XLegacyRuleCandidate{
		ID:         legacyRuleID(xgwprotocol.LegacyRuleSourceSandboxToolAllow, rule),
		Source:     xgwprotocol.LegacyRuleSourceSandboxToolAllow,
		Scope:      scope,
		Risk:       rule.MaxRisk,
		Importable: false,
		Reason:     "legacy allow-always key is client-declared and has no verified host tool binding",
	}
}

func legacyRuleID(source xgwprotocol.LegacyRuleSource, rule any) string {
	encoded, _ := json.Marshal(struct {
		Source xgwprotocol.LegacyRuleSource `json:"source"`
		Rule   any                          `json:"rule"`
	}{Source: source, Rule: rule})
	digest := sha256.Sum256(encoded)
	return "legacy_" + hex.EncodeToString(digest[:16])
}

func containsShellOperator(tokens []string) bool {
	if len(tokens) == 0 {
		return false
	}
	switch filepath.Base(tokens[0]) {
	case "sh", "bash", "dash", "zsh", "ksh", "fish", "csh", "tcsh", "cmd", "powershell", "pwsh":
		return true
	}
	for _, token := range tokens {
		if strings.ContainsAny(token, ";|&$><`(){}\n\r'\"") {
			return true
		}
	}
	return false
}
