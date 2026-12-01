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

func (p *AgentPlugin) ImportLegacyRules(sessionID, clientID string, expectedRevision uint64, ruleIDs []string) (session.SecurityState, []xgwprotocol.XLegacyRuleImportResult, error) {
	if p.control == nil {
		return session.SecurityState{}, nil, fmt.Errorf("agent: session security control unavailable")
	}
	if len(ruleIDs) == 0 || len(ruleIDs) > 256 {
		return session.SecurityState{}, nil, fmt.Errorf("agent: legacy import requires between 1 and 256 rule IDs")
	}
	seen := make(map[string]struct{}, len(ruleIDs))
	for _, id := range ruleIDs {
		if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) || len(id) > 256 {
			return session.SecurityState{}, nil, fmt.Errorf("agent: invalid legacy rule ID")
		}
		if _, exists := seen[id]; exists {
			return session.SecurityState{}, nil, fmt.Errorf("agent: duplicate legacy rule ID %q", id)
		}
		seen[id] = struct{}{}
	}

	var state session.SecurityState
	imported := make([]xgwprotocol.XLegacyRuleImportResult, 0, len(ruleIDs))
	err := p.control.WithControl(sessionID, clientID, func() error {
		rt := p.RouteSession(sessionID)
		if rt == nil || rt.ID != sessionID {
			return fmt.Errorf("agent: session %q is unavailable", sessionID)
		}
		var err error
		state, err = rt.SecurityState()
		if err != nil {
			return err
		}
		if state.Revision != expectedRevision {
			return session.ErrSecurityRevisionConflict
		}

		candidates := make(map[string]xgwprotocol.XLegacyRuleCandidate)
		for _, candidate := range previewLegacyRules(p.configSnapshot()) {
			candidates[candidate.ID] = candidate
		}
		rules := make([]session.ScopedRule, 0, len(ruleIDs))
		for _, sourceID := range ruleIDs {
			candidate, exists := candidates[sourceID]
			if !exists {
				return fmt.Errorf("agent: legacy rule %q no longer exists", sourceID)
			}
			if !candidate.Importable {
				return fmt.Errorf("agent: legacy rule %q cannot be imported: %s", sourceID, candidate.Reason)
			}
			rules = append(rules, session.ScopedRule{
				ID: "import_" + sourceID, ToolID: candidate.ToolID,
				Scope: append(json.RawMessage(nil), candidate.Scope...),
				Risk:  candidate.Risk, Effects: append([]string(nil), candidate.Effects...),
				Origin: session.ScopedRuleOriginLegacyImport, SourceRuleID: sourceID,
			})
		}
		for i, rule := range rules {
			sourceID := ruleIDs[i]
			var added bool
			state, added, err = rt.AddScopedRuleAtRevision(rule, state.Revision)
			if err != nil {
				return fmt.Errorf("agent: import legacy rule %q: %w", sourceID, err)
			}
			imported = append(imported, xgwprotocol.XLegacyRuleImportResult{
				SourceRuleID: sourceID, RuleID: rule.ID, Deduplicated: !added,
			})
		}
		return nil
	})
	if err != nil {
		return state, imported, err
	}
	return state, imported, nil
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
	candidate := xgwprotocol.XLegacyRuleCandidate{
		ID:         legacyRuleID(xgwprotocol.LegacyRuleSourceSandboxAllow, rule),
		Source:     xgwprotocol.LegacyRuleSourceSandboxAllow,
		Risk:       rule.MaxRisk,
		Importable: false,
	}
	switch {
	case len(tokens) == 0:
		candidate.Reason = "legacy command scope is empty or malformed"
	case containsShellOperator(tokens):
		candidate.CommandPrefix = tokens
		candidate.Reason = "complex shell command scope cannot be imported"
	case len(tokens) < 2:
		candidate.CommandPrefix = tokens
		candidate.Reason = "legacy command prefix is too broad to import"
	default:
		candidate.CommandPrefix = tokens
		risk, err := sandbox.ParseRiskLevel(rule.MaxRisk)
		if err != nil {
			candidate.Reason = "legacy command risk is invalid"
			break
		}
		if !validLegacyEffects(rule.Effects) {
			candidate.Reason = "legacy command effects are empty or invalid"
			break
		}
		allow, ok := sandbox.AllowRuleForCommand(rule.Match, risk, rule.Effects)
		if !ok || !equalStringSlices(tokens, allow.MatchTokens) {
			candidate.Reason = "legacy command scope cannot be represented as exact tokens"
			break
		}
		effects := append([]string(nil), rule.Effects...)
		if len(effects) == 0 {
			effects = []string{"file_read", "file_write", "network", "privileged", "destructive", "secret_access", "process_spawn", "code_execution"}
		}
		candidate.ToolID = "bash"
		candidate.Scope, _ = json.Marshal(struct {
			Kind   string   `json:"kind"`
			Tokens []string `json:"tokens"`
		}{Kind: "command_tokens", Tokens: tokens})
		candidate.Effects = effects
		candidate.Importable = true
		candidate.Reason = "legacy prefix will be narrowed to this exact command token sequence"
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

func validLegacyEffects(effects []string) bool {
	for _, effect := range effects {
		switch effect {
		case "file_read", "file_write", "network", "privileged", "destructive", "secret_access", "process_spawn", "code_execution":
		default:
			return false
		}
	}
	return true
}

func equalStringSlices(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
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
