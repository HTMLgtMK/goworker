package sandbox

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func FuzzSplitShellSegments(f *testing.F) {
	for _, command := range []string{
		"echo ok",
		"echo one && rm -rf /tmp/example",
		"printf '%s|%s' a b; printf done",
		"cat file 2>&1 | grep match",
		"echo one\necho two",
		"'unterminated | ; &&",
	} {
		f.Add(command)
	}

	f.Fuzz(func(t *testing.T, command string) {
		first, firstErr := parseShell(command)
		second, secondErr := parseShell(command)
		if (firstErr == nil) != (secondErr == nil) || len(first.commands) != len(second.commands) {
			t.Fatalf("parseShell is not deterministic for %q", command)
		}
		for i, segment := range first.commands {
			if segment.raw == "" || strings.TrimSpace(segment.raw) != segment.raw || segment.raw != second.commands[i].raw {
				t.Fatalf("parseShell changed command %d for %q", i, command)
			}
		}
		_ = mainTokens(command)
	})
}

func FuzzQuotedShellOperatorsStayInOneSegment(f *testing.F) {
	for _, payload := range []string{
		"|",
		"&&;",
		"2>&1 | cat",
		"line one\nline two",
		"quotes: ' \" \\",
	} {
		f.Add(payload)
	}

	f.Fuzz(func(t *testing.T, payload string) {
		if !utf8.ValidString(payload) || strings.ContainsRune(payload, '\x00') {
			return
		}
		command := "printf %s '" + strings.ReplaceAll(payload, "'", `'\''`) + "'"
		program, err := parseShell(command)
		if err != nil || len(program.commands) != 1 {
			t.Fatalf("quoted payload parsed as %d commands: command=%q err=%v", len(program.commands), command, err)
		}
	})
}

func FuzzSessionAllowRuleWithoutResourceScopeDoesNotAuthorize(f *testing.F) {
	for _, toolIdentity := range []string{
		"network.request",
		"filesystem.write",
		"untrusted-tool",
		"",
	} {
		f.Add(toolIdentity)
	}

	f.Fuzz(func(t *testing.T, toolIdentity string) {
		toolIdentity = strings.TrimSpace(toolIdentity)
		if toolIdentity == "" {
			toolIdentity = "untrusted-tool"
		}

		const sessionID = "session-fuzz"
		origin, err := NewNetworkOriginScope("https://example.test")
		if err != nil {
			t.Fatalf("NewNetworkOriginScope: %v", err)
		}
		toolScope, err := NewToolScope(origin)
		if err != nil {
			t.Fatalf("NewToolScope: %v", err)
		}
		capability, err := NewTrustedToolCapability(
			"network.request", toolScope, RiskMedium, Effects(EffectNetwork), false,
			WithTrustedNetworkMethods(HTTPMethod("POST")),
		)
		if err != nil {
			t.Fatalf("NewTrustedToolCapability: %v", err)
		}

		rule := SessionAllowRule{
			ID:           "fuzz-rule",
			SessionID:    sessionID,
			ToolIdentity: toolIdentity,
			MaxRisk:      RiskCritical,
			Effects:      Effects(EffectNetwork),
			// No host-validated ResourceScopes: tool identity and broad risk bounds
			// alone must not grant access to a network target.
		}
		snapshot, err := NewPolicySnapshot(sessionID, ApprovalModeManual, nil, []SessionAllowRule{rule})
		if err != nil {
			t.Fatalf("NewPolicySnapshot: %v", err)
		}
		request := Request{
			SessionID:         sessionID,
			RunID:             "run-fuzz",
			ToolCallID:        "call-fuzz",
			ToolName:          "network.request",
			DeclaredMetadata:  map[string]string{ToolMetadataRiskLevel: "medium"},
			TrustedCapability: capability,
			Targets: []ToolTarget{{
				Kind:   TargetNetworkURL,
				Value:  "https://example.test/resource",
				Method: HTTPMethod("POST"),
			}},
		}
		outcome, err := NewEngine().Decide(request, snapshot)
		if err != nil {
			t.Fatalf("Engine.Decide: %v", err)
		}
		if outcome.Decision == EngineAllow {
			t.Fatalf("SessionAllowRule without resource scope authorized tool identity %q: %+v", toolIdentity, outcome)
		}
	})
}

func FuzzCommandRuleDoesNotCoverShellComposition(f *testing.F) {
	for _, suffix := range []string{"rm file", "$(id)", "echo ok", "", "'quoted'"} {
		f.Add(suffix)
	}
	f.Fuzz(func(t *testing.T, suffix string) {
		for _, separator := range []string{";", " && ", " | ", " > ", "\n"} {
			command := "git status" + separator + suffix
			if rule, ok := AllowRuleForCommand(command, RiskCritical, nil); ok {
				t.Fatalf("compound command %q generated rule %+v", command, rule)
			}
		}
	})
}

func FuzzNormalizeToolMetadata(f *testing.F) {
	for _, seed := range [][4]string{
		{"low", "true", "read", ""},
		{"HIGH", "TRUE", "  key  ", "always_hitl"},
		{"untrusted", "yes", "key", "always"},
		{"", "false", "", "always_hitl"},
	} {
		f.Add(seed[0], seed[1], seed[2], seed[3])
	}

	f.Fuzz(func(t *testing.T, risk, requiresPermission, allowAlwaysKey, permissionPolicy string) {
		metadata := map[string]string{
			ToolMetadataRiskLevel:          risk,
			ToolMetadataRequiresPermission: requiresPermission,
			ToolMetadataAllowAlwaysKey:     allowAlwaysKey,
			"permission_policy":            permissionPolicy,
		}
		policy := NormalizeToolMetadata(metadata)

		parsedRisk, err := ParseRiskLevel(risk)
		if err != nil {
			parsedRisk = RiskUnclassified
		}
		if policy.RiskLevel != parsedRisk {
			t.Fatalf("risk level = %v for declaration %q; want %v", policy.RiskLevel, risk, parsedRisk)
		}
		wantPermission := strings.EqualFold(requiresPermission, "true") || strings.EqualFold(permissionPolicy, "always_hitl")
		if policy.RequiresPermission != wantPermission {
			t.Fatalf("requires permission = %v; want %v", policy.RequiresPermission, wantPermission)
		}
		wantForceHITL := strings.EqualFold(permissionPolicy, "always_hitl")
		if policy.ForceHITL != wantForceHITL {
			t.Fatalf("force HITL = %v; want %v", policy.ForceHITL, wantForceHITL)
		}
		if policy.AllowAlwaysKey != strings.TrimSpace(allowAlwaysKey) {
			t.Fatalf("allow-always key = %q; want trimmed declaration %q", policy.AllowAlwaysKey, strings.TrimSpace(allowAlwaysKey))
		}
	})
}
