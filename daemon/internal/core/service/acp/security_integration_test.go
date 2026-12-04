package acp

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"

	aiacp "github.com/tinguo/goworker/ai-acp"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/core/model"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

type volatileSecuritySource struct{ *protocolLegacyImportSource }

func (*volatileSecuritySource) SecurityPersistenceAvailable(string) bool { return false }

func TestSecurityGetReportsVolatileState(t *testing.T) {
	source := &volatileSecuritySource{&protocolLegacyImportSource{state: session.SecurityState{ApprovalMode: session.ApprovalModeAuto}}}
	handler := NewFrontendHandlerFactory(nil, nil, source, nil)().(*FrontendHandler)
	params, err := json.Marshal(XSessionSecurityGetParams{Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a"})
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler.xgwSessionSecurityGet(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	result := value.(XSessionSecurityGetResult)
	if result.PersistenceAvailable {
		t.Fatal("volatile session advertised persistent security state")
	}
}

func TestLegacyRulesPreviewOverACPIsReadOnlyAndShowsExactScope(t *testing.T) {
	candidates := []xgwprotocol.XLegacyRuleCandidate{
		{
			ID: "legacy_safe", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
			CommandPrefix: []string{"git", "status"},
			Scope:         json.RawMessage(`{"kind":"legacy_command_prefix","match":"git status"}`),
			Risk:          "medium", Effects: []string{"file_read"}, Importable: false,
			Reason: "legacy command scope has no verified session-tool binding",
		},
		{
			ID: "legacy_shell", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
			CommandPrefix: []string{"sh", "-c", "rm -rf /"},
			Scope:         json.RawMessage(`{"kind":"legacy_command_prefix","match":"sh -c 'rm -rf /'"}`),
			Risk:          "high", Importable: false,
			Reason: "complex shell command scope cannot be imported",
		},
	}
	source := &protocolLegacyRulesSource{candidates: candidates}
	handler := NewFrontendHandlerFactory(nil, nil, source, nil)().(*FrontendHandler)
	serverConn, clientConn := net.Pipe()
	server, err := aiacp.NewServer(serverConn, securityProtocolPromptHandler{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	registerXGWMethods(server, handler)
	server.Start()
	t.Cleanup(func() { _ = server.Close() })

	client, err := aiacp.NewPeer(clientConn)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	client.Start()
	t.Cleanup(func() { _ = client.Close() })

	request := XLegacyRulesPreviewParams{Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a"}
	var result XLegacyRulesPreviewResult
	if err := client.Call(context.Background(), XMethodLegacyRulesPreview, request, &result); err != nil {
		t.Fatalf("legacy preview RPC: %v", err)
	}
	if result.Version != xgwprotocol.SessionSecurityVersion || result.SessionID != request.SessionID || len(result.Candidates) != len(candidates) {
		t.Fatalf("legacy preview result = %+v", result)
	}
	if result.Candidates[0].Importable || result.Candidates[0].Scope == nil || string(result.Candidates[0].Scope) != string(candidates[0].Scope) || result.Candidates[0].Reason == "" {
		t.Fatalf("legacy command scope was not displayed exactly and fail-closed: %+v", result.Candidates[0])
	}
	if result.Candidates[1].Importable || result.Candidates[1].Reason != "complex shell command scope cannot be imported" {
		t.Fatalf("complex legacy command was not rejected: %+v", result.Candidates[1])
	}
	if source.calls != 1 || source.lastSessionID != request.SessionID || source.lastClientID != handler.connectionID {
		t.Fatalf("preview source called %d times with session/client %q/%q", source.calls, source.lastSessionID, source.lastClientID)
	}
	if len(source.candidates) != len(candidates) || source.candidates[0].Importable || source.candidates[0].CommandPrefix[0] != "git" {
		t.Fatalf("preview mutated legacy candidates: %+v", source.candidates)
	}
}

func TestLegacyRulesImportOverACPIsSelectiveIdempotentAndRevocable(t *testing.T) {
	commandScope := json.RawMessage(`{"kind":"command_tokens","tokens":["git","status"]}`)
	source := &protocolLegacyImportSource{
		candidates: map[string]xgwprotocol.XLegacyRuleCandidate{
			"legacy_git": {
				ID: "legacy_git", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
				CommandPrefix: []string{"git", "status"}, Scope: commandScope,
				Risk: "medium", Effects: []string{"file_read"}, Importable: true,
			},
			"legacy_ls": {
				ID: "legacy_ls", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
				CommandPrefix: []string{"ls", "-la"},
				Scope:         json.RawMessage(`{"kind":"command_tokens","tokens":["ls","-la"]}`),
				Risk:          "low", Effects: []string{"file_read"}, Importable: true,
			},
			"legacy_shell": {
				ID: "legacy_shell", Source: xgwprotocol.LegacyRuleSourceSandboxAllow,
				CommandPrefix: []string{"sh", "-c", "rm -rf /"},
				Scope:         json.RawMessage(`{"kind":"legacy_command_prefix","match":"sh -c 'rm -rf /'"}`),
				Importable:    false, Reason: "complex shell command scope cannot be imported",
			},
		},
		state:       session.SecurityState{ApprovalMode: session.ApprovalModeManual},
		globalRules: []string{"legacy_git", "legacy_ls"},
	}
	handler := NewFrontendHandlerFactory(nil, nil, source, nil)().(*FrontendHandler)
	serverConn, clientConn := net.Pipe()
	server, err := aiacp.NewServer(serverConn, securityProtocolPromptHandler{})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	registerXGWMethods(server, handler)
	server.Start()
	t.Cleanup(func() { _ = server.Close() })

	client, err := aiacp.NewPeer(clientConn)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	client.Start()
	t.Cleanup(func() { _ = client.Close() })

	revision := uint64(0)
	importRequest := func(ruleIDs ...string) xgwprotocol.XLegacyRulesImportResult {
		t.Helper()
		var result xgwprotocol.XLegacyRulesImportResult
		err := client.Call(context.Background(), XMethodLegacyRulesImport, xgwprotocol.XLegacyRulesImportParams{
			Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a",
			ExpectedRevision: &revision, RuleIDs: ruleIDs,
		}, &result)
		if err != nil {
			t.Fatalf("legacy import RPC: %v", err)
		}
		return result
	}

	first := importRequest("legacy_git")
	if first.SessionID != "session-a" || first.Revision != 1 || len(first.Imported) != 1 || first.Imported[0].SourceRuleID != "legacy_git" || first.Imported[0].RuleID == "" || first.Imported[0].Deduplicated {
		t.Fatalf("first import result = %+v", first)
	}
	revision = first.Revision
	second := importRequest("legacy_git")
	if second.Revision != first.Revision || len(second.Imported) != 1 || !second.Imported[0].Deduplicated {
		t.Fatalf("repeated import was not idempotent: %+v", second)
	}

	var listed xgwprotocol.XSessionSecurityRulesListResult
	if err := client.Call(context.Background(), XMethodSessionSecurityRulesList, XSessionSecurityRulesListParams{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a",
	}, &listed); err != nil {
		t.Fatalf("rules list RPC: %v", err)
	}
	if len(listed.Rules) != 1 || listed.Rules[0].ID != first.Imported[0].RuleID || string(listed.Rules[0].Scope) != string(commandScope) ||
		listed.Rules[0].Origin != xgwprotocol.SessionSecurityRuleOriginLegacyImport || listed.Rules[0].SourceRuleID != "legacy_git" {
		t.Fatalf("listed imported rules = %+v", listed.Rules)
	}
	if len(source.state.Rules) != 1 || len(source.selected) != 2 || source.selected[0] != "legacy_git" || source.selected[1] != "legacy_git" {
		t.Fatalf("import selection/state = selected %v, rules %+v", source.selected, source.state.Rules)
	}

	badRevision := listed.Revision
	var rejected xgwprotocol.XLegacyRulesImportResult
	if err := client.Call(context.Background(), XMethodLegacyRulesImport, xgwprotocol.XLegacyRulesImportParams{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &badRevision, RuleIDs: []string{"legacy_shell"},
	}, &rejected); err == nil {
		t.Fatal("complex shell legacy rule was imported")
	}
	if len(source.state.Rules) != 1 {
		t.Fatalf("rejected complex rule changed state: %+v", source.state.Rules)
	}

	revokeRevision := listed.Revision
	var revoked xgwprotocol.XSessionSecurityRuleRevokeResult
	if err := client.Call(context.Background(), XMethodSessionSecurityRuleRevoke, XSessionSecurityRuleRevokeParams{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a", RuleID: first.Imported[0].RuleID,
		ExpectedRevision: &revokeRevision,
	}, &revoked); err != nil {
		t.Fatalf("rule revoke RPC: %v", err)
	}
	if revoked.Revision != listed.Revision+1 || len(source.state.Rules) != 0 {
		t.Fatalf("revoke result/state = %+v / %+v", revoked, source.state.Rules)
	}
	if len(source.globalRules) != 2 {
		t.Fatalf("legacy rules were modified: %+v", source.globalRules)
	}

	source.failOnSourceRuleID = "legacy_git"
	partialRevision := revoked.Revision
	err = client.Call(context.Background(), XMethodLegacyRulesImport, xgwprotocol.XLegacyRulesImportParams{
		Version: xgwprotocol.SessionSecurityVersion, SessionID: "session-a",
		ExpectedRevision: &partialRevision, RuleIDs: []string{"legacy_ls", "legacy_git"},
	}, &rejected)
	if err == nil || !strings.Contains(err.Error(), "processed source rule IDs legacy_ls before failure") || !strings.Contains(err.Error(), "refresh session security rules") {
		t.Fatalf("partial import error did not expose committed rules and refresh guidance: %v", err)
	}
	if source.state.Revision != partialRevision+1 || len(source.state.Rules) != 1 || source.state.Rules[0].SourceRuleID != "legacy_ls" {
		t.Fatalf("partial import state = %+v", source.state)
	}
}

type protocolLegacyImportSource struct {
	model.SessionSource
	candidates         map[string]xgwprotocol.XLegacyRuleCandidate
	state              session.SecurityState
	selected           []string
	globalRules        []string
	failOnSourceRuleID string
}

func (s *protocolLegacyImportSource) PreviewLegacyRules(string, string) ([]xgwprotocol.XLegacyRuleCandidate, error) {
	result := make([]xgwprotocol.XLegacyRuleCandidate, 0, len(s.candidates))
	for _, candidate := range s.candidates {
		result = append(result, candidate)
	}
	return result, nil
}

func (s *protocolLegacyImportSource) GetSecurityState(string, string) (session.SecurityState, error) {
	return s.state, nil
}

func (s *protocolLegacyImportSource) SetApprovalModeAtRevision(string, string, uint64, session.ApprovalMode) (session.SecurityState, error) {
	panic("unused")
}

func (s *protocolLegacyImportSource) RevokeScopedRuleAtRevision(sessionID, clientID, ruleID string, expectedRevision uint64) (session.SecurityState, error) {
	if expectedRevision != s.state.Revision {
		return session.SecurityState{}, errTestRevisionConflict
	}
	for i, rule := range s.state.Rules {
		if rule.ID == ruleID {
			s.state.Rules = append(s.state.Rules[:i], s.state.Rules[i+1:]...)
			s.state.Revision++
			return s.state, nil
		}
	}
	return session.SecurityState{}, errTestRuleMissing
}

func (s *protocolLegacyImportSource) ImportLegacyRules(sessionID, clientID string, expectedRevision uint64, ruleIDs []string) (session.SecurityState, []xgwprotocol.XLegacyRuleImportResult, error) {
	if expectedRevision != s.state.Revision {
		return session.SecurityState{}, nil, errTestRevisionConflict
	}
	results := make([]xgwprotocol.XLegacyRuleImportResult, 0, len(ruleIDs))
	for _, sourceRuleID := range ruleIDs {
		s.selected = append(s.selected, sourceRuleID)
		if sourceRuleID == s.failOnSourceRuleID {
			return s.state, results, errors.New("simulated persistence failure")
		}
		candidate, ok := s.candidates[sourceRuleID]
		if !ok || !candidate.Importable {
			return session.SecurityState{}, nil, errTestRuleNotImportable
		}
		ruleID := "imported_" + sourceRuleID
		deduplicated := false
		found := false
		for _, existing := range s.state.Rules {
			if existing.ID == ruleID {
				found = true
				deduplicated = true
				break
			}
		}
		if !found {
			s.state.Rules = append(s.state.Rules, session.ScopedRule{
				ID: ruleID, ToolID: "bash", Scope: append(json.RawMessage(nil), candidate.Scope...),
				Risk: candidate.Risk, Effects: append([]string(nil), candidate.Effects...),
				Origin: session.ScopedRuleOriginLegacyImport, SourceRuleID: sourceRuleID,
			})
			s.state.Revision++
		}
		results = append(results, xgwprotocol.XLegacyRuleImportResult{
			SourceRuleID: sourceRuleID, RuleID: ruleID, Deduplicated: deduplicated,
		})
	}
	return s.state, results, nil
}

var (
	errTestRevisionConflict  = errors.New("revision conflict")
	errTestRuleMissing       = errors.New("rule missing")
	errTestRuleNotImportable = errors.New("legacy rule is not importable")
)
