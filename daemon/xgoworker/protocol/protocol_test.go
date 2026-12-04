package protocol

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestXGWorkerCapabilityWire(t *testing.T) {
	data, err := json.Marshal(XGWorkerCapability{})
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if string(data) != `{"version":1}` {
		t.Fatalf("capability = %s, want {\"version\":1}", data)
	}
}

func TestXSessionSecurityNotificationsCapabilityWire(t *testing.T) {
	capability := XSessionSecurityNotificationsCapability{}
	if capability.Key() != SessionSecurityNotificationsCapabilityKey {
		t.Fatalf("capability key = %q, want %q", capability.Key(), SessionSecurityNotificationsCapabilityKey)
	}
	data, err := json.Marshal(capability)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if string(data) != `{"version":1}` {
		t.Fatalf("capability = %s, want {\"version\":1}", data)
	}
}

func TestMethodDirectoryIncludesReservedProviderMethods(t *testing.T) {
	methods := Methods()
	for _, want := range []string{
		MethodCapabilities,
		MethodRunStart,
		MethodRunGet,
		MethodRunCancel,
		MethodApprovalRespond,
		MethodSessionAttach,
		MethodSessionDetach,
		MethodSessionArchive,
		MethodSessionTitleGet,
		MethodSessionTitleSet,
		MethodSessionTitleGenerate,
		MethodSessionModes,
		MethodSessionDefaultsGet,
		MethodCommandsList,
		ProviderMethodList,
		ProviderMethodDetail,
		ProviderMethodCurrentGet,
		ProviderMethodCurrentSet,
		ProviderMethodUpsert,
		ProviderMethodRemove,
	} {
		if !contains(methods, want) {
			t.Errorf("method directory lacks %q", want)
		}
	}
	methods[0] = "corrupted"
	if reflect.DeepEqual(methods, Methods()) {
		t.Fatal("Methods must return an independent slice")
	}
	if got := ProviderMethods(); !reflect.DeepEqual(got, []string{
		ProviderMethodList,
		ProviderMethodDetail,
		ProviderMethodCurrentGet,
		ProviderMethodCurrentSet,
		ProviderMethodUpsert,
		ProviderMethodRemove,
	}) {
		t.Fatalf("ProviderMethods() = %v", got)
	}
}

func TestNotificationDirectory(t *testing.T) {
	if got := Notifications(); !reflect.DeepEqual(got, []string{NotificationSessionEvents, NotificationSessionSecurityUpdated}) {
		t.Fatalf("Notifications() = %v", got)
	}
}

func TestSessionSecurityProtocolRoundTrip(t *testing.T) {
	scope := json.RawMessage(`{"path":"workspace"}`)
	revision7, revision8 := uint64(7), uint64(8)
	rule := XSessionSecurityRule{
		ID: "rule-1", Origin: SessionSecurityRuleOriginLegacyImport,
		SourceRuleID: "legacy-1", ToolID: "file.write", Scope: scope,
		Risk: "low", Effects: []string{"write"},
	}
	candidate := XLegacyRuleCandidate{
		ID: "legacy-1", Source: LegacyRuleSourceSandboxAllow,
		ToolID: "file.write", Scope: scope, Risk: "low",
		Effects: []string{"write"}, Importable: true,
	}
	tests := []struct {
		name  string
		value any
		new   func() any
	}{
		{"get params", XSessionSecurityGetParams{Version: SessionSecurityVersion, SessionID: "session-a"}, func() any { return &XSessionSecurityGetParams{} }},
		{"get result", XSessionSecurityGetResult{Version: SessionSecurityVersion, SessionID: "session-a", ApprovalMode: SessionApprovalModeAuto, Revision: 8, PersistenceAvailable: true, Rules: []XSessionSecurityRule{rule}}, func() any { return &XSessionSecurityGetResult{} }},
		{"set params", XSessionSecuritySetParams{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision7, ApprovalMode: SessionApprovalModeAcceptEdits}, func() any { return &XSessionSecuritySetParams{} }},
		{"set result", XSessionSecuritySetResult{Version: SessionSecurityVersion, SessionID: "session-a", ApprovalMode: SessionApprovalModeAcceptEdits, Revision: 8}, func() any { return &XSessionSecuritySetResult{} }},
		{"rules list params", XSessionSecurityRulesListParams{Version: SessionSecurityVersion, SessionID: "session-a"}, func() any { return &XSessionSecurityRulesListParams{} }},
		{"rules list result", XSessionSecurityRulesListResult{Version: SessionSecurityVersion, SessionID: "session-a", Revision: 8, Rules: []XSessionSecurityRule{rule}}, func() any { return &XSessionSecurityRulesListResult{} }},
		{"revoke params", XSessionSecurityRuleRevokeParams{Version: SessionSecurityVersion, SessionID: "session-a", RuleID: "rule-1", ExpectedRevision: &revision8}, func() any { return &XSessionSecurityRuleRevokeParams{} }},
		{"revoke result", XSessionSecurityRuleRevokeResult{Version: SessionSecurityVersion, SessionID: "session-a", RuleID: "rule-1", Revision: 9}, func() any { return &XSessionSecurityRuleRevokeResult{} }},
		{"legacy preview params", XLegacyRulesPreviewParams{Version: SessionSecurityVersion, SessionID: "session-a"}, func() any { return &XLegacyRulesPreviewParams{} }},
		{"legacy preview result", XLegacyRulesPreviewResult{Version: SessionSecurityVersion, SessionID: "session-a", Candidates: []XLegacyRuleCandidate{candidate}}, func() any { return &XLegacyRulesPreviewResult{} }},
		{"legacy import params", XLegacyRulesImportParams{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8, RuleIDs: []string{"legacy-1"}}, func() any { return &XLegacyRulesImportParams{} }},
		{"legacy import result", XLegacyRulesImportResult{Version: SessionSecurityVersion, SessionID: "session-a", Revision: 9, Imported: []XLegacyRuleImportResult{{SourceRuleID: "legacy-1", RuleID: "rule-2"}}}, func() any { return &XLegacyRulesImportResult{} }},
		{"security notification", XSessionSecurityUpdatedNotification{Version: SessionSecurityVersion, SessionID: "session-a", Revision: 9}, func() any { return &XSessionSecurityUpdatedNotification{} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := json.Marshal(tt.value)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			got := tt.new()
			if err := json.Unmarshal(data, got); err != nil {
				t.Fatalf("Unmarshal %s: %v", data, err)
			}
			gotData, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("Marshal after Unmarshal: %v", err)
			}
			if string(gotData) != string(data) {
				t.Fatalf("JSON round trip = %s, want %s", gotData, data)
			}
		})
	}
}

func TestSessionSecurityCapabilityWire(t *testing.T) {
	capability := XSessionSecurityCapability{}
	if capability.Key() != SessionSecurityCapabilityKey {
		t.Fatalf("capability key = %q, want %q", capability.Key(), SessionSecurityCapabilityKey)
	}
	data, err := json.Marshal(capability)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if want := `{"version":1}`; string(data) != want {
		t.Fatalf("capability = %s, want %s", data, want)
	}
}

func TestSessionSecurityParameterValidation(t *testing.T) {
	revision8 := uint64(8)
	validGet := XSessionSecurityGetParams{Version: SessionSecurityVersion, SessionID: "session-a"}
	if err := validGet.Validate(); err != nil {
		t.Fatalf("valid get params: %v", err)
	}
	for _, params := range []XSessionSecurityGetParams{
		{},
		{Version: SessionSecurityVersion + 1, SessionID: "session-a"},
		{Version: SessionSecurityVersion, SessionID: "  "},
	} {
		if err := params.Validate(); err == nil {
			t.Errorf("invalid get params %+v passed validation", params)
		}
	}

	for _, mode := range []SessionApprovalMode{SessionApprovalModeManual, SessionApprovalModeAcceptEdits, SessionApprovalModeAuto} {
		params := XSessionSecuritySetParams{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8, ApprovalMode: mode}
		if err := params.Validate(); err != nil {
			t.Errorf("valid mode %q rejected: %v", mode, err)
		}
	}
	for _, params := range []XSessionSecuritySetParams{
		{Version: SessionSecurityVersion, SessionID: "session-a", ApprovalMode: SessionApprovalModeAuto},
		{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8, ApprovalMode: "always"},
		{Version: SessionSecurityVersion, SessionID: "session-a ", ExpectedRevision: &revision8, ApprovalMode: SessionApprovalModeAuto},
	} {
		if err := params.Validate(); err == nil {
			t.Errorf("invalid set params %+v passed validation", params)
		}
	}

	validRevoke := XSessionSecurityRuleRevokeParams{Version: SessionSecurityVersion, SessionID: "session-a", RuleID: "rule-a", ExpectedRevision: &revision8}
	if err := validRevoke.Validate(); err != nil {
		t.Fatalf("valid revoke params: %v", err)
	}
	for _, params := range []XSessionSecurityRuleRevokeParams{
		{Version: SessionSecurityVersion, SessionID: "session-a", RuleID: "rule-a"},
		{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8},
	} {
		if err := params.Validate(); err == nil {
			t.Errorf("invalid revoke params %+v passed validation", params)
		}
	}
	if err := (XSessionSecurityRulesListParams{Version: SessionSecurityVersion, SessionID: "session-a"}).Validate(); err != nil {
		t.Fatalf("valid rules-list params: %v", err)
	}
	validPreview := XLegacyRulesPreviewParams{Version: SessionSecurityVersion, SessionID: "session-a"}
	if err := validPreview.Validate(); err != nil {
		t.Fatalf("valid preview params: %v", err)
	}
	for _, params := range []XLegacyRulesImportParams{
		{Version: SessionSecurityVersion, SessionID: "session-a", RuleIDs: []string{"legacy-a"}},
		{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8},
		{Version: SessionSecurityVersion, SessionID: "session-a", RuleIDs: []string{"legacy-a", "legacy-a"}},
		{Version: SessionSecurityVersion, SessionID: "session-a", RuleIDs: []string{" legacy-a"}},
	} {
		if err := params.Validate(); err == nil {
			t.Errorf("invalid import params %+v passed validation", params)
		}
	}
	validImport := XLegacyRulesImportParams{Version: SessionSecurityVersion, SessionID: "session-a", ExpectedRevision: &revision8, RuleIDs: []string{"legacy-a", "legacy-b"}}
	if err := validImport.Validate(); err != nil {
		t.Fatalf("valid import params: %v", err)
	}
}

func TestSessionSecurityMethodAndNotificationDirectory(t *testing.T) {
	for _, name := range []string{
		MethodSessionSecurityGet,
		MethodSessionSecuritySet,
		MethodSessionSecurityRulesList,
		MethodSessionSecurityRuleRevoke,
		MethodLegacyRulesPreview,
		MethodLegacyRulesImport,
	} {
		if !contains(Methods(), name) {
			t.Errorf("method directory lacks %q", name)
		}
	}
	if !contains(Notifications(), NotificationSessionSecurityUpdated) {
		t.Fatalf("notification directory lacks %q", NotificationSessionSecurityUpdated)
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
