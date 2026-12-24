package sandbox

import "testing"

func TestRegisteredToolRiskDeclarationAcrossApprovalModes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		approval ApprovalMode
		mode     Mode
		metadata map[string]string
		risk     RiskLevel
		want     EngineDecision
	}{
		{"manual low", ApprovalModeManual, ModeNormal, map[string]string{"risk_level": "low"}, RiskLow, EngineAllow},
		{"auto low", ApprovalModeAuto, ModeNormal, map[string]string{"risk_level": "low"}, RiskLow, EngineAllow},
		{"accept edits low", ApprovalModeAcceptEdits, ModeNormal, map[string]string{"risk_level": "low"}, RiskLow, EngineAllow},
		{"manual medium", ApprovalModeManual, ModeNormal, map[string]string{"risk_level": "medium"}, RiskMedium, EngineAsk},
		{"auto medium", ApprovalModeAuto, ModeNormal, map[string]string{"risk_level": "medium"}, RiskMedium, EngineReview},
		{"accept edits medium", ApprovalModeAcceptEdits, ModeNormal, map[string]string{"risk_level": "medium"}, RiskMedium, EngineReview},
		{"manual missing", ApprovalModeManual, ModeNormal, nil, RiskUnclassified, EngineAsk},
		{"auto invalid", ApprovalModeAuto, ModeNormal, map[string]string{"risk_level": "bogus"}, RiskUnclassified, EngineReview},
		{"accept edits unclassified", ApprovalModeAcceptEdits, ModeNormal, map[string]string{"risk_level": "unclassified"}, RiskUnclassified, EngineAsk},
		{"manual gated low", ApprovalModeManual, ModeNormal, map[string]string{"risk_level": "low", "requires_permission": "true"}, RiskLow, EngineAsk},
		{"manual force human", ApprovalModeManual, ModeNormal, map[string]string{"risk_level": "low", "permission_policy": "always_hitl"}, RiskLow, EngineAsk},
		{"auto force human", ApprovalModeAuto, ModeNormal, map[string]string{"risk_level": "low", "permission_policy": "always_hitl"}, RiskLow, EngineDeny},
		{"strict denies", ApprovalModeAuto, ModeStrict, map[string]string{"risk_level": "low"}, RiskLow, EngineDeny},
		{"readonly denies", ApprovalModeManual, ModeReadOnly, map[string]string{"risk_level": "low"}, RiskLow, EngineDeny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session", tc.approval, &Config{Mode: tc.mode}, nil)
			if err != nil {
				t.Fatal(err)
			}
			request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true, ParameterSummary: `{"tool":"tool","arguments":{}}`, DeclaredMetadata: tc.metadata}
			engine := NewEngine()
			out, err := engine.Decide(request, snapshot)
			if err != nil || out.Decision != tc.want || out.Assessment.Level != tc.risk {
				t.Fatalf("decision=%+v err=%v want %s/%s", out, err, tc.want, tc.risk)
			}
			resolved, err := engine.ResolveReview(request, snapshot, ReviewVerdictAllow)
			if err != nil {
				t.Fatal(err)
			}
			want := tc.want
			if want == EngineReview {
				want = EngineAllow
			}
			if resolved.Decision != want {
				t.Fatalf("resolved=%+v want=%s", resolved, want)
			}
		})
	}
}

func TestAcceptEditsDeclaredToolsCannotBypassHardRestrictions(t *testing.T) {
	for _, mode := range []Mode{ModeStrict, ModeReadOnly} {
		for _, name := range []string{"mcp_writer", "sys_write_file"} {
			t.Run(string(mode)+"/"+name, func(t *testing.T) {
				snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, &Config{Mode: mode}, nil)
				if err != nil {
					t.Fatal(err)
				}
				request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: name, DeclaredTool: true,
					ParameterSummary: `{"arguments":{}}`, DeclaredMetadata: map[string]string{"risk_level": "low", "requires_permission": "true"}}
				out, err := NewEngine().Decide(request, snapshot)
				if err != nil || out.Decision != EngineDeny {
					t.Fatalf("decision = %+v, error = %v; want deny", out, err)
				}
			})
		}
	}
}

func TestDirectReviewerRangeIsHonored(t *testing.T) {
	config := &Config{ReviewerRisk: &ReviewerRiskRange{Min: RiskLow, Max: RiskLow}}
	snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true,
		ParameterSummary: `{"arguments":{}}`, DeclaredMetadata: map[string]string{"risk_level": "medium"}}
	out, err := NewEngine().Decide(request, snapshot)
	if err != nil || out.Decision != EngineAsk {
		t.Fatalf("decision = %+v, error = %v; want human approval", out, err)
	}
}

func TestAcceptEditsRoutesDeclaredToolRiskRange(t *testing.T) {
	for _, tc := range []struct {
		name string
		risk string
		want EngineDecision
	}{
		{name: "below minimum allows", risk: "low", want: EngineAllow},
		{name: "inclusive minimum reviews", risk: "medium", want: EngineReview},
		{name: "inclusive maximum reviews", risk: "elevated", want: EngineReview},
		{name: "above maximum asks", risk: "high", want: EngineAsk},
		{name: "unknown asks", risk: "unknown", want: EngineAsk},
		{name: "reserved asks", risk: "reserved", want: EngineAsk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{Mode: ModeNormal, ReviewerRisk: &ReviewerRiskRange{Min: RiskMedium, Max: RiskElevated}}
			snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, config, nil)
			if err != nil {
				t.Fatal(err)
			}
			request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true,
				ParameterSummary: `{"tool":"tool","arguments":{}}`, DeclaredMetadata: map[string]string{"risk_level": tc.risk}}
			got, err := NewEngine().Decide(request, snapshot)
			if err != nil || got.Decision != tc.want {
				t.Fatalf("decision = %+v, error = %v; want %s", got, err, tc.want)
			}
		})
	}
}

func TestAcceptEditsReviewsLowRiskWhenInsideConfiguredRange(t *testing.T) {
	config := &Config{Mode: ModeNormal, ReviewerRisk: &ReviewerRiskRange{Min: RiskBenign, Max: RiskLow}}
	snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true,
		ParameterSummary: `{"tool":"tool","arguments":{}}`, DeclaredMetadata: map[string]string{"risk_level": "low"}}
	got, err := NewEngine().Decide(request, snapshot)
	if err != nil || got.Decision != EngineReview {
		t.Fatalf("decision = %+v, error = %v; want low risk inside configured range to be reviewed", got, err)
	}
}

func TestReviewerRangeDefaultsAndSnapshotIsolation(t *testing.T) {
	defaults, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, &Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := defaults.SandboxConfig().ReviewerRisk; got == nil || *got != (ReviewerRiskRange{Min: RiskMedium, Max: RiskMedium}) {
		t.Fatalf("default reviewer range = %+v", got)
	}

	config := &Config{ReviewerRisk: &ReviewerRiskRange{Min: RiskBenign, Max: RiskBenign}}
	snapshot, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	config.ReviewerRisk.Max = RiskCritical
	returned := snapshot.SandboxConfig()
	returned.ReviewerRisk.Min = RiskHigh
	if got := snapshot.SandboxConfig().ReviewerRisk; *got != (ReviewerRiskRange{Min: RiskBenign, Max: RiskBenign}) {
		t.Fatalf("snapshot reviewer range was mutated: %+v", got)
	}
	request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true,
		ParameterSummary: `{}`, DeclaredMetadata: map[string]string{"risk_level": "benign"}}
	out, err := NewEngine().Decide(request, snapshot)
	if err != nil || out.Decision != EngineReview {
		t.Fatalf("decision = %+v, error = %v; want benign reviewer range", out, err)
	}
}

func TestNewPolicySnapshotRejectsInvalidReviewerRanges(t *testing.T) {
	for _, config := range []*Config{
		{ReviewerRisk: &ReviewerRiskRange{Min: RiskHigh, Max: RiskMedium}},
		{ReviewerRisk: &ReviewerRiskRange{Min: RiskUnclassified, Max: RiskCritical}},
		{ReviewerRisk: &ReviewerRiskRange{Min: RiskBenign, Max: RiskReserved}},
		{ReviewerRisk: &ReviewerRiskRange{Min: RiskLevel(-1), Max: RiskMedium}},
	} {
		if _, err := NewPolicySnapshot("session", ApprovalModeAcceptEdits, config, nil); err == nil {
			t.Fatalf("NewPolicySnapshot accepted invalid range %+v", config)
		}
	}
}
