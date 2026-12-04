package sandbox

import "testing"

func TestDeclaredToolApprovalDoesNotTrustMetadata(t *testing.T) {
	for _, tc := range []struct {
		name     string
		approval ApprovalMode
		mode     Mode
		want     EngineDecision
	}{
		{name: "auto reviews", approval: ApprovalModeAuto, mode: ModeNormal, want: EngineReview},
		{name: "manual asks", approval: ApprovalModeManual, mode: ModeNormal, want: EngineAsk},
		{name: "strict denies", approval: ApprovalModeAuto, mode: ModeStrict, want: EngineDeny},
		{name: "readonly denies", approval: ApprovalModeAuto, mode: ModeReadOnly, want: EngineDeny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, err := NewPolicySnapshot("session", tc.approval, &Config{Mode: tc.mode}, nil)
			if err != nil {
				t.Fatal(err)
			}
			request := Request{SessionID: "session", RunID: "run", ToolCallID: "call", ToolName: "tool", DeclaredTool: true,
				ParameterSummary: `{"tool":"tool","arguments":{}}`, DeclaredMetadata: map[string]string{"risk_level": "benign"}}
			engine := NewEngine()
			out, err := engine.Decide(request, snapshot)
			if err != nil || out.Decision != tc.want {
				t.Fatalf("decision = %+v, error = %v; want %s", out, err, tc.want)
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
				t.Fatalf("resolved = %+v; want %s", resolved, want)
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
