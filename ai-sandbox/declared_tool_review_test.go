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
