package sandbox

import "testing"

func TestResolveReviewAppliesVerdictsOnlyToReviewRequests(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
		ToolName: "bash", Command: "git push origin main",
	}

	for _, tc := range []struct {
		verdict    ReviewVerdict
		want       EngineDecision
		wantReason string
	}{
		{verdict: ReviewVerdictAllow, want: EngineAllow, wantReason: "reviewer_allow"},
		{verdict: ReviewVerdictDeny, want: EngineDeny, wantReason: "reviewer_deny"},
		{verdict: ReviewVerdictUncertain, want: EngineDeny, wantReason: "reviewer_uncertain"},
		{verdict: ReviewVerdict("invalid"), want: EngineDeny, wantReason: "reviewer_invalid_verdict"},
	} {
		t.Run(string(tc.verdict), func(t *testing.T) {
			outcome, err := NewEngine().ResolveReview(request, snapshot, tc.verdict)
			if err != nil {
				t.Fatalf("ResolveReview: %v", err)
			}
			if outcome.Decision != tc.want || outcome.ReasonCode != tc.wantReason {
				t.Fatalf("ResolveReview = %+v, want %s (%s)", outcome, tc.want, tc.wantReason)
			}
		})
	}
}

func TestResolveReviewCannotOverrideHardDenyOrForceHuman(t *testing.T) {
	workspace := t.TempDir()
	for _, tc := range []struct {
		name       string
		forceHuman bool
		options    []TrustedCapabilityOption
	}{
		{name: "hard deny", options: []TrustedCapabilityOption{WithTrustedHardDeny()}},
		{name: "force human", forceHuman: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capability := newFileOperationCapabilityWithForceHuman(t, workspace, Effects(EffectFileWrite), RiskMedium, tc.forceHuman,
				append([]TrustedCapabilityOption{WithTrustedFileOperations(FileOperationModify)}, tc.options...)...)
			request := fileOperationRequest(capability, workspace+"/notes.txt", FileOperationModify)
			snapshot, err := NewPolicySnapshot("session-1", ApprovalModeAuto, nil, nil)
			if err != nil {
				t.Fatalf("NewPolicySnapshot: %v", err)
			}

			outcome, err := NewEngine().ResolveReview(request, snapshot, ReviewVerdictAllow)
			if err != nil {
				t.Fatalf("ResolveReview: %v", err)
			}
			if outcome.Decision != EngineDeny {
				t.Fatalf("reviewer allow overrode deterministic denial: %+v", outcome)
			}
		})
	}
}

func TestResolveReviewCannotChangeNonReviewDecision(t *testing.T) {
	snapshot, err := NewPolicySnapshot("session-1", ApprovalModeManual, nil, nil)
	if err != nil {
		t.Fatalf("NewPolicySnapshot: %v", err)
	}
	request := Request{
		SessionID: "session-1", RunID: "run-1", ToolCallID: "call-1",
		ToolName: "bash", Command: "git push origin main",
	}

	outcome, err := NewEngine().ResolveReview(request, snapshot, ReviewVerdictAllow)
	if err != nil {
		t.Fatalf("ResolveReview: %v", err)
	}
	if outcome.Decision != EngineAsk || outcome.ReasonCode != "approval_required" {
		t.Fatalf("reviewer allow changed manual decision: %+v", outcome)
	}
}
