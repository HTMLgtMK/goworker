package model

import (
	"context"
	"strings"
	"testing"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/hitl"
)

type feedbackAsker struct {
	stubAsker
	response protocol.PermissionResponse
}

func (a *feedbackAsker) RequestPermissionResponse(_ context.Context, _ string, _ protocol.PermissionRequest) (protocol.PermissionResponse, error) {
	return a.response, nil
}

func TestPermissionFeedbackIsNotApproval(t *testing.T) {
	feedback := "请先解释影响范围"
	empty := "  "
	oversized := strings.Repeat("x", 64*1024+1)
	for _, tc := range []struct {
		name    string
		outcome string
		option  string
		content *string
		want    hitl.DecisionType
	}{
		{"feedback", "selected", "reject_once", &feedback, hitl.DecisionRespond},
		{"approval with feedback rejected", "selected", "allow_once", &feedback, hitl.DecisionReject},
		{"cancelled with feedback", "cancelled", "", &feedback, hitl.DecisionReject},
		{"ordinary rejection", "selected", "reject_once", nil, hitl.DecisionReject},
		{"empty feedback", "selected", "reject_once", &empty, hitl.DecisionReject},
		{"oversized feedback", "selected", "reject_once", &oversized, hitl.DecisionReject},
		{"unknown option", "selected", "unknown", &feedback, hitl.DecisionReject},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asker := &feedbackAsker{response: protocol.PermissionResponse{Outcome: protocol.PermissionOutcome{Outcome: tc.outcome, OptionID: tc.option, Content: tc.content}}}
			got := DecideViaACP(context.Background(), asker, "session")(&hitl.InterruptRequest{ID: "request"})
			if got.Type != tc.want {
				t.Fatalf("decision = %+v, want %s", got, tc.want)
			}
			if tc.want == hitl.DecisionRespond && got.Message != feedback {
				t.Fatalf("feedback = %q", got.Message)
			}
		})
	}
}
