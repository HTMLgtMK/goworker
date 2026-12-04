package acp

import (
	"encoding/json"
	"testing"

	runtimeagent "github.com/tinguo/goworker/ai-runtime/agent"
	"github.com/tinguo/goworker/ai-runtime/session"
)

func TestAutoDecisionEventThroughSessionEvents(t *testing.T) {
	stack, hub := newAttachStack(t)
	sid := stack.initAndNew(t)
	log := &xgwEventLog{}
	stack.client.HandleNotification(XMethodSessionEvents, log.handle)
	payload := json.RawMessage(`{"tool_call_id":"call-1","tool_name":"sys_camera","decision":"deny","source":"reviewer","reason_code":"reviewer_error"}`)
	if err := hub.Publish(runtimeagent.IngressEvent{RunID: "run-1", Type: session.EventAutoDecision, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if _, err := stack.attachRaw(t, map[string]any{"sessionId": sid, "afterSeq": 0}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "replayed auto decision", func() bool { return log.count() >= 1 })
	events, _, bad := log.snapshot()
	if len(bad) != 0 || len(events) != 1 || events[0].Type != session.EventAutoDecision || events[0].RunID != "run-1" {
		t.Fatalf("events = %+v, decode errors = %v", events, bad)
	}
	var got session.AutoDecisionEvent
	if err := json.Unmarshal(events[0].Payload, &got); err != nil {
		t.Fatal(err)
	}
	if got.ToolCallID != "call-1" || got.Decision != "deny" || got.Source != "reviewer" || got.ReasonCode != "reviewer_error" {
		t.Fatalf("decision payload = %+v", got)
	}
}
