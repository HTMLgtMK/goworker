package acpmapping

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
)

func TestTokenToUpdate_PreservesToolCallCorrelation(t *testing.T) {
	call := TokenToUpdate(core.Token{
		Type:    core.TokenTypeToolCall,
		Content: "bash(\"echo ok\")",
		ToolCall: core.ToolCall{
			ID:       "call_1",
			Function: core.ToolCallFunction{Name: "bash", Arguments: `{"command":"echo ok"}`},
		},
	})
	result := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolResult, Content: "ok", ToolCallID: "call_1",
	})

	callFields := decodeUpdateFields(t, call)
	resultFields := decodeUpdateFields(t, result)
	if callFields["toolCallId"] != "call_1" {
		t.Errorf("tool call ID = %v, want call_1", callFields["toolCallId"])
	}
	if resultFields["toolCallId"] != callFields["toolCallId"] {
		t.Errorf("tool result ID = %v, want %v", resultFields["toolCallId"], callFields["toolCallId"])
	}
}

func TestTokenToUpdate_ToolCallFields(t *testing.T) {
	call := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolCall,
		ToolCall: core.ToolCall{
			ID:       "call_poi",
			Function: core.ToolCallFunction{Name: "sys_search_poi", Arguments: `{"keyword":"咖啡"}`},
		},
	})
	fields := decodeUpdateFields(t, call)
	if fields["sessionUpdate"] != protocol.UpdateToolCall {
		t.Errorf("sessionUpdate = %v, want %s", fields["sessionUpdate"], protocol.UpdateToolCall)
	}
	if fields["toolCallId"] != "call_poi" {
		t.Errorf("toolCallId = %v, want call_poi", fields["toolCallId"])
	}
	if fields["title"] != "sys_search_poi" {
		t.Errorf("title = %v, want bare tool name sys_search_poi", fields["title"])
	}
	if fields["status"] != "in_progress" {
		t.Errorf("status = %v, want in_progress", fields["status"])
	}
	input, ok := fields["rawInput"].(map[string]any)
	if !ok || input["keyword"] != "咖啡" {
		t.Errorf("rawInput = %v, want object {keyword: 咖啡}", fields["rawInput"])
	}

	result := TokenToUpdate(core.Token{
		Type: core.TokenTypeToolResult, Content: `{"reference":"poi-1"}`, ToolCallID: "call_poi",
	})
	resultFields := decodeUpdateFields(t, result)
	if resultFields["sessionUpdate"] != protocol.UpdateToolCallUpdate {
		t.Errorf("sessionUpdate = %v, want %s", resultFields["sessionUpdate"], protocol.UpdateToolCallUpdate)
	}
	if _, has := resultFields["title"]; has {
		t.Errorf("tool result carries title %v, want none", resultFields["title"])
	}
	if resultFields["rawOutput"] != `{"reference":"poi-1"}` {
		t.Errorf("rawOutput = %v, want raw result text", resultFields["rawOutput"])
	}
	if resultFields["status"] != "completed" {
		t.Errorf("status = %v, want completed", resultFields["status"])
	}
}

func TestTokenToUpdate_RawInputFallbacks(t *testing.T) {
	cases := []struct {
		name string
		args string
		want any
	}{
		{"json object", `{"path":"a.go"}`, map[string]any{"path": "a.go"}},
		{"invalid json", "not-json", "not-json"},
		{"json scalar", "42", "42"},
		{"empty", "  ", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fields := decodeUpdateFields(t, TokenToUpdate(core.Token{
				Type: core.TokenTypeToolCall,
				ToolCall: core.ToolCall{
					ID:       "call_1",
					Function: core.ToolCallFunction{Name: "tool", Arguments: tc.args},
				},
			}))
			got, has := fields["rawInput"]
			if tc.want == nil {
				if has {
					t.Fatalf("rawInput = %v, want omitted", got)
				}
				return
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("rawInput = %v, want %v", got, tc.want)
			}
		})
	}
}

// Compile-time alignment: every user-visible core token maps to an ACP update.
func TestTokenToUpdate_Types(t *testing.T) {
	cases := map[string]string{
		core.TokenTypeText:       protocol.UpdateAgentMessageChunk,
		core.TokenTypeThinking:   protocol.UpdateAgentThoughtChunk,
		core.TokenTypeToolCall:   protocol.UpdateToolCall,
		core.TokenTypeToolResult: protocol.UpdateToolCallUpdate,
	}
	for tokenType, want := range cases {
		body := TokenToUpdate(core.Token{Type: tokenType, Content: "x"})
		got := body.SessionUpdate
		if len(body.Raw) > 0 {
			kind, _ := decodeUpdateFields(t, body)["sessionUpdate"].(string)
			got = kind
		}
		if got != want {
			t.Errorf("token type %s → %q, want %q", tokenType, got, want)
		}
	}
}

func decodeUpdateFields(t *testing.T, body protocol.SessionUpdateBody) map[string]any {
	t.Helper()
	if len(body.Raw) == 0 {
		t.Fatalf("update body has no Raw payload: %+v", body)
	}
	var fields map[string]any
	if err := json.Unmarshal(body.Raw, &fields); err != nil {
		t.Fatalf("unmarshal update raw: %v", err)
	}
	return fields
}
