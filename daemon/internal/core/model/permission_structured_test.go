package model

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/tinguo/goworker/ai-runtime/hitl"
)

func TestPermissionFromInterruptStructuredWire(t *testing.T) {
	tests := []struct {
		name      string
		request   hitl.InterruptRequest
		wantInput any
		wantTitle string
		wantMeta  map[string]any
	}{
		{
			name:      "bash command stays text even when valid JSON",
			request:   hitl.InterruptRequest{ID: "req-1", ToolName: "bash", Command: "123", RiskReason: "review command", RiskLevel: "high"},
			wantInput: map[string]any{"command": "123"},
			wantTitle: "bash",
			wantMeta:  map[string]any{"goworker": map[string]any{"riskReason": "review command", "riskLevel": "high"}},
		},
		{
			name:      "device tool JSON object",
			request:   hitl.InterruptRequest{ID: "req-2", ToolName: "sys_notify", Command: `{"message":"hello","count":12345678901234567890}`, RiskReason: "external tool"},
			wantInput: map[string]any{"message": "hello", "count": json.Number("12345678901234567890")},
			wantTitle: "sys_notify",
			wantMeta:  map[string]any{"goworker": map[string]any{"riskReason": "external tool"}},
		},
		{
			name:      "invalid JSON preserved as string",
			request:   hitl.InterruptRequest{ID: "req-3", ToolName: "mcp_tool", Command: "not json"},
			wantInput: "not json",
			wantTitle: "mcp_tool",
		},
		{
			name:      "missing input and risk omitted",
			request:   hitl.InterruptRequest{ID: "req-4", ToolName: "mcp_tool"},
			wantTitle: "mcp_tool",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := json.Marshal(PermissionFromInterrupt(&tt.request))
			if err != nil {
				t.Fatal(err)
			}
			var decoded struct {
				ToolCall map[string]any `json:"toolCall"`
			}
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.UseNumber()
			if err := decoder.Decode(&decoded); err != nil {
				t.Fatal(err)
			}
			toolCall := decoded.ToolCall
			if toolCall["toolCallId"] != tt.request.ID || toolCall["name"] != tt.request.ToolName || toolCall["title"] != tt.wantTitle {
				t.Errorf("toolCall identity/title = %#v", toolCall)
			}
			if !reflect.DeepEqual(toolCall["rawInput"], tt.wantInput) {
				t.Errorf("rawInput = %#v, want %#v", toolCall["rawInput"], tt.wantInput)
			}
			if !reflect.DeepEqual(toolCall["_meta"], any(tt.wantMeta)) && !(toolCall["_meta"] == nil && tt.wantMeta == nil) {
				t.Errorf("_meta = %#v, want %#v", toolCall["_meta"], tt.wantMeta)
			}
		})
	}
}
