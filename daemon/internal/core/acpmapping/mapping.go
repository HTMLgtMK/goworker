// Package acpmapping 是 runtime token 到 ACP wire 载荷的纯映射。
// live（stdio worker）与历史重放（plugins/agent）、主 ACP 前端
// （core/service/acp）三处共用这一份，避免字段语义漂移；包里不持有
// 任何 worker 实现状态，依赖方向只有 ai-core/ai-acp。
package acpmapping

import (
	"encoding/json"
	"strings"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
)

// TokenToUpdate 把结构化 runtime token 映射为 ACP session/update 的唯一映射。
// 文本/思考走 ContentBlock，工具调用/结果走 Raw 透传载荷。
func TokenToUpdate(token core.Token) protocol.SessionUpdateBody {
	switch token.Type {
	case core.TokenTypeThinking:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentThoughtChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	case core.TokenTypeToolCall:
		raw, ok := ToolCallRaw(token.ToolCall)
		if !ok {
			return protocol.SessionUpdateBody{}
		}
		return protocol.SessionUpdateBody{Raw: raw}
	case core.TokenTypeToolResult:
		raw, ok := ToolUpdateRaw(token.ToolCallID, token.Content)
		if !ok {
			return protocol.SessionUpdateBody{}
		}
		return protocol.SessionUpdateBody{Raw: raw}
	default:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentMessageChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	}
}

// acpToolCall 是 tool_call 的透传载荷。title 只放工具名，参数走 rawInput；
// 合法 JSON 对象原样内嵌，客户端按对象读取。
type acpToolCall struct {
	SessionUpdate string `json:"sessionUpdate"`
	ToolCallID    string `json:"toolCallId"`
	Title         string `json:"title,omitempty"`
	Status        string `json:"status,omitempty"`
	RawInput      any    `json:"rawInput,omitempty"`
}

// acpToolCallUpdate 是 tool_call_update 的透传载荷。输出走 rawOutput；title
// 不填，客户端更新已有调用时保留 tool_call 里的工具名。
type acpToolCallUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	ToolCallID    string `json:"toolCallId"`
	Status        string `json:"status,omitempty"`
	RawOutput     string `json:"rawOutput,omitempty"`
}

// ToolCallRaw 构造 tool_call 的 Raw 载荷。live 与历史重放共用这一份，
// 避免两条路径的字段语义漂移。
func ToolCallRaw(tc core.ToolCall) (json.RawMessage, bool) {
	data, err := json.Marshal(acpToolCall{
		SessionUpdate: protocol.UpdateToolCall,
		ToolCallID:    tc.ID,
		Title:         tc.Function.Name,
		Status:        "in_progress",
		RawInput:      rawInputValue(tc.Function.Arguments),
	})
	if err != nil {
		return nil, false
	}
	return data, true
}

// ToolUpdateRaw 构造 tool_call_update 的 Raw 载荷（status=completed，输出文本
// 走 rawOutput）。与 ToolCallRaw 同理，live 与历史重放共用。
func ToolUpdateRaw(toolCallID, output string) (json.RawMessage, bool) {
	data, err := json.Marshal(acpToolCallUpdate{
		SessionUpdate: protocol.UpdateToolCallUpdate,
		ToolCallID:    toolCallID,
		Status:        "completed",
		RawOutput:     output,
	})
	if err != nil {
		return nil, false
	}
	return data, true
}

// rawInputValue 把调用参数包装成客户端友好的形状：合法 JSON 对象内嵌为对象，
// 其余退化为字符串；空串省略字段。
func rawInputValue(args string) any {
	args = strings.TrimSpace(args)
	if args == "" {
		return nil
	}
	if json.Valid([]byte(args)) && strings.HasPrefix(args, "{") {
		return json.RawMessage(args)
	}
	return args
}
