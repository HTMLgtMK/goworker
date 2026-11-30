package acp

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-core/core"
	"github.com/tinguo/goworker/daemon/internal/core/model"
)

// Domain-to-wire mapping for ACP session summaries, updates, modes, tokens, and commands.

// SessionInfoFromDomain 把 daemon 会话摘要映射为 wire SessionInfo。domain 的
// Active 是业务标记，不进 wire DTO（ACP SessionInfo 保持纯协议语义）；三态
// State 直接透传（Plan A3/定案需求 #3，active/idle/archived，omitempty——
// 判定与取值语义归 plugin 清单方，mapping 只做形状搬运）。
func SessionInfoFromDomain(info model.SessionSummary) protocol.SessionInfo {
	return protocol.SessionInfo{
		SessionID:    info.SessionID,
		Cwd:          info.Cwd,
		Title:        info.Title,
		TitleVersion: info.TitleVersion,
		UpdatedAt:    info.UpdatedAt,
		State:        info.State,
	}
}

// SessionModeStateFromDomain 把 daemon 模式状态映射为 wire 模式状态；nil 进 nil 出。
func SessionModeStateFromDomain(state *model.SessionModeState) *protocol.SessionModeState {
	if state == nil {
		return nil
	}
	modes := make([]protocol.SessionMode, 0, len(state.AvailableModes))
	for _, mode := range state.AvailableModes {
		modes = append(modes, protocol.SessionMode{
			ID:          mode.ID,
			Name:        mode.Name,
			Description: mode.Description,
		})
	}
	return &protocol.SessionModeState{
		CurrentModeID:  state.CurrentModeID,
		AvailableModes: modes,
	}
}

// SessionUpdateFromDomain 把 daemon 会话更新事件映射为 wire 更新载荷；Raw 透传
// 不重组，扩展字段不丢信息。
func SessionUpdateFromDomain(update model.SessionUpdate) protocol.SessionUpdateBody {
	body := protocol.SessionUpdateBody{
		SessionUpdate: update.Kind,
		ToolCallID:    update.ToolCallID,
		Title:         update.Title,
		Status:        update.Status,
		Raw:           append(json.RawMessage(nil), update.Raw...),
	}
	if update.Content != nil {
		body.Content = &protocol.ContentBlock{
			Type: update.Content.Type,
			Text: update.Content.Text,
		}
	}
	return body
}

// TokenToUpdate 把 agent 运行时 token 流映射为 ACP session/update。
func TokenToUpdate(token core.Token) protocol.SessionUpdateBody {
	switch token.Type {
	case core.TokenTypeThinking:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentThoughtChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	case core.TokenTypeToolCall:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateToolCall,
			ToolCallID:    token.ToolCall.ID,
			Title:         token.Content,
			Status:        "pending",
		}
	case core.TokenTypeToolResult:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateToolCallUpdate,
			ToolCallID:    token.ToolCallID,
			Title:         token.Content,
			Status:        "completed",
		}
	default:
		return protocol.SessionUpdateBody{
			SessionUpdate: protocol.UpdateAgentMessageChunk,
			Content:       &protocol.ContentBlock{Type: "text", Text: token.Content},
		}
	}
}

// availableCommandsUpdate 是 ACP available_commands_update 的透传载荷，
// 供前端 chat 面板做 slash command 补全。整体经 Raw 透传，不重组。
type availableCommandsUpdate struct {
	SessionUpdate     string     `json:"sessionUpdate"` // 固定 "available_commands_update"
	AvailableCommands []XCommand `json:"availableCommands"`
}

// availableCommandsFromDomain 是 slash command 清单唯一映射入口。
// 别名展开为独立条目（description 标注 alias of /xxx），name 不带前导 /，
// source 固定为 daemon。x-goworker/commands/list 与 available_commands_update 共用。
func availableCommandsFromDomain(cmds []model.Command) []XCommand {
	out := make([]XCommand, 0, len(cmds))
	for _, cmd := range cmds {
		out = append(out, XCommand{
			Name:        strings.TrimPrefix(cmd.Name, "/"),
			Description: cmd.Description,
			Source:      "daemon",
		})
		for _, alias := range cmd.Aliases {
			out = append(out, XCommand{
				Name:        strings.TrimPrefix(alias, "/"),
				Description: fmt.Sprintf("(alias of %s)", cmd.Name),
				Source:      "daemon",
			})
		}
	}
	return out
}

// availableCommandsUpdateBody 从命令清单构建完整透传载荷。
// 空清单也照发（清空旧状态）。
func availableCommandsUpdateBody(cmds []model.Command) protocol.SessionUpdateBody {
	data, err := json.Marshal(availableCommandsUpdate{
		SessionUpdate:     protocol.UpdateAvailableCommands,
		AvailableCommands: availableCommandsFromDomain(cmds),
	})
	if err != nil {
		// 这些字段都是字符串/切片，json.Marshal 不会失败；真失败就跳过本次下发。
		return protocol.SessionUpdateBody{}
	}
	return protocol.SessionUpdateBody{Raw: data}
}
