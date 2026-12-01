// permission.go 是 HITL 与 ACP 两个世界之间的翻译层：把沙箱中间件抛出的
// hitl.InterruptRequest 译成 session/request_permission 的线上形状，再把用户
// 选中的 optionId 译回 hitl.Decision。
//
// 一次性授权与可持久化的永久授权并存。allow_always 仅在请求明确声明规则可生成、
// 持久化可用且作用域可信时呈现；客户端自报的外部工具 key 不构成可信作用域。
//
// 放在 model 包是因为两个 ACP 入口都要用它：主会话前端（core/service/acp 的
// FrontendHandler）与 task worker（service 的 acpWorker）。model 是两者共同依赖的层
// （且已持有 hitl.Decision 的装配点 FrontendContext.Decide）；放进任一个入口
// 都会让另一个反向依赖它。
package model

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/hitl"
)

// HITL 选项 id：协议内约定，也是 DecisionFromOption 的识别依据。
const (
	hitlOptionAllow       = "allow_once"
	hitlOptionAllowAlways = "allow_always"
	hitlOptionReject      = "reject_once"
	maxFeedbackBytes      = 64 * 1024
)

// PermissionAsker 是发起 ACP 授权请求所需的最小能力。dispatch.Reporter 天然
// 满足它（结构类型），所以这里不必依赖 ai-dispatch 包本身。
type PermissionAsker interface {
	RequestPermission(ctx context.Context, sessionID string, req protocol.PermissionRequest) (string, error)
}

// PermissionFromInterrupt 把一次 HITL 中断译成 ACP 授权请求。
// sessionID 由 RequestPermission 填进请求（这里留空，避免两处真相）。
//
// title 和 name 使用工具的 function name；参数和风险信息独立透传。
func PermissionFromInterrupt(req *hitl.InterruptRequest) protocol.PermissionRequest {
	options := []protocol.PermissionOption{
		{OptionID: hitlOptionAllow, Name: "Allow once", Kind: "allow_once"},
		{OptionID: hitlOptionReject, Name: "Reject", Kind: "reject_once"},
	}
	if !req.ForceHITL && (req.AllowAlways || req.AllowAlwaysKey != "") &&
		req.AllowAlwaysPersistable && req.AllowAlwaysScopeTrusted {
		options = append(options,
			protocol.PermissionOption{OptionID: hitlOptionAllowAlways, Name: "Allow always", Kind: "allow_always"},
		)
	}
	return protocol.PermissionRequest{
		ToolCall: protocol.ToolCallInfo{
			ToolCallID: req.ID,
			Title:      req.ToolName,
			Name:       req.ToolName,
			RawInput:   permissionRawInput(req),
			Meta:       permissionMeta(req),
		},
		Options: options,
	}
}

func permissionRawInput(req *hitl.InterruptRequest) json.RawMessage {
	if req.Command == "" {
		return nil
	}
	if req.ToolName != "bash" && json.Valid([]byte(req.Command)) {
		return json.RawMessage(req.Command)
	}
	// Marshaling a string or a map of strings cannot fail.
	var input any = req.Command
	if req.ToolName == "bash" {
		input = map[string]string{"command": req.Command}
	}
	encoded, _ := json.Marshal(input)
	return encoded
}

func permissionMeta(req *hitl.InterruptRequest) map[string]any {
	risk := make(map[string]string)
	if req.RiskReason != "" {
		risk["riskReason"] = req.RiskReason
	}
	if req.RiskLevel != "" {
		risk["riskLevel"] = req.RiskLevel
	}
	if len(risk) == 0 {
		return nil
	}
	return map[string]any{"goworker": risk}
}

// DecisionFromOption 把用户选中的 optionId 译回 hitl.Decision。
//
// 普通拒绝映射到 DecisionReject；带反馈的拒绝由 DecideViaACP 映射到
// DecisionRespond，让中间件中止工具调用并将反馈返回给模型。
//
// 未知 optionId 一律落到 reject：白名单式判断，新增选项忘了在这里登记时失败
// 方向是"拒绝"，不是"放行"。
//
// 这里必须返回明确的 DecisionType。hitl 中间件的 switch 没有 default 分支，
// 零值 DecisionType("") 会穿透全部 case 落到末尾的空 MiddlewareResponse，
// 也就是放行 —— 返回 hitl.Decision{} 等于批准执行。
func DecisionFromOption(interruptID, optionID string) hitl.Decision {
	switch optionID {
	case hitlOptionAllow:
		return hitl.Decision{InterruptID: interruptID, Type: hitl.DecisionApprove}
	case hitlOptionAllowAlways:
		return hitl.Decision{InterruptID: interruptID, Type: hitl.DecisionApproveAlways}
	default:
		return hitl.Decision{InterruptID: interruptID, Type: hitl.DecisionReject}
	}
}

// DecideViaACP 把 ACP 提交方包装成 FrontendContext.Decide 需要的回调形状。
//
// 等待窗口以请求的 ExpiresAt 为界（缺失时用 hitl.DefaultTimeout）：沙箱中间件
// 到点就自行判拒，若这里还挂着等一个永远不来的应答，每超时一次就多一个悬挂的
// goroutine 和 pending 表项。用同一个截止时间主动收口，两边同时结束。
//
// 出错即拒绝：ctx 结束（连接断开/session 取消）、超时、对端应答异常，一律 reject，
// 绝不因为"问不到人"就默认放行 —— 这是 HITL 唯一不可让步的默认值方向。
func DecideViaACP(ctx context.Context, asker PermissionAsker, sessionID string) func(*hitl.InterruptRequest) hitl.Decision {
	return func(req *hitl.InterruptRequest) hitl.Decision {
		timeout := hitl.DefaultTimeout
		if !req.ExpiresAt.IsZero() {
			if remaining := time.Until(req.ExpiresAt); remaining > 0 {
				timeout = remaining
			} else {
				// 已经过期：中间件那边同样会立即判拒，不必再问。
				return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
			}
		}
		askCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		permission := PermissionFromInterrupt(req)
		if structured, ok := asker.(interface {
			RequestPermissionResponse(context.Context, string, protocol.PermissionRequest) (protocol.PermissionResponse, error)
		}); ok {
			response, err := structured.RequestPermissionResponse(askCtx, sessionID, permission)
			if err != nil || response.Outcome.Outcome != "selected" {
				return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
			}
			if response.Outcome.Content != nil {
				content := *response.Outcome.Content
				if response.Outcome.OptionID != hitlOptionReject || len(content) > maxFeedbackBytes || strings.TrimSpace(content) == "" {
					return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
				}
				return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionRespond, Message: content}
			}
			return DecisionFromOption(req.ID, response.Outcome.OptionID)
		}
		optionID, err := asker.RequestPermission(askCtx, sessionID, permission)
		if err != nil {
			return hitl.Decision{InterruptID: req.ID, Type: hitl.DecisionReject}
		}
		return DecisionFromOption(req.ID, optionID)
	}
}
