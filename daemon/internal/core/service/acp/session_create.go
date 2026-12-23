package acp

import (
	"encoding/json"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func sessionCreateDraft(req protocol.NewSessionRequest) (agentcontrol.SessionDraft, bool, error) {
	var draft agentcontrol.SessionDraft
	raw, present := req.Meta[xgwprotocol.SessionCreateCapabilityKey]
	if present {
		var options xgwprotocol.SessionCreateOptions
		if err := json.Unmarshal(raw, &options); err != nil || options.Version != xgwprotocol.SessionCreateVersion || (options.ApprovalMode != "manual" && options.ApprovalMode != "accept_edits" && options.ApprovalMode != "auto") {
			return agentcontrol.SessionDraft{}, true, &protocol.RPCError{Code: -32602, Message: "invalid x-goworker.session-create: expected version 1 and approvalMode manual, accept_edits, or auto"}
		}
		draft.ApprovalMode = session.ApprovalMode(options.ApprovalMode)
	}
	// An optional greeting may be missing, expired, or from an unsupported
	// client version. It must never prevent the real conversation from starting.
	if raw, ok := req.Meta[xgwprotocol.SessionGreetingKey]; ok {
		var options xgwprotocol.XSessionGreetingOptions
		if json.Unmarshal(raw, &options) == nil && options.Version == xgwprotocol.SessionGreetingVersion && len(options.GreetingID) <= 128 {
			draft.GreetingID = options.GreetingID
		}
	}
	return draft, present, nil
}
