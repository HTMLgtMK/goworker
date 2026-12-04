package acp

import (
	"encoding/json"

	"github.com/tinguo/goworker/ai-acp/protocol"
	"github.com/tinguo/goworker/ai-runtime/session"
	"github.com/tinguo/goworker/daemon/internal/agentcontrol"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

func sessionCreateDraft(req protocol.NewSessionRequest) (agentcontrol.SessionDraft, bool, error) {
	raw, present := req.Meta[xgwprotocol.SessionCreateCapabilityKey]
	if !present {
		return agentcontrol.SessionDraft{}, false, nil
	}
	var options xgwprotocol.SessionCreateOptions
	if err := json.Unmarshal(raw, &options); err != nil || options.Version != xgwprotocol.SessionCreateVersion || (options.ApprovalMode != "manual" && options.ApprovalMode != "accept_edits" && options.ApprovalMode != "auto") {
		return agentcontrol.SessionDraft{}, true, &protocol.RPCError{Code: -32602, Message: "invalid x-goworker.session-create: expected version 1 and approvalMode manual, accept_edits, or auto"}
	}
	return agentcontrol.SessionDraft{ApprovalMode: session.ApprovalMode(options.ApprovalMode)}, true, nil
}
