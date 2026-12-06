package acp

import (
	"context"
	"encoding/json"

	"github.com/tinguo/goworker/ai-runtime/session"
	xgwprotocol "github.com/tinguo/goworker/daemon/xgoworker/protocol"
)

// defaultApprovalModeSource shares the same resolver used when creating a session.
type defaultApprovalModeSource interface {
	DefaultApprovalMode() (session.ApprovalMode, error)
}

type defaultApprovalModeWriter interface {
	DefaultApprovalModeWriteAvailable() bool
	SetDefaultApprovalMode(session.ApprovalMode) (session.ApprovalMode, error)
}

func (h *FrontendHandler) xgwSessionDefaultsSet(_ context.Context, raw json.RawMessage) (any, error) {
	const method = xgwprotocol.MethodSessionDefaultsSet
	writer, ok := h.sessions.(defaultApprovalModeWriter)
	if !h.providerWriteAllowed || !ok || !writer.DefaultApprovalModeWriteAvailable() {
		return nil, xgwNotAvailableError(method)
	}
	var params xgwprotocol.XSessionDefaultsSetParams
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, xgwError("%s: invalid parameters", method)
	}
	if err := params.Validate(); err != nil {
		return nil, xgwError("%s: approvalMode must be manual, accept_edits, or auto", method)
	}
	mode, err := writer.SetDefaultApprovalMode(session.ApprovalMode(params.ApprovalMode))
	if err != nil || (mode != session.ApprovalModeManual && mode != session.ApprovalModeAcceptEdits && mode != session.ApprovalModeAuto) {
		return nil, xgwError("%s: session defaults update failed", method)
	}
	return xgwprotocol.XSessionDefaultsSetResult{ApprovalMode: xgwprotocol.SessionApprovalMode(mode)}, nil
}

func (h *FrontendHandler) xgwSessionDefaultsGet(_ context.Context, _ json.RawMessage) (any, error) {
	source, ok := h.sessions.(defaultApprovalModeSource)
	if !ok {
		return nil, xgwNotAvailableError(xgwprotocol.MethodSessionDefaultsGet)
	}
	mode, err := source.DefaultApprovalMode()
	if err != nil || (mode != session.ApprovalModeManual && mode != session.ApprovalModeAcceptEdits && mode != session.ApprovalModeAuto) {
		return nil, xgwError("%s: session defaults unavailable", xgwprotocol.MethodSessionDefaultsGet)
	}
	return xgwprotocol.XSessionDefaultsGetResult{ApprovalMode: xgwprotocol.SessionApprovalMode(mode)}, nil
}
