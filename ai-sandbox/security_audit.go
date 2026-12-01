package sandbox

import "time"

// SecurityAuditEntry deliberately excludes commands, arguments and reviewer context.
// Legacy AuditEntry remains available to callers that explicitly record commands.
type SecurityAuditEntry struct {
	Timestamp    time.Time `json:"timestamp"`
	SessionID    string    `json:"session_id,omitempty"`
	RunID        string    `json:"run_id,omitempty"`
	ToolCallID   string    `json:"tool_call_id,omitempty"`
	ToolName     string    `json:"tool_name,omitempty"`
	ApprovalMode string    `json:"approval_mode,omitempty"`
	RiskLevel    string    `json:"risk_level,omitempty"`
	Effects      []string  `json:"effects,omitempty"`
	Source       string    `json:"source,omitempty"`
	ReasonCode   string    `json:"reason_code,omitempty"`
	Decision     string    `json:"decision,omitempty"`
	UserDecision string    `json:"user_decision,omitempty"`
	Outcome      string    `json:"outcome,omitempty"`
	DurationMS   int64     `json:"duration_ms,omitempty"`
}
