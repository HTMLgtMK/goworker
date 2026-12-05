package sandbox

import (
	"errors"
	"fmt"
)

// Engine is a stateless, host-agnostic security decision engine.
type Engine struct{}

func NewEngine() *Engine { return &Engine{} }

// EngineOutcome contains a deterministic decision and its assessment. Review is a
// routing result only; this package never invokes a model or human responder.
type EngineOutcome struct {
	Decision   EngineDecision
	Assessment RiskAssessment
	ReasonCode string
}

// Decide validates the request, assesses its risk, and applies non-overridable
// boundaries before routing the request by its session approval mode.
func (e *Engine) Decide(request Request, snapshot PolicySnapshot) (EngineOutcome, error) {
	if err := request.Validate(snapshot); err != nil {
		var scopeErr *targetScopeError
		if errors.As(err, &scopeErr) {
			return EngineOutcome{Decision: EngineDeny, ReasonCode: scopeErr.code}, nil
		}
		return EngineOutcome{}, err
	}

	declared := NormalizeToolMetadata(request.DeclaredMetadata)
	assessment, err := assessRequest(request, snapshot, declared)
	if err != nil {
		return EngineOutcome{}, err
	}
	assessment = cloneAssessment(assessment)
	outcome := EngineOutcome{Assessment: assessment}

	if assessment.HardDeny {
		outcome.Decision = EngineDeny
		outcome.ReasonCode = firstReasonCode(assessment.Reasons, "hard_deny")
		return outcome, nil
	}

	level := maxLevel(assessment.Level, floorByEffects(assessment.Effects))
	outcome.Assessment.Level = level

	config := snapshot.config
	guardConfig := config
	if config.ReadOnly {
		guardConfig.Mode = ModeReadOnly
	}
	if isLegacyHardRestriction(guardConfig.Mode) {
		if request.DeclaredTool {
			outcome.Decision = EngineDeny
			outcome.ReasonCode = "legacy_mode_deny"
			return outcome, nil
		}
		legacy := NewPolicy(&guardConfig).Decide(
			CommandRequest{Command: request.Command},
			&guardConfig,
			assessment,
		)
		if legacy.Decision == DecisionDeny {
			outcome.Decision = EngineDeny
			outcome.ReasonCode = "legacy_mode_deny"
			return outcome, nil
		}
	}

	if request.TrustedCapability.forceHuman || declared.ForceHITL ||
		(declared.RequiresPermission && snapshot.approvalMode != ApprovalModeAuto && snapshot.approvalMode != ApprovalModeAcceptEdits) {
		if snapshot.approvalMode == ApprovalModeAuto {
			outcome.Decision = EngineDeny
			outcome.ReasonCode = "force_human_auto_denied"
			return outcome, nil
		}
		outcome.Decision = EngineAsk
		outcome.ReasonCode = "force_human_required"
		if declared.RequiresPermission && !declared.ForceHITL && !request.TrustedCapability.forceHuman {
			outcome.ReasonCode = "declared_permission_required"
		}
		return outcome, nil
	}

	assessment.Level = level
	outcome.Assessment = assessment
	if snapshot.approvalMode == ApprovalModeAcceptEdits && hasSensitiveFileWrite(request) {
		outcome.Assessment.Reasons = append([]Reason{{Code: "sensitive_file_requires_approval", Detail: "sensitive file write requires human approval"}}, outcome.Assessment.Reasons...)
		outcome.Decision = EngineAsk
		outcome.ReasonCode = "sensitive_file_requires_approval"
		return outcome, nil
	}
	if matchesSessionCommandGrant(request, assessment, level, snapshot) {
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "session_command_grant"
		return outcome, nil
	}
	if matchesSessionResourceGrant(request, assessment, snapshot) {
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "session_resource_grant"
		return outcome, nil
	}
	if snapshot.approvalMode == ApprovalModeAcceptEdits {
		if request.ToolName == "bash" && !isCommandScopeBounded(request.Command) {
			if level <= snapshot.config.ReviewerRisk.Max {
				outcome.Decision = EngineReview
				outcome.ReasonCode = "complex_command_requires_approval"
				return outcome, nil
			}
			outcome.Decision = EngineAsk
			outcome.ReasonCode = "above_reviewer_max_risk"
			return outcome, nil
		}
		if level < snapshot.config.ReviewerRisk.Min {
			outcome.Decision = EngineAllow
			outcome.ReasonCode = "deterministic_low_risk"
			return outcome, nil
		}
		if level <= snapshot.config.ReviewerRisk.Max {
			outcome.Decision = EngineReview
			outcome.ReasonCode = "accept_edits_reviewer_required"
			return outcome, nil
		}
		outcome.Decision = EngineAsk
		outcome.ReasonCode = "above_reviewer_max_risk"
		return outcome, nil
	}
	if request.ToolName == "bash" && !isCommandScopeBounded(request.Command) {
		if snapshot.approvalMode == ApprovalModeAuto {
			outcome.Decision = EngineReview
		} else {
			outcome.Decision = EngineAsk
		}
		outcome.ReasonCode = "complex_command_requires_approval"
		return outcome, nil
	}
	if level <= RiskLow {
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "deterministic_low_risk"
		return outcome, nil
	}

	switch snapshot.approvalMode {
	case ApprovalModeAuto:
		outcome.Decision = EngineReview
		outcome.ReasonCode = "auto_review_required"
	case ApprovalModeManual, ApprovalModeAcceptEdits:
		outcome.Decision = EngineAsk
		outcome.ReasonCode = "approval_required"
	default:
		return EngineOutcome{}, fmt.Errorf("sandbox: invalid approval mode %q", snapshot.approvalMode)
	}
	return outcome, nil
}

func matchesSessionCommandGrant(request Request, assessment RiskAssessment, level RiskLevel, snapshot PolicySnapshot) bool {
	if request.ToolName != "bash" || !isCommandGrantBounded(request.Command) {
		return false
	}
	tokens := mainTokens(request.Command)
	if len(tokens) == 0 {
		return false
	}
	for _, rule := range snapshot.rules {
		if rule.Scope != "command_tokens" || rule.ToolIdentity != "bash" || len(rule.CommandTokens) == 0 || rule.Effects == 0 {
			continue
		}
		if !tokensMatch(tokens, rule.CommandTokens) || level > rule.MaxRisk {
			continue
		}
		if assessment.Effects&^rule.Effects != 0 {
			continue
		}
		return true
	}
	return false
}

// ResolveReview lets a strict reviewer verdict affect only a request the policy
// engine independently routed for review. All other deterministic decisions win.
func (e *Engine) ResolveReview(request Request, snapshot PolicySnapshot, verdict ReviewVerdict) (EngineOutcome, error) {
	outcome, err := e.Decide(request, snapshot)
	if err != nil || outcome.Decision != EngineReview {
		return outcome, err
	}

	switch verdict {
	case ReviewVerdictAllow:
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "reviewer_allow"
	case ReviewVerdictDeny:
		outcome.Decision = EngineDeny
		outcome.ReasonCode = "reviewer_deny"
	case ReviewVerdictUncertain:
		outcome.Decision = EngineDeny
		outcome.ReasonCode = "reviewer_uncertain"
	default:
		outcome.Decision = EngineDeny
		outcome.ReasonCode = "reviewer_invalid_verdict"
	}
	return outcome, nil
}

func assessRequest(request Request, snapshot PolicySnapshot, declared ToolPolicyMetadata) (RiskAssessment, error) {
	if request.ToolName == "bash" {
		config := cloneConfig(&snapshot.config)
		// The legacy off bypass is limited to the old API. The new engine still
		// assesses requests under its own session policy.
		if config.Mode == ModeOff {
			config.Mode = ModeNormal
		}
		return Assess(request.Command, &config), nil
	}

	if request.DeclaredTool {
		if snapshot.approvalMode != ApprovalModeAcceptEdits || !declared.RiskLevelValid || declared.RiskLevel == RiskUnclassified {
			return RiskAssessment{
				Level: RiskUnclassified, Source: SourceUnclassified,
				Reasons: []Reason{{Code: "unclassified_tool", Detail: "external tool has no valid host-attested risk or scope"}},
			}, nil
		}
		return RiskAssessment{
			Level: declared.RiskLevel, Source: SourceUnclassified,
			Reasons: []Reason{{Code: "declared_tool_risk", Detail: "risk from declared external tool metadata"}},
		}, nil
	}

	capability := request.TrustedCapability
	assessment := RiskAssessment{
		Level:      capability.risk,
		Effects:    capability.effects,
		Source:     SourceClassifier,
		Confidence: 1,
	}
	if !declared.RiskLevelValid || declared.RiskLevel == RiskUnclassified {
		assessment.Level = RiskUnclassified
		assessment.Source = SourceUnclassified
		assessment.Confidence = 0
		assessment.Reasons = []Reason{{Code: "unclassified_metadata", Detail: "missing or invalid external tool risk declaration"}}
	} else {
		// External declarations can increase scrutiny but never grant host capabilities.
		assessment.Level = maxLevel(assessment.Level, declared.RiskLevel)
		assessment.Reasons = []Reason{{Code: "trusted_tool_assessment", Detail: "risk bounded by host capability and tool declaration"}}
	}
	assessment.HardDeny = capability.hardDeny
	if capability.hardDeny {
		assessment.Reasons = append(assessment.Reasons, Reason{Code: "host_tool_hard_deny", Detail: "host policy denies this tool"})
	}
	assessment = assessResourceOperations(request, assessment)
	return assessment, nil
}

func isLegacyHardRestriction(mode Mode) bool {
	return mode == ModeStrict || mode == ModeReadOnly
}

func cloneAssessment(assessment RiskAssessment) RiskAssessment {
	assessment.Reasons = append([]Reason(nil), assessment.Reasons...)
	return assessment
}

func firstReasonCode(reasons []Reason, fallback string) string {
	for _, reason := range reasons {
		if reason.Code != "" {
			return reason.Code
		}
	}
	return fallback
}
