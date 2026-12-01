package sandbox

import (
	"errors"
	"fmt"
	"strings"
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

	assessment, err := assessRequest(request, snapshot)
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

	if request.TrustedCapability.forceHuman {
		if snapshot.approvalMode == ApprovalModeAuto {
			outcome.Decision = EngineDeny
			outcome.ReasonCode = "force_human_auto_denied"
			return outcome, nil
		}
		outcome.Decision = EngineAsk
		outcome.ReasonCode = "force_human_required"
		return outcome, nil
	}

	assessment.Level = level
	outcome.Assessment = assessment
	if matchesSessionResourceGrant(request, assessment, snapshot) {
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "session_resource_grant"
		return outcome, nil
	}
	if snapshot.approvalMode == ApprovalModeAcceptEdits && isAcceptEditsWorkspaceEdit(request, assessment) {
		outcome.Decision = EngineAllow
		outcome.ReasonCode = "accept_edits_workspace_edit"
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

func assessRequest(request Request, snapshot PolicySnapshot) (RiskAssessment, error) {
	if request.ToolName == "bash" {
		config := cloneConfig(&snapshot.config)
		// The legacy off bypass is limited to the old API. The new engine still
		// assesses requests under its own session policy.
		if config.Mode == ModeOff {
			config.Mode = ModeNormal
		}
		return Assess(request.Command, &config), nil
	}

	capability := request.TrustedCapability
	assessment := RiskAssessment{
		Level:      capability.risk,
		Effects:    capability.effects,
		Source:     SourceClassifier,
		Confidence: 1,
	}
	declaredRisk, err := ParseRiskLevel(strings.TrimSpace(request.DeclaredMetadata[ToolMetadataRiskLevel]))
	if err != nil {
		assessment.Level = RiskUnclassified
		assessment.Source = SourceUnclassified
		assessment.Confidence = 0
		assessment.Reasons = []Reason{{Code: "unclassified_metadata", Detail: "missing or invalid external tool risk declaration"}}
	} else {
		// Tool metadata may increase scrutiny, never reduce host-assessed risk or
		// grant trusted identity, effects, scope, or persistent authorization.
		assessment.Level = maxLevel(assessment.Level, declaredRisk)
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
