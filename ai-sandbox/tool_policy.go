package sandbox

import "strings"

const (
	ToolMetadataRiskLevel          = "risk_level"
	ToolMetadataRequiresPermission = "requires_permission"
	ToolMetadataAllowAlwaysKey     = "allow_always_key"
)

// ToolPolicyMetadata 是注册工具提供方声明的归一结果，不代表资源授权或能力证明。
// 其中的 allow_always_key 只能作为声明值；持久授权能力必须由宿主单独绑定。
type ToolPolicyMetadata struct {
	RiskLevel          RiskLevel
	RiskLevelValid     bool
	RequiresPermission bool
	AllowAlwaysKey     string
	ForceHITL          bool
	ParseReason        string
}

// NormalizeToolMetadata 把工具 metadata 归一为 fail-closed 的内部策略声明。
func NormalizeToolMetadata(metadata map[string]string) ToolPolicyMetadata {
	result := ToolPolicyMetadata{RiskLevel: RiskUnclassified}
	if metadata == nil {
		result.ParseReason = "missing risk_level"
		return result
	}

	risk, exists := metadata[ToolMetadataRiskLevel]
	parsed, err := ParseRiskLevel(strings.TrimSpace(risk))
	if err != nil {
		if exists {
			result.ParseReason = "invalid risk_level"
		} else {
			result.ParseReason = "missing risk_level"
		}
	} else {
		result.RiskLevel = parsed
		result.RiskLevelValid = true
	}
	if result.ParseReason == "" && !exists {
		result.ParseReason = "missing risk_level"
	}

	if strings.EqualFold(metadata[ToolMetadataRequiresPermission], "true") {
		result.RequiresPermission = true
	}
	result.AllowAlwaysKey = strings.TrimSpace(metadata[ToolMetadataAllowAlwaysKey])
	if strings.EqualFold(metadata["permission_policy"], "always_hitl") {
		result.RequiresPermission = true
		result.ForceHITL = true
		if result.ParseReason == "" {
			result.ParseReason = "permission_policy=always_hitl"
		}
	}
	return result
}
