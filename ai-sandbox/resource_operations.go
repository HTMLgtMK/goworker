package sandbox

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
)

// NewPublicNetworkOriginScope records a host-side assertion that this origin is
// approved for public egress. The host must resolve and re-check the destination at
// execution time; this package cannot prevent DNS rebinding or enforce network policy.
func NewPublicNetworkOriginScope(origin string) (TargetScope, error) {
	scope, err := NewNetworkOriginScope(origin)
	if err != nil {
		return TargetScope{}, err
	}
	if !isEligiblePublicHost(scope.host) {
		return TargetScope{}, fmt.Errorf("sandbox: public network scope cannot target a local or non-routable host")
	}
	scope.public = true
	return scope, nil
}

// WithTrustedFileOperations declares operations attested by the host adapter. The
// adapter must bind each declaration to the exact arguments used during execution.
func WithTrustedFileOperations(operations ...FileOperation) TrustedCapabilityOption {
	copy := append([]FileOperation(nil), operations...)
	return func(capability *TrustedToolCapability) {
		capability.fileOperations = append([]FileOperation(nil), copy...)
	}
}

// WithTrustedNetworkMethods declares methods attested by the host adapter. The host
// must enforce the method and public-egress checks again when performing the request.
func WithTrustedNetworkMethods(methods ...HTTPMethod) TrustedCapabilityOption {
	copy := append([]HTTPMethod(nil), methods...)
	return func(capability *TrustedToolCapability) {
		capability.networkMethods = append([]HTTPMethod(nil), copy...)
	}
}

// NewSessionResourceScope constructs a typed resource grant. Scope validity and
// operation matching are checked again when the policy snapshot is evaluated.
func NewSessionResourceScope(scope TargetScope, fileOperations []FileOperation, networkMethods []HTTPMethod) (SessionResourceScope, error) {
	if _, err := scope.key(); err != nil {
		return SessionResourceScope{}, err
	}
	resourceScope := SessionResourceScope{
		Scope:          scope,
		FileOperations: append([]FileOperation(nil), fileOperations...),
		NetworkMethods: append([]HTTPMethod(nil), networkMethods...),
	}
	if err := validateSessionResourceScope(resourceScope); err != nil {
		return SessionResourceScope{}, err
	}
	return resourceScope, nil
}

func sessionResourceEffectsMatch(effects Effects, scope SessionResourceScope) bool {
	if scope.Scope.kind == TargetNetworkURL {
		return effects.Has(EffectNetwork)
	}
	for _, operation := range scope.FileOperations {
		if operation == FileOperationRead && !effects.Has(EffectFileRead) {
			return false
		}
		if operation != FileOperationRead && !effects.Has(EffectFileWrite) {
			return false
		}
		if requiresDestructiveEffect(operation) && !effects.Has(EffectDestructive) {
			return false
		}
	}
	return true
}

func validateCapabilityOperations(capability TrustedToolCapability) error {
	for _, operation := range capability.fileOperations {
		if !validFileOperation(operation) {
			return fmt.Errorf("sandbox: invalid trusted file operation %q", operation)
		}
		if !capability.scope.hasKind(TargetFilePath) {
			return fmt.Errorf("sandbox: trusted file operations require a filesystem scope")
		}
		if operation == FileOperationRead {
			if !capability.effects.Has(EffectFileRead) {
				return fmt.Errorf("sandbox: trusted file read operation requires file-read effects")
			}
			continue
		}
		if !capability.effects.Has(EffectFileWrite) {
			return fmt.Errorf("sandbox: trusted file write operations require file-write effects")
		}
		if requiresDestructiveEffect(operation) && !capability.effects.Has(EffectDestructive) {
			return fmt.Errorf("sandbox: destructive file operations require destructive effects")
		}
	}
	for _, method := range capability.networkMethods {
		if !validHTTPMethod(method) {
			return fmt.Errorf("sandbox: invalid trusted network method %q", method)
		}
		if !capability.effects.Has(EffectNetwork) || !capability.scope.hasKind(TargetNetworkURL) {
			return fmt.Errorf("sandbox: trusted network methods require network effects and scope")
		}
	}
	return nil
}

func validateSessionResourceScope(scope SessionResourceScope) error {
	if _, err := scope.Scope.key(); err != nil {
		return err
	}
	if scope.Scope.kind == TargetFilePath {
		if len(scope.FileOperations) == 0 || len(scope.NetworkMethods) != 0 {
			return fmt.Errorf("sandbox: filesystem grant requires file operations only")
		}
		for _, operation := range scope.FileOperations {
			if !validFileOperation(operation) {
				return fmt.Errorf("sandbox: invalid session file operation %q", operation)
			}
		}
		return nil
	}
	if len(scope.NetworkMethods) == 0 || len(scope.FileOperations) != 0 {
		return fmt.Errorf("sandbox: network grant requires network methods only")
	}
	for _, method := range scope.NetworkMethods {
		if !validHTTPMethod(method) {
			return fmt.Errorf("sandbox: invalid session network method %q", method)
		}
	}
	return nil
}

func validFileOperation(operation FileOperation) bool {
	switch operation {
	case FileOperationRead, FileOperationCreate, FileOperationModify, FileOperationDelete, FileOperationMove, FileOperationChmod:
		return true
	default:
		return false
	}
}

func validHTTPMethod(method HTTPMethod) bool {
	switch method {
	case HTTPMethodGET, HTTPMethodHEAD, HTTPMethodPOST, HTTPMethodPUT, HTTPMethodPATCH, HTTPMethodDELETE, HTTPMethodOPTIONS, HTTPMethodCONNECT, HTTPMethodTRACE:
		return true
	default:
		return false
	}
}

func requiresDestructiveEffect(operation FileOperation) bool {
	return operation == FileOperationDelete || operation == FileOperationMove || operation == FileOperationChmod
}

func isEligiblePublicHost(host string) bool {
	if address := net.ParseIP(host); address != nil {
		if ipv4 := address.To4(); ipv4 != nil {
			address = ipv4
		}
		return !address.IsPrivate() && !address.IsLoopback() && !address.IsLinkLocalUnicast() &&
			!address.IsLinkLocalMulticast() && !address.IsUnspecified() && !address.IsMulticast()
	}
	for _, suffix := range []string{".localhost", ".local", ".internal"} {
		if host == strings.TrimPrefix(suffix, ".") || strings.HasSuffix(host, suffix) {
			return false
		}
	}
	return strings.Contains(host, ".")
}

func assessResourceOperations(request Request, assessment RiskAssessment) RiskAssessment {
	capability := request.TrustedCapability
	for _, target := range request.Targets {
		switch target.Kind {
		case TargetFilePath:
			if target.Method != "" || (target.Operation == FileOperationMove) != (target.SecondaryValue != "") || !containsFileOperation(capability.fileOperations, target.Operation) || !validFileOperation(target.Operation) || !fileOperationEffectsMatch(capability.effects, target.Operation) {
				detail := "file operation is missing, unsupported, or not host-declared"
				if !capability.effects.Has(EffectFileWrite) {
					return markResourceUnclassified(assessment, "file_operation_unverified", detail)
				}
				assessment.Level = maxLevel(assessment.Level, RiskMedium)
				assessment.Reasons = append(assessment.Reasons, Reason{Code: "file_operation_unverified", Detail: detail})
				continue
			}
			if requiresDestructiveEffect(target.Operation) {
				assessment.Level = maxLevel(assessment.Level, RiskElevated)
				assessment.Effects = assessment.Effects.Add(EffectDestructive)
			}
		case TargetNetworkURL:
			if target.Operation != "" || target.SecondaryValue != "" || !validHTTPMethod(target.Method) || !containsHTTPMethod(capability.networkMethods, target.Method) {
				return markResourceUnclassified(assessment, "network_method_unverified", "network method is missing, unsupported, or not host-declared")
			}
			if target.Method != HTTPMethodGET && target.Method != HTTPMethodHEAD {
				assessment.Level = maxLevel(assessment.Level, RiskMedium)
				continue
			}
			if !capability.scope.hasPublicNetworkTarget(target.Value) {
				return markResourceUnclassified(assessment, "network_egress_unverified", "network read lacks a host-declared public origin")
			}
		}
	}
	return assessment
}

func markResourceUnclassified(assessment RiskAssessment, code, detail string) RiskAssessment {
	assessment.Level = maxLevel(assessment.Level, RiskUnclassified)
	assessment.Source = SourceUnclassified
	assessment.Confidence = 0
	assessment.Reasons = append(assessment.Reasons, Reason{Code: code, Detail: detail})
	return assessment
}

func fileOperationEffectsMatch(effects Effects, operation FileOperation) bool {
	if operation == FileOperationRead {
		return effects.Has(EffectFileRead)
	}
	return effects.Has(EffectFileWrite) && (!requiresDestructiveEffect(operation) || effects.Has(EffectDestructive))
}

func containsFileOperation(operations []FileOperation, target FileOperation) bool {
	for _, operation := range operations {
		if operation == target {
			return true
		}
	}
	return false
}

func containsHTTPMethod(methods []HTTPMethod, target HTTPMethod) bool {
	for _, method := range methods {
		if method == target {
			return true
		}
	}
	return false
}

func scopeContainsFilesystemTarget(scope TargetScope, target string) bool {
	if scope.exact {
		return scope.root == target
	}
	return pathWithin(scope.root, target)
}

func (scope ToolScope) hasPublicNetworkTarget(target string) bool {
	scheme, host, port, err := parseNetworkOrigin(target, false)
	if err != nil {
		return false
	}
	for _, candidate := range scope.targets {
		if candidate.kind == TargetNetworkURL && candidate.public && candidate.scheme == scheme && candidate.host == host && candidate.port == port {
			return true
		}
	}
	return false
}

func isAcceptEditsWorkspaceEdit(request Request, assessment RiskAssessment) bool {
	if request.ToolName == "bash" || len(request.Targets) == 0 || assessment.Level > RiskMedium || assessment.Source == SourceUnclassified {
		return false
	}
	if assessment.Effects == 0 || assessment.Effects&^Effects(EffectFileRead|EffectFileWrite) != 0 || !assessment.Effects.Has(EffectFileWrite) {
		return false
	}
	capability := request.TrustedCapability
	for _, target := range request.Targets {
		if target.Kind != TargetFilePath || target.Method != "" || target.SecondaryValue != "" || (target.Operation != FileOperationCreate && target.Operation != FileOperationModify) ||
			!containsFileOperation(capability.fileOperations, target.Operation) || isSensitiveFileTarget(target.Value) {
			return false
		}
	}
	return true
}

func isSensitiveFileTarget(target string) bool {
	canonical, err := resolveTargetPath(target)
	if err != nil {
		return true
	}
	clean := filepath.Clean(canonical)
	for _, component := range strings.Split(clean, string(filepath.Separator)) {
		name := strings.ToLower(component)
		switch name {
		case ".git", ".ssh", ".aws", ".azure", ".config", ".gnupg", ".kube", ".docker", ".terraform", ".netrc", ".npmrc", ".pypirc", "credentials", "secrets.json", "id_rsa", "id_dsa", "id_ecdsa", "id_ed25519":
			return true
		}
		if name == ".env" || strings.HasPrefix(name, ".env.") {
			return true
		}
		for _, extension := range []string{".pem", ".key", ".p12", ".pfx", ".jks"} {
			if strings.HasSuffix(name, extension) {
				return true
			}
		}
	}
	return false
}

func requestOperationsAreHostDeclared(request Request) bool {
	capability := request.TrustedCapability
	for _, target := range request.Targets {
		switch target.Kind {
		case TargetFilePath:
			if target.Method != "" || (target.Operation == FileOperationMove) != (target.SecondaryValue != "") ||
				!validFileOperation(target.Operation) || !containsFileOperation(capability.fileOperations, target.Operation) ||
				!fileOperationEffectsMatch(capability.effects, target.Operation) {
				return false
			}
		case TargetNetworkURL:
			if target.Operation != "" || target.SecondaryValue != "" || !validHTTPMethod(target.Method) || !containsHTTPMethod(capability.networkMethods, target.Method) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func matchesSessionResourceGrant(request Request, assessment RiskAssessment, snapshot PolicySnapshot) bool {
	if request.ToolName == "bash" || len(request.Targets) == 0 || assessment.Source == SourceUnclassified || !requestOperationsAreHostDeclared(request) {
		return false
	}
	for _, rule := range snapshot.rules {
		if rule.ToolIdentity != request.ToolName || rule.SessionID != request.SessionID || assessment.Level > rule.MaxRisk || assessment.Effects&^rule.Effects != 0 || len(rule.ResourceScopes) == 0 {
			continue
		}
		allTargetsCovered := true
		for _, target := range request.Targets {
			if !targetCoveredBySessionRule(target, rule.ResourceScopes) {
				allTargetsCovered = false
				break
			}
		}
		if allTargetsCovered {
			return true
		}
	}
	return false
}

func targetCoveredBySessionRule(target ToolTarget, scopes []SessionResourceScope) bool {
	for _, grant := range scopes {
		if err := validateSessionResourceScope(grant); err != nil {
			continue
		}
		switch target.Kind {
		case TargetFilePath:
			if grant.Scope.kind != TargetFilePath || !containsFileOperation(grant.FileOperations, target.Operation) || target.Method != "" ||
				(target.Operation == FileOperationMove) != (target.SecondaryValue != "") {
				continue
			}
			canonical, err := resolveTargetPath(target.Value)
			if err != nil || isSensitiveFileTarget(canonical) || !scopeContainsFilesystemTarget(grant.Scope, canonical) {
				continue
			}
			if target.SecondaryValue != "" {
				secondary, err := resolveTargetPath(target.SecondaryValue)
				if err != nil || isSensitiveFileTarget(secondary) || !scopeContainsFilesystemTarget(grant.Scope, secondary) {
					continue
				}
			}
			return true
		case TargetNetworkURL:
			if grant.Scope.kind != TargetNetworkURL || !containsHTTPMethod(grant.NetworkMethods, target.Method) || target.Operation != "" || target.SecondaryValue != "" {
				continue
			}
			scheme, host, port, err := parseNetworkOrigin(target.Value, false)
			if err == nil && grant.Scope.scheme == scheme && grant.Scope.host == host && grant.Scope.port == port {
				return true
			}
		}
	}
	return false
}
