// Package policy defines pure data-egress and redaction decisions.
package policy

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/store"
)

// EndpointTrust classifies the trust boundary of an inference endpoint.
type EndpointTrust string

const (
	EndpointLocal          EndpointTrust = "local"
	EndpointTrustedPrivate EndpointTrust = "trusted_private"
	EndpointExternalCloud  EndpointTrust = "external_cloud"
)

const (
	defaultMaxPayloadBytes         = 32768
	redactedPlaceholder            = "[REDACTED]"
	invalidEgressPolicyReason      = "invalid_egress_policy"
	vaultFenceBlocksExternalReason = "vault_fence_blocks_external_egress"
	privateDirBlocksExternalReason = "private_dir_blocks_external_egress"
	allowedEgressReason            = "allowed"
)

var builtinRedactPatterns = []*regexp.Regexp{
	regexp.MustCompile(`ghp_[A-Za-z0-9]{16,}`),
	regexp.MustCompile(`github_pat_[A-Za-z0-9_]{20,}`),
	regexp.MustCompile(`sk-[A-Za-z0-9_-]{16,}`),
	regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._-]{12,}`),
	regexp.MustCompile(`-----BEGIN ([A-Z ]+ )?PRIVATE KEY-----`),
}

// EgressPolicy configures payload limits, private-directory exceptions, and extra redaction patterns.
type EgressPolicy struct {
	MaxPayloadBytes       int
	AllowPrivateCloudDirs []string
	ExtraRedactPatterns   []string
}

// EgressRequest describes the directory, endpoint trust, and payload being considered for egress.
type EgressRequest struct {
	DirPath             string
	EffectiveVisibility store.Visibility
	HasVaultFence       bool
	EndpointTrust       EndpointTrust
	EndpointHost        string
	Payload             string
}

// EgressDecision is the deterministic allow/deny result and sanitized payload.
type EgressDecision struct {
	Allowed         bool
	Reason          string
	RedactedPayload string
	RedactionCount  int
	Truncated       bool
}

func isValidVisibility(visibility store.Visibility) bool {
	switch visibility {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func isValidEndpointTrust(trust EndpointTrust) bool {
	switch trust {
	case EndpointLocal, EndpointTrustedPrivate, EndpointExternalCloud:
		return true
	default:
		return false
	}
}

type compiledEgressPolicy struct {
	dirPath       string
	allowDirs     map[string]struct{}
	extraPatterns []*regexp.Regexp
}

func compileEgressPolicy(pol EgressPolicy, req EgressRequest) (compiledEgressPolicy, error) {
	if !isValidVisibility(req.EffectiveVisibility) {
		return compiledEgressPolicy{}, fmt.Errorf("policy: unknown effective visibility %q", req.EffectiveVisibility)
	}
	if !isValidEndpointTrust(req.EndpointTrust) {
		return compiledEgressPolicy{}, fmt.Errorf("policy: unknown endpoint trust %q", req.EndpointTrust)
	}
	dirPath, err := store.NormalizeDirPath(req.DirPath)
	if err != nil {
		return compiledEgressPolicy{}, fmt.Errorf("policy: invalid egress directory: %w", err)
	}
	allowDirs, err := normalizeAllowDirs(pol.AllowPrivateCloudDirs)
	if err != nil {
		return compiledEgressPolicy{}, err
	}
	extraPatterns, err := compileExtraPatterns(pol.ExtraRedactPatterns)
	if err != nil {
		return compiledEgressPolicy{}, err
	}
	return compiledEgressPolicy{dirPath: dirPath, allowDirs: allowDirs, extraPatterns: extraPatterns}, nil
}

func normalizeAllowDirs(rawDirs []string) (map[string]struct{}, error) {
	allowDirs := make(map[string]struct{}, len(rawDirs))
	for _, raw := range rawDirs {
		normalized, err := store.NormalizeDirPath(raw)
		if err != nil {
			return nil, fmt.Errorf("policy: invalid allow_private_cloud_dir %q: %w", raw, err)
		}
		allowDirs[normalized] = struct{}{}
	}
	return allowDirs, nil
}

func compileExtraPatterns(rawPatterns []string) ([]*regexp.Regexp, error) {
	patterns := make([]*regexp.Regexp, 0, len(rawPatterns))
	for _, raw := range rawPatterns {
		if strings.TrimSpace(raw) == "" {
			return nil, fmt.Errorf("policy: extra redact pattern must not be blank")
		}
		compiled, err := regexp.Compile(raw)
		if err != nil {
			return nil, fmt.Errorf("policy: invalid extra redact pattern %q: %w", raw, err)
		}
		patterns = append(patterns, compiled)
	}
	return patterns, nil
}

func replaceAllCounted(payload string, pattern *regexp.Regexp) (string, int) {
	count := 0
	replaced := pattern.ReplaceAllStringFunc(payload, func(string) string {
		count++
		return redactedPlaceholder
	})
	return replaced, count
}

func redactPayload(payload string, extraPatterns []*regexp.Regexp) (string, int) {
	redacted := payload
	count := 0
	for _, pattern := range builtinRedactPatterns {
		var replacedCount int
		redacted, replacedCount = replaceAllCounted(redacted, pattern)
		count += replacedCount
	}
	for _, pattern := range extraPatterns {
		var replacedCount int
		redacted, replacedCount = replaceAllCounted(redacted, pattern)
		count += replacedCount
	}
	return redacted, count
}

func truncateUTF8(payload string, maxBytes int) (string, bool) {
	if len(payload) <= maxBytes {
		return payload, false
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(payload[cut]) {
		cut--
	}
	for cut > 0 {
		r, size := utf8.DecodeLastRuneInString(payload[:cut])
		if r == utf8.RuneError && size == 1 {
			cut--
			continue
		}
		break
	}
	return payload[:cut], true
}

// EvaluateEgress deterministically validates policy, enforces vault/private gates, redacts, then truncates.
func EvaluateEgress(pol EgressPolicy, req EgressRequest) (EgressDecision, error) {
	compiled, err := compileEgressPolicy(pol, req)
	if err != nil {
		return EgressDecision{Allowed: false, Reason: invalidEgressPolicyReason}, err
	}
	if req.EndpointTrust == EndpointExternalCloud && req.HasVaultFence {
		return EgressDecision{Allowed: false, Reason: vaultFenceBlocksExternalReason}, nil
	}
	if req.EndpointTrust == EndpointExternalCloud && req.EffectiveVisibility == store.VisibilityPrivate {
		if _, allowed := compiled.allowDirs[compiled.dirPath]; !allowed {
			return EgressDecision{Allowed: false, Reason: privateDirBlocksExternalReason}, nil
		}
	}
	redacted, count := redactPayload(req.Payload, compiled.extraPatterns)
	maxBytes := pol.MaxPayloadBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxPayloadBytes
	}
	truncatedPayload, truncated := truncateUTF8(redacted, maxBytes)
	return EgressDecision{
		Allowed:         true,
		Reason:          allowedEgressReason,
		RedactedPayload: truncatedPayload,
		RedactionCount:  count,
		Truncated:       truncated,
	}, nil
}
