// Package r42 implements the pure-network HTTP API provider for the r42
// evidence-driven research platform: reconcilable research submission with
// read-only reconciliation.
package r42

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"reflect"
	"strings"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	providerName   = "r42"
	actionNewStudy = "r42_new_research"
)

// Config is the provider-level configuration for an r42 action.
type Config struct {
	BaseURL  string `json:"base_url"`
	TokenRef string `json:"token_ref,omitempty"`
}

// Provider registers the r42 block schema and builds research actions.
type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

// NewProvider returns an r42 provider ready for registration.
func NewProvider() *Provider { return &Provider{} }

// Name returns the canonical provider name.
func (*Provider) Name() string { return providerName }

// Schemas returns the r42 reflex block schema.
func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{newResearchSchema()}
}

func newResearchSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    providerName,
		TypeName:    actionNewStudy,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes: map[string]plugin.AttrSchema{
			"base_url":         {Name: "base_url", Type: cty.String},
			"token_ref":        {Name: "token_ref", Type: cty.String, SecretRef: true},
			"topic_key":        {Name: "topic_key", Type: cty.String},
			"workflow_plan":    {Name: "workflow_plan", Type: cty.String},
			"brief":            {Name: "brief", Type: cty.String},
			"inputs":           {Name: "inputs", Type: cty.DynamicPseudoType},
			"evidence_lineage": {Name: "evidence_lineage", Type: cty.DynamicPseudoType},
		},
		Outputs: map[string]cty.Type{
			"research_id": cty.String,
		},
	}
}

// NewPoller reports that r42 provides reflex actions, not signal collectors.
func (*Provider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("r42: signal collection is not supported (signal type %q)", spec.SignalType)
}

// NewActionHandler validates the configuration and builds the research action.
func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != actionNewStudy {
		return nil, fmt.Errorf("r42: unsupported action type %q", actionType)
	}
	return newResearchHandler(cfgJSON, deps)
}

func decodeConfig(cfgJSON []byte) (Config, error) {
	var cfg Config
	trimmed := bytes.TrimSpace(cfgJSON)
	if len(trimmed) == 0 {
		return cfg, nil
	}
	if err := json.Unmarshal(trimmed, &cfg); err != nil {
		return Config{}, fmt.Errorf("r42: decode config: %w", err)
	}
	return cfg, nil
}

func normalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("r42: base_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", errors.New("r42: invalid base_url")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("r42: unsupported base_url scheme %q", parsed.Scheme)
	}
	host := parsed.Hostname()
	if host == "" {
		return "", errors.New("r42: base_url must include a host")
	}
	if parsed.User != nil {
		return "", errors.New("r42: base_url must not include embedded credentials")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(trimmed, "#") {
		return "", errors.New("r42: base_url must not include a query or fragment")
	}
	if scheme == "http" && !isLoopbackHost(host) {
		return "", errors.New("r42: base_url must use https for non-loopback hosts")
	}
	normalized := strings.TrimRight(trimmed, "/")
	normalized = scheme + normalized[len(parsed.Scheme):]
	return normalized, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

func validateTokenRef(tokenRef string, deps plugin.ProviderDeps) (plugin.SecretResolver, error) {
	if tokenRef == "" {
		return nil, nil
	}
	if _, err := plugin.ParseSecretRef(tokenRef); err != nil {
		return nil, fmt.Errorf("r42: invalid token_ref: %w", err)
	}
	if isNilSecretResolver(deps.Secrets) {
		return nil, errors.New("r42: token_ref requires a secret resolver")
	}
	return deps.Secrets, nil
}

func isNilSecretResolver(resolver plugin.SecretResolver) bool {
	if resolver == nil {
		return true
	}
	value := reflect.ValueOf(resolver)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
