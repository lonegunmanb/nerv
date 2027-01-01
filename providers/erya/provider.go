// Package erya implements the pure-network HTTP API provider for the erya
// world model: cursor-driven context-link polling and idempotent observation
// recording with read-only reconciliation.
package erya

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"reflect"
	"strings"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	providerName = "erya"

	signalContextLinked   = "erya_context_linked"
	actionRecordObserving = "erya_record_observation"
)

// Config is the provider-level configuration for an erya poller or action.
type Config struct {
	BaseURL  string `json:"base_url"`
	TokenRef string `json:"token_ref,omitempty"`
}

// Provider registers the erya block schemas and builds pollers and actions.
type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

// NewProvider returns an erya provider ready for registration.
func NewProvider() *Provider { return &Provider{} }

// Name returns the canonical provider name.
func (*Provider) Name() string { return providerName }

// Schemas returns the erya signal and reflex block schemas.
func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		contextLinkedSchema(),
		recordObservationSchema(),
	}
}

func contextLinkedSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  providerName,
		TypeName:  signalContextLinked,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"base_url":  {Name: "base_url", Type: cty.String},
			"token_ref": {Name: "token_ref", Type: cty.String, SecretRef: true},
		},
		Outputs: map[string]cty.Type{
			"event_id":    cty.String,
			"entity_key":  cty.String,
			"relation":    cty.String,
			"occurred_at": cty.String,
		},
	}
}

func recordObservationSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    providerName,
		TypeName:    actionRecordObserving,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyIdempotent,
		Attributes: map[string]plugin.AttrSchema{
			"base_url":     {Name: "base_url", Type: cty.String},
			"token_ref":    {Name: "token_ref", Type: cty.String, SecretRef: true},
			"story_key":    {Name: "story_key", Type: cty.String},
			"evidence_key": {Name: "evidence_key", Type: cty.String},
			"polarity":     {Name: "polarity", Type: cty.String},
			"summary":      {Name: "summary", Type: cty.String},
			"source_url":   {Name: "source_url", Type: cty.String},
			"topic":        {Name: "topic", Type: cty.String},
			"is_retracted": {Name: "is_retracted", Type: cty.Bool},
			"artifact_ref": {Name: "artifact_ref", Type: cty.String},
		},
		Outputs: map[string]cty.Type{
			"observation_id": cty.String,
		},
	}
}

// NewPoller validates the collector spec and builds the erya context-link poller.
func (*Provider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	if spec.SignalType != signalContextLinked {
		return nil, fmt.Errorf("erya: unsupported signal type %q", spec.SignalType)
	}
	return newContextPoller(spec, deps)
}

// NewActionHandler validates the configuration and builds the observation action.
func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != actionRecordObserving {
		return nil, fmt.Errorf("erya: unsupported action type %q", actionType)
	}
	return newRecordObservationHandler(cfgJSON, deps)
}

func decodeConfig(cfgJSON []byte) (Config, error) {
	var cfg Config
	trimmed := bytes.TrimSpace(cfgJSON)
	if len(trimmed) == 0 {
		return cfg, nil
	}
	if err := json.Unmarshal(trimmed, &cfg); err != nil {
		return Config{}, fmt.Errorf("erya: decode config: %w", err)
	}
	return cfg, nil
}

func normalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("erya: base_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", errors.New("erya: invalid base_url")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("erya: unsupported base_url scheme %q", parsed.Scheme)
	}
	host := parsed.Hostname()
	if host == "" {
		return "", errors.New("erya: base_url must include a host")
	}
	if parsed.User != nil {
		return "", errors.New("erya: base_url must not include embedded credentials")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(trimmed, "#") {
		return "", errors.New("erya: base_url must not include a query or fragment")
	}
	if scheme == "http" && !isLoopbackHost(host) {
		return "", errors.New("erya: base_url must use https for non-loopback hosts")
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
		return nil, fmt.Errorf("erya: invalid token_ref: %w", err)
	}
	if isNilSecretResolver(deps.Secrets) {
		return nil, errors.New("erya: token_ref requires a secret resolver")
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
