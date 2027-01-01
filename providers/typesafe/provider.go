// Package typesafe implements the pure-network HTTP API probability judge provider.
package typesafe

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	providerName = "typesafe"

	typeNoul   = "typesafe_noul"
	typeChoice = "typesafe_choice"
	typeScore  = "typesafe_score"

	defaultHTTPTimeout = 30 * time.Second
)

// Config is the provider-level configuration for the typesafe judge evaluator.
type Config struct {
	BaseURL       string               `json:"base_url"`
	TokenRef      string               `json:"token_ref,omitempty"`
	EndpointTrust policy.EndpointTrust `json:"endpoint_trust,omitempty"`
	DefaultModel  string               `json:"model,omitempty"`
}

// Provider registers the typesafe judge schemas and builds evaluators.
type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

// NewProvider returns a typesafe provider ready for registration.
func NewProvider() *Provider { return &Provider{} }

// Name returns the canonical provider name.
func (*Provider) Name() string { return providerName }

// Schemas returns the three probability judge block schemas.
func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		noulSchema(),
		choiceSchema(),
		scoreSchema(),
	}
}

func noulSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindJudge,
		Provider:  providerName,
		TypeName:  typeNoul,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"text":      {Name: "text", Type: cty.String, Required: true},
			"criteria":  {Name: "criteria", Type: cty.String},
			"questions": {Name: "questions", Type: cty.Map(cty.String)},
			"model":     {Name: "model", Type: cty.String},
		},
		OutputAnswers:     map[string]plugin.AnswerKind{"answer": plugin.AnswerProb},
		DynamicAnswerAttr: "questions",
		DynamicAnswerKind: plugin.AnswerProb,
	}
}

func choiceSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindJudge,
		Provider:  providerName,
		TypeName:  typeChoice,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"options":  {Name: "options", Type: cty.List(cty.String), Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"model":    {Name: "model", Type: cty.String},
		},
		OutputAnswers: map[string]plugin.AnswerKind{"answer": plugin.AnswerClass},
	}
}

func scoreSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindJudge,
		Provider:  providerName,
		TypeName:  typeScore,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"scale":    {Name: "scale", Type: cty.String},
			"criteria": {Name: "criteria", Type: cty.String},
			"model":    {Name: "model", Type: cty.String},
		},
		OutputAnswers: map[string]plugin.AnswerKind{"answer": plugin.AnswerScore},
	}
}

// NewPoller reports that typesafe provides judges, not signal collectors.
func (*Provider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("typesafe: signal collection is not supported (signal type %q)", spec.SignalType)
}

// NewActionHandler reports that typesafe provides judges, not reflex actions.
func (*Provider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("typesafe: reflex actions are not supported (action type %q)", actionType)
}

// NewEvaluator validates the provider configuration and builds a judge evaluator.
func NewEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (*Evaluator, policy.EndpointTrust, string, error) {
	var cfg Config
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, "", "", fmt.Errorf("typesafe: decode config: %w", err)
	}
	baseURL, host, err := normalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, "", "", err
	}
	trust, err := resolveEndpointTrust(cfg.EndpointTrust, host)
	if err != nil {
		return nil, "", "", err
	}
	tokenRef := strings.TrimSpace(cfg.TokenRef)
	var secrets plugin.SecretResolver
	if tokenRef != "" {
		if _, err := plugin.ParseSecretRef(tokenRef); err != nil {
			return nil, "", "", fmt.Errorf("typesafe: invalid token_ref: %w", err)
		}
		if isNilSecretResolver(deps.Secrets) {
			return nil, "", "", errors.New("typesafe: token_ref requires a secret resolver")
		}
		secrets = deps.Secrets
	}
	defaultModel := strings.TrimSpace(cfg.DefaultModel)
	if isFloatingModelAlias(defaultModel) {
		return nil, "", "", fmt.Errorf("typesafe: model %q must pin an exact snapshot version ([NERV001])", defaultModel)
	}
	httpClient := deps.HTTPClient
	httpClient = evaluatorHTTPClient(httpClient)
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	evaluator := &Evaluator{
		baseURL:      baseURL,
		tokenRef:     tokenRef,
		secrets:      secrets,
		httpClient:   httpClient,
		defaultModel: defaultModel,
		now:          now,
	}
	return evaluator, trust, host, nil
}

func normalizeBaseURL(raw string) (string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", errors.New("typesafe: base_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", "", errors.New("typesafe: invalid base_url")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", fmt.Errorf("typesafe: unsupported base_url scheme %q", parsed.Scheme)
	}
	host := parsed.Hostname()
	if host == "" {
		return "", "", errors.New("typesafe: base_url must include a host")
	}
	if parsed.User != nil {
		return "", "", errors.New("typesafe: base_url must not include embedded credentials")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(trimmed, "#") {
		return "", "", errors.New("typesafe: base_url must not include a query or fragment")
	}
	if scheme == "http" && !isLoopbackHost(host) {
		return "", "", errors.New("typesafe: base_url must use https for non-loopback hosts")
	}
	normalized := strings.TrimRight(trimmed, "/")
	normalized = scheme + normalized[len(parsed.Scheme):]
	return normalized, host, nil
}

func evaluatorHTTPClient(provided *http.Client) *http.Client {
	client := &http.Client{Timeout: defaultHTTPTimeout}
	if provided != nil {
		copied := *provided
		client = &copied
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client
}

func resolveEndpointTrust(raw policy.EndpointTrust, host string) (policy.EndpointTrust, error) {
	trimmed := policy.EndpointTrust(strings.TrimSpace(string(raw)))
	if trimmed != "" {
		switch trimmed {
		case policy.EndpointLocal, policy.EndpointTrustedPrivate, policy.EndpointExternalCloud:
			return trimmed, nil
		default:
			return "", fmt.Errorf("typesafe: invalid endpoint_trust %q", raw)
		}
	}
	if isLoopbackHost(host) {
		return policy.EndpointLocal, nil
	}
	return policy.EndpointExternalCloud, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

func isFloatingModelAlias(model string) bool {
	normalized := strings.ToLower(strings.TrimSpace(model))
	if normalized == "" {
		return false
	}
	if normalized == "latest" || strings.Contains(normalized, "*") {
		return true
	}
	for _, suffix := range []string{"-latest", "@latest", ":latest", "-nightly", "-canary", "-preview"} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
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
