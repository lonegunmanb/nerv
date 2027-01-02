package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	providerName = "laya"

	typeNoul   = "laya_noul"
	typeChoice = "laya_choice"
	typeScore  = "laya_score"

	endpointHost = "local:laya"
)

// Config is the provider-level configuration for the Laya judge evaluator.
type Config struct {
	Model             string   `json:"model"`
	ModelPath         string   `json:"model_path,omitempty"`
	TokenizerPath     string   `json:"tokenizer_path,omitempty"`
	Backend           string   `json:"backend,omitempty"`
	MaxInputTokens    int      `json:"max_input_tokens,omitempty"`
	MaxOptionTokens   int      `json:"max_option_tokens,omitempty"`
	MaxOptions        int      `json:"max_options,omitempty"`
	OnOverflow        string   `json:"on_overflow,omitempty"`
	Temperature       *float64 `json:"temperature,omitempty"`
	DefaultScoreScale []string `json:"default_score_scale,omitempty"`
}

// Provider registers the Laya judge schemas and builds local evaluators.
type Provider struct{}

var (
	_ plugin.Provider      = (*Provider)(nil)
	_ plugin.JudgeProvider = (*Provider)(nil)
)

// NewProvider returns a Laya provider ready for registration.
func NewProvider() *Provider { return &Provider{} }

// Name returns the canonical provider name.
func (*Provider) Name() string { return providerName }

// Schemas returns the three local probability judge block schemas.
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
			"options":  {Name: "options", Type: cty.List(cty.String)},
			"criteria": {Name: "criteria", Type: cty.String},
			"model":    {Name: "model", Type: cty.String},
		},
		OutputAnswers: map[string]plugin.AnswerKind{"answer": plugin.AnswerScore},
	}
}

// NewPoller reports that Laya provides judges, not signal collectors.
func (*Provider) NewPoller(spec plugin.CollectorSpec, _ plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("laya: signal collection is not supported (signal type %q)", spec.SignalType)
}

// NewActionHandler reports that Laya provides judges, not reflex actions.
func (*Provider) NewActionHandler(actionType string, _ []byte, _ plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("laya: reflex actions are not supported (action type %q)", actionType)
}

// NewJudgeEvaluator validates the provider configuration and always reports
// EndpointLocal / local:laya for the local ONNX or fixture backend.
func (*Provider) NewJudgeEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	evaluator, trust, host, err := NewEvaluator(cfgJSON, deps)
	if err != nil {
		return nil, "", "", err
	}
	return evaluator, trust, host, nil
}

func decodeConfig(cfgJSON []byte) (Config, error) {
	var cfg Config
	if len(strings.TrimSpace(string(cfgJSON))) == 0 {
		return Config{}, fmt.Errorf("laya: config is required")
	}
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return Config{}, fmt.Errorf("laya: decode config: %w", err)
	}
	return normalizeConfig(cfg)
}

func defaultNow(deps plugin.ProviderDeps) func() time.Time {
	if deps.Now != nil {
		return deps.Now
	}
	return time.Now
}
