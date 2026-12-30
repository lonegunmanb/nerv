package sofa

import (
	"fmt"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

const (
	providerName       = "sofa"
	signalTypeRunEvent = "sofa_run_event"
	actionTypeNewRun   = "sofa_new_run"
)

type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

func NewProvider() *Provider { return &Provider{} }

func (*Provider) Name() string { return providerName }

func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		{
			Kind:      plugin.KindSignal,
			Provider:  providerName,
			TypeName:  signalTypeRunEvent,
			Execution: plugin.ExecutionPureNetworkIO,
			Attributes: map[string]plugin.AttrSchema{
				"run_id":    {Name: "run_id", Type: cty.String},
				"base_url":  {Name: "base_url", Type: cty.String},
				"token_ref": {Name: "token_ref", Type: cty.String, SecretRef: true},
			},
			Outputs: map[string]cty.Type{
				"run_id":     cty.String,
				"status":     cty.String,
				"plan_file":  cty.String,
				"pr_number":  cty.Number,
				"updated_at": cty.String,
			},
		},
		{
			Kind:        plugin.KindReflex,
			Provider:    providerName,
			TypeName:    actionTypeNewRun,
			Execution:   plugin.ExecutionPureNetworkIO,
			Idempotency: plugin.IdempotencyIdempotent,
			Attributes: map[string]plugin.AttrSchema{
				"plan_file": {Name: "plan_file", Type: cty.String, Required: true},
				"envs":      {Name: "envs", Type: cty.Map(cty.String)},
				"run_id":    {Name: "run_id", Type: cty.String},
				"base_url":  {Name: "base_url", Type: cty.String},
				"token_ref": {Name: "token_ref", Type: cty.String, SecretRef: true},
			},
			Outputs: map[string]cty.Type{
				"run_id": cty.String,
			},
		},
	}
}

func (*Provider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if spec.SignalType != signalTypeRunEvent {
		return nil, fmt.Errorf("sofa: unsupported signal type %q", spec.SignalType)
	}
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	return newRunPoller(spec, deps)
}

func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != actionTypeNewRun {
		return nil, fmt.Errorf("sofa: unsupported action type %q", actionType)
	}
	return newRunAction(cfgJSON, deps)
}
