package github

import (
	"context"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

func NewProvider() *Provider                    { return &Provider{} }
func (*Provider) Name() string                  { return "github" }
func (*Provider) Schemas() []plugin.BlockSchema { return nil }
func (*Provider) NewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(context.Context, string) (plugin.PollResult, error) { return plugin.PollResult{}, nil }, nil
}
func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return stubActionHandler{}, nil
}
