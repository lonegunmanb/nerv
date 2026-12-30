package sofa

import "github.com/lonegunmanb/nerv/pkg/plugin"

type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

func NewProvider() *Provider { return &Provider{} }

func (*Provider) Name() string { return "sofa" }

func (*Provider) Schemas() []plugin.BlockSchema { return nil }

func (*Provider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return pendingPoll, nil
}

func (*Provider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return pendingAction{}, nil
}
