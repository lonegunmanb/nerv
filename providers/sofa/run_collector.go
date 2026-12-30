package sofa

import (
	"context"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

func pendingPoll(context.Context, string) (plugin.PollResult, error) {
	return plugin.PollResult{}, errPendingImplementation
}

type pendingAction struct{}

func (pendingAction) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{}, errPendingImplementation
}

func (pendingAction) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{}, errPendingImplementation
}
