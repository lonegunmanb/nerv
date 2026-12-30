package github

import (
	"fmt"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

type Provider struct{}

var _ plugin.Provider = (*Provider)(nil)

func NewProvider() *Provider { return &Provider{} }

func (*Provider) Name() string { return "github" }

func (*Provider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		issueCommentSignalSchema(),
		commentIssueActionSchema(),
	}
}

func issueCommentSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  "github",
		TypeName:  IssueCommentSignal,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"repo":      {Name: "repo", Type: cty.String, Required: true},
			"token_ref": {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
			"base_url":  {Name: "base_url", Type: cty.String, Required: false},
		},
		Outputs: map[string]cty.Type{
			"comment_id":         cty.Number,
			"issue_number":       cty.Number,
			"author":             cty.String,
			"author_association": cty.String,
			"body":               cty.String,
		},
	}
}

func commentIssueActionSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    "github",
		TypeName:    CommentIssueAction,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes: map[string]plugin.AttrSchema{
			"issue_number": {Name: "issue_number", Type: cty.Number, Required: true},
			"body":         {Name: "body", Type: cty.String, Required: true},
			"repo":         {Name: "repo", Type: cty.String, Required: false},
			"origin_id":    {Name: "origin_id", Type: cty.String, Required: false},
			"base_url":     {Name: "base_url", Type: cty.String, Required: false},
			"token_ref":    {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
		},
	}
}

func (*Provider) NewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if spec.SignalType != IssueCommentSignal {
		return nil, fmt.Errorf("github: unsupported signal type %q", spec.SignalType)
	}
	return newIssueCommentPoller(spec, deps)
}

func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != CommentIssueAction {
		return nil, fmt.Errorf("github: unsupported action type %q", actionType)
	}
	return newCommentIssueHandler(cfgJSON, deps)
}
