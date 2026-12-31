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
		pullRequestStateSignalSchema(),
		checksRollupSignalSchema(),
		pullReviewSignalSchema(),
		mergePullRequestActionSchema(),
	}
}

func pullRequestStateSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  "github",
		TypeName:  PullRequestStateSignal,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"repo":      {Name: "repo", Type: cty.String, Required: true},
			"token_ref": {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
			"base_url":  {Name: "base_url", Type: cty.String, Required: false},
		},
		Outputs: map[string]cty.Type{
			"pr_number":  cty.Number,
			"state":      cty.String,
			"head_sha":   cty.String,
			"head_ref":   cty.String,
			"base_ref":   cty.String,
			"draft":      cty.Bool,
			"merged":     cty.Bool,
			"labels":     cty.List(cty.String),
			"author":     cty.String,
			"revision":   cty.Number,
			"updated_at": cty.String,
		},
	}
}

func checksRollupSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  "github",
		TypeName:  ChecksRollupSignal,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"repo":         {Name: "repo", Type: cty.String, Required: true},
			"token_ref":    {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
			"base_url":     {Name: "base_url", Type: cty.String, Required: false},
			"max_open_prs": {Name: "max_open_prs", Type: cty.Number, Required: false},
		},
		Outputs: map[string]cty.Type{
			"pr_number":      cty.Number,
			"head_sha":       cty.String,
			"conclusion":     cty.String,
			"total_checks":   cty.Number,
			"passed_checks":  cty.Number,
			"failed_checks":  cty.Number,
			"pending_checks": cty.Number,
			"revision":       cty.Number,
		},
	}
}

func pullReviewSignalSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:      plugin.KindSignal,
		Provider:  "github",
		TypeName:  PullReviewSignal,
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"repo":          {Name: "repo", Type: cty.String, Required: true},
			"token_ref":     {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
			"base_url":      {Name: "base_url", Type: cty.String, Required: false},
			"max_open_prs":  {Name: "max_open_prs", Type: cty.Number, Required: false},
			"min_approvals": {Name: "min_approvals", Type: cty.Number, Required: false},
		},
		Outputs: map[string]cty.Type{
			"pr_number":         cty.Number,
			"head_sha":          cty.String,
			"verdict":           cty.String,
			"approvals":         cty.Number,
			"changes_requested": cty.Number,
			"reviewers":         cty.List(cty.String),
			"revision":          cty.Number,
		},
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

func mergePullRequestActionSchema() plugin.BlockSchema {
	return plugin.BlockSchema{
		Kind:        plugin.KindReflex,
		Provider:    "github",
		TypeName:    mergePRAction,
		Execution:   plugin.ExecutionPureNetworkIO,
		Idempotency: plugin.IdempotencyReconcilable,
		Attributes: map[string]plugin.AttrSchema{
			"pr_number":         {Name: "pr_number", Type: cty.Number, Required: true},
			"expected_head_sha": {Name: "expected_head_sha", Type: cty.String, Required: true},
			"repo":              {Name: "repo", Type: cty.String, Required: false},
			"merge_method":      {Name: "merge_method", Type: cty.String, Required: false},
			"verify_labels":     {Name: "verify_labels", Type: cty.List(cty.String), Required: false},
			"commit_title":      {Name: "commit_title", Type: cty.String, Required: false},
			"commit_message":    {Name: "commit_message", Type: cty.String, Required: false},
			"base_url":          {Name: "base_url", Type: cty.String, Required: false},
			"token_ref":         {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
		},
	}
}

func (*Provider) NewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	switch spec.SignalType {
	case IssueCommentSignal:
		return newIssueCommentPoller(spec, deps)
	case PullRequestStateSignal:
		return newPullRequestStatePoller(spec, deps)
	case ChecksRollupSignal:
		return newChecksRollupPoller(spec, deps)
	case PullReviewSignal:
		return newPullReviewPoller(spec, deps)
	default:
		return nil, fmt.Errorf("github: unsupported signal type %q", spec.SignalType)
	}
}

func (*Provider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	switch actionType {
	case CommentIssueAction:
		return newCommentIssueHandler(cfgJSON, deps)
	case mergePRAction:
		return NewMergePRHandler(cfgJSON, deps)
	default:
		return nil, fmt.Errorf("github: unsupported action type %q", actionType)
	}
}
