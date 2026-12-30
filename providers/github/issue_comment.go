package github

import (
	"context"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const IssueCommentSignal = "github_issue_comment"
const CommentIssueAction = "github_comment_issue"

type stubActionHandler struct{}

func (stubActionHandler) Execute(context.Context, plugin.ActionRequest) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{}, nil
}
func (stubActionHandler) Reconcile(context.Context, string, string) (plugin.ActionReceipt, error) {
	return plugin.ActionReceipt{}, nil
}
