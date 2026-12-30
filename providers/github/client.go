package github

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const DefaultBaseURL = "https://api.github.com"

type ClientConfig struct {
	BaseURL    string
	TokenRef   string
	Secrets    plugin.SecretResolver
	HTTPClient *http.Client
	MaxPages   int
}

type RateLimitError struct{ RetryAfter time.Duration }

func (e *RateLimitError) Error() string { return "github: rate limited" }

type CommentUser struct {
	Login string `json:"login"`
	ID    int64  `json:"id"`
}
type IssueComment struct {
	ID                int64       `json:"id"`
	IssueURL          string      `json:"issue_url"`
	Body              string      `json:"body"`
	HTMLURL           string      `json:"html_url"`
	CreatedAt         string      `json:"created_at"`
	UpdatedAt         string      `json:"updated_at"`
	User              CommentUser `json:"user"`
	AuthorAssociation string      `json:"author_association"`
}

type Client struct{}

func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.Secrets == nil {
		return nil, errors.New("github: secret resolver required")
	}
	if cfg.TokenRef == "" {
		return nil, errors.New("github: token reference required")
	}
	return &Client{}, nil
}
func ValidateRepo(repo string) (string, string, error) {
	return "", "", errors.New("github: not implemented")
}
func (c *Client) ListIssueComments(context.Context, string, string, string, string) ([]IssueComment, string, bool, error) {
	return nil, "", false, nil
}
func (c *Client) CreateIssueComment(context.Context, string, string, int64, string) (IssueComment, int, error) {
	return IssueComment{}, 0, nil
}
func (c *Client) ListCommentsForIssue(context.Context, string, string, int64) ([]IssueComment, int, bool, error) {
	return nil, 0, false, nil
}
