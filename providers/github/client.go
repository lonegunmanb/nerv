package github

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	DefaultBaseURL           = "https://api.github.com"
	maxResponseBodyBytes     = 4 << 20
	defaultMaxPages          = 5
	defaultHTTPTimeout       = 10 * time.Second
	apiVersionHeader         = "2022-11-28"
	userAgentHeader          = "nerv-provider-github/0.1"
	commentsPerPage          = 100
	pullRequestsPerPage      = 100
	checksAndReviewsPerPage  = 100
	maxRedirects             = 10
	maxContinuationURLLength = 2048
)

var (
	errCrossOriginRedirect = errors.New("github: cross-origin redirect rejected")
	errTooManyRedirects    = errors.New("github: too many redirects")
)

type ClientConfig struct {
	BaseURL    string
	TokenRef   string
	Secrets    plugin.SecretResolver
	HTTPClient *http.Client
	MaxPages   int
}

type RateLimitError struct{ RetryAfter time.Duration }

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("github: rate limited; retry after %s", e.RetryAfter)
}

type statusError struct {
	StatusCode int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("github: HTTP %d", e.StatusCode)
}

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

type Client struct {
	baseURL    *url.URL
	tokenRef   string
	secrets    plugin.SecretResolver
	httpClient *http.Client
	maxPages   int
}

func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.Secrets == nil {
		return nil, errors.New("github: secret resolver required")
	}
	tokenRef := strings.TrimSpace(cfg.TokenRef)
	if tokenRef == "" {
		return nil, errors.New("github: token reference required")
	}
	baseURL, err := parseBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	clonedClient := *httpClient
	callerRedirect := httpClient.CheckRedirect
	clonedClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return errTooManyRedirects
		}
		if !sameOrigin(req.URL, baseURL) {
			return errCrossOriginRedirect
		}
		if callerRedirect != nil {
			return callerRedirect(req, via)
		}
		return nil
	}
	maxPages := cfg.MaxPages
	if maxPages <= 0 {
		maxPages = defaultMaxPages
	}
	return &Client{
		baseURL:    baseURL,
		tokenRef:   tokenRef,
		secrets:    cfg.Secrets,
		httpClient: &clonedClient,
		maxPages:   maxPages,
	}, nil
}

func parseBaseURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = DefaultBaseURL
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, errors.New("github: invalid base URL")
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("github: base URL must use http or https with a host")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed, nil
}

func sameOrigin(target, base *url.URL) bool {
	return target != nil && base != nil &&
		strings.EqualFold(target.Scheme, base.Scheme) &&
		strings.EqualFold(target.Host, base.Host)
}

func ValidateRepo(repo string) (owner, name string, err error) {
	if strings.Count(repo, "/") != 1 {
		return "", "", fmt.Errorf("github: invalid repository %q", repo)
	}
	owner, name, _ = strings.Cut(repo, "/")
	if !validRepoPart(owner) || !validRepoPart(name) {
		return "", "", fmt.Errorf("github: invalid repository %q", repo)
	}
	return owner, name, nil
}

func validRepoPart(part string) bool {
	if part == "" || part == "." || part == ".." {
		return false
	}
	for i := 0; i < len(part); i++ {
		ch := part[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			continue
		}
		return false
	}
	return true
}

type requestSpec struct {
	method      string
	url         *url.URL
	body        []byte
	ifNoneMatch string
}

type responseData struct {
	status    int
	header    http.Header
	body      []byte
	tokenUsed string
}

func (c *Client) do(ctx context.Context, spec requestSpec) (responseData, error) {
	secret, err := c.secrets.Resolve(ctx, c.tokenRef)
	if err != nil {
		return responseData{}, safeResolveError(err)
	}
	token := secret.Value()
	var bodyReader io.Reader
	if spec.body != nil {
		bodyReader = bytes.NewReader(spec.body)
	}
	req, err := http.NewRequestWithContext(ctx, spec.method, spec.url.String(), bodyReader)
	if err != nil {
		return responseData{tokenUsed: token}, safeBuildRequestError(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", apiVersionHeader)
	req.Header.Set("User-Agent", userAgentHeader)
	if spec.ifNoneMatch != "" {
		req.Header.Set("If-None-Match", spec.ifNoneMatch)
	}
	if spec.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return responseData{tokenUsed: token}, safeHTTPError(err)
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if readErr != nil {
		return responseData{status: resp.StatusCode, header: resp.Header, tokenUsed: token}, safeReadError(readErr)
	}
	if len(data) > maxResponseBodyBytes {
		return responseData{status: resp.StatusCode, header: resp.Header, tokenUsed: token}, fmt.Errorf("github: response exceeds %d bytes", maxResponseBodyBytes)
	}
	return responseData{status: resp.StatusCode, header: resp.Header, body: data, tokenUsed: token}, nil
}

func redactSecret(text, token string) string {
	if token == "" {
		return text
	}
	return strings.ReplaceAll(text, token, "[REDACTED]")
}

func redactSecretError(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	leaked := false
	for current := err; current != nil; current = errors.Unwrap(current) {
		if strings.Contains(current.Error(), token) {
			leaked = true
			break
		}
	}
	if !leaked {
		return err
	}
	return errors.New(redactSecret(err.Error(), token))
}

func safeResolveError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("github: resolve credential: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("github: resolve credential: %w", context.DeadlineExceeded)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return fmt.Errorf("github: resolve credential: %w", plugin.ErrSecretNotFound)
	case errors.Is(err, plugin.ErrInvalidSecretRef):
		return fmt.Errorf("github: resolve credential: %w", plugin.ErrInvalidSecretRef)
	default:
		return errors.New("github: resolve credential failed")
	}
}

func safeBuildRequestError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("github: build request: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("github: build request: %w", context.DeadlineExceeded)
	default:
		return errors.New("github: build request failed")
	}
}

func safeHTTPError(err error) error {
	switch {
	case errors.Is(err, errCrossOriginRedirect):
		return errors.New("github: cross-origin redirect rejected")
	case errors.Is(err, errTooManyRedirects):
		return errors.New("github: too many redirects")
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("github: request canceled: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("github: request deadline exceeded: %w", context.DeadlineExceeded)
	default:
		return errors.New("github: request failed")
	}
}

func safeReadError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("github: read response canceled: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("github: read response deadline exceeded: %w", context.DeadlineExceeded)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("github: read response: %w", io.ErrUnexpectedEOF)
	default:
		return errors.New("github: read response failed")
	}
}

func (c *Client) checkStatus(resp responseData) (bool, error) {
	if resp.status == http.StatusNotModified {
		return true, nil
	}
	if resp.status == http.StatusTooManyRequests || (resp.status == http.StatusForbidden && strings.TrimSpace(resp.header.Get("X-RateLimit-Remaining")) == "0") {
		return false, rateLimitError(resp.header)
	}
	if resp.status < 200 || resp.status >= 300 {
		return false, &statusError{StatusCode: resp.status}
	}
	return false, nil
}

func rateLimitError(header http.Header) *RateLimitError {
	retryAfter := parseRetryAfter(header)
	if retryAfter < time.Second {
		retryAfter = time.Second
	}
	return &RateLimitError{RetryAfter: retryAfter}
}

func parseRetryAfter(header http.Header) time.Duration {
	if raw := strings.TrimSpace(header.Get("Retry-After")); raw != "" {
		if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return time.Duration(seconds) * time.Second
		}
		if when, err := http.ParseTime(raw); err == nil {
			return time.Until(when)
		}
	}
	if raw := strings.TrimSpace(header.Get("X-RateLimit-Reset")); raw != "" {
		if epoch, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return time.Until(time.Unix(epoch, 0))
		}
	}
	return time.Second
}

type issueCommentPage struct {
	comments       []IssueComment
	singlePageETag string
	notModified    bool
	nextURL        string
	truncated      bool
}

func (c *Client) ListIssueComments(ctx context.Context, owner, repo, since, etag string) ([]IssueComment, string, bool, error) {
	page, err := c.listIssueComments(ctx, owner, repo, since, etag, nil)
	if err != nil {
		return nil, "", false, err
	}
	return page.comments, page.singlePageETag, page.notModified, nil
}

func firstPageValidator(fetched int, startedFromContinuation bool, etag string) string {
	if fetched == 1 && !startedFromContinuation {
		return etag
	}
	return ""
}

func (c *Client) listIssueComments(ctx context.Context, owner, repo, since, etag string, continuation *url.URL) (issueCommentPage, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return issueCommentPage{}, err
	}
	startedFromContinuation := continuation != nil
	nextURL := c.commentsURL(owner, repo, since)
	if continuation != nil {
		nextURL = continuation
	}
	var result issueCommentPage
	viaNext := startedFromContinuation
	for fetched := 1; fetched <= c.maxPages; fetched++ {
		batch, err := c.fetchIssueCommentBatch(ctx, nextURL, firstPageValidator(fetched, startedFromContinuation, etag))
		if err != nil {
			return issueCommentPage{}, err
		}
		if batch.notModified {
			result.notModified = true
			return result, nil
		}
		if len(batch.comments) == 0 && viaNext {
			result.truncated = true
			return result, nil
		}
		result.comments = append(result.comments, batch.comments...)
		rawNext, hasNext := nextLinkURL(batch.header.Values("Link"))
		if !hasNext {
			if fetched == 1 && !startedFromContinuation && len(result.comments) < commentsPerPage {
				result.singlePageETag = batch.header.Get("ETag")
			}
			return result, nil
		}
		nextURL, err = c.nextCommentPageURL(rawNext, fetched)
		if err != nil {
			return issueCommentPage{}, err
		}
		if fetched == c.maxPages {
			result.nextURL = nextURL.String()
			result.truncated = true
			return result, nil
		}
		viaNext = true
	}
	return result, nil
}

type commentBatch struct {
	comments    []IssueComment
	header      http.Header
	notModified bool
}

func (c *Client) fetchIssueCommentBatch(ctx context.Context, target *url.URL, validator string) (commentBatch, error) {
	resp, err := c.do(ctx, requestSpec{method: http.MethodGet, url: target, ifNoneMatch: validator})
	if resp.status == http.StatusNotModified {
		return commentBatch{notModified: true}, nil
	}
	if resp.status != 0 {
		if _, statusErr := c.checkStatus(resp); statusErr != nil {
			return commentBatch{}, statusErr
		}
	}
	if err != nil {
		return commentBatch{}, err
	}
	if resp.status != http.StatusOK {
		return commentBatch{}, &statusError{StatusCode: resp.status}
	}
	var comments []IssueComment
	if err := json.Unmarshal(resp.body, &comments); err != nil {
		return commentBatch{}, fmt.Errorf("github: decode issue comments: %w", err)
	}
	return commentBatch{comments: comments, header: resp.header}, nil
}

func (c *Client) nextCommentPageURL(raw string, fetched int) (*url.URL, error) {
	parsed, err := c.validateSameOrigin(raw)
	if err != nil {
		return nil, err
	}
	if fetched == c.maxPages && len(parsed.String()) > maxContinuationURLLength {
		return nil, errors.New("github: pagination continuation exceeds limit")
	}
	return parsed, nil
}

func (c *Client) validateContinuation(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	if len(raw) > maxContinuationURLLength {
		return nil, errors.New("github: pagination continuation exceeds limit")
	}
	return c.validateSameOrigin(raw)
}

func (c *Client) CreateIssueComment(ctx context.Context, owner, repo string, issueNumber int64, body string) (IssueComment, int, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return IssueComment{}, 0, err
	}
	if issueNumber <= 0 {
		return IssueComment{}, 0, errors.New("github: issue number must be positive")
	}
	payload, err := json.Marshal(struct {
		Body string `json:"body"`
	}{Body: body})
	if err != nil {
		return IssueComment{}, 0, fmt.Errorf("github: encode comment: %w", err)
	}
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/issues/" + strconv.FormatInt(issueNumber, 10) + "/comments"
	u.RawQuery = ""
	resp, err := c.do(ctx, requestSpec{method: http.MethodPost, url: &u, body: payload})
	if resp.status != 0 {
		if _, statusErr := c.checkStatus(resp); statusErr != nil {
			return IssueComment{}, resp.status, statusErr
		}
	}
	if err != nil {
		return IssueComment{}, resp.status, err
	}
	if resp.status != http.StatusCreated {
		return IssueComment{}, resp.status, &statusError{StatusCode: resp.status}
	}
	var created IssueComment
	if err := json.Unmarshal(resp.body, &created); err != nil {
		return IssueComment{}, resp.status, fmt.Errorf("github: decode created comment: %w", err)
	}
	if created.ID <= 0 {
		return IssueComment{}, resp.status, errors.New("github: created comment has no positive id")
	}
	return created, resp.status, nil
}

func (c *Client) ListCommentsForIssue(ctx context.Context, owner, repo string, issueNumber int64) ([]IssueComment, int, bool, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return nil, 0, false, err
	}
	if issueNumber <= 0 {
		return nil, 0, false, errors.New("github: issue number must be positive")
	}
	nextURL := c.issueCommentsURL(owner, repo, issueNumber)
	var comments []IssueComment
	status := 0
	viaNext := false
	for page := 1; page <= c.maxPages; page++ {
		resp, err := c.do(ctx, requestSpec{method: http.MethodGet, url: nextURL})
		status = resp.status
		if resp.status != 0 {
			if _, statusErr := c.checkStatus(resp); statusErr != nil {
				return nil, resp.status, false, statusErr
			}
		}
		if err != nil {
			return nil, resp.status, false, err
		}
		if resp.status != http.StatusOK {
			return nil, resp.status, false, &statusError{StatusCode: resp.status}
		}
		var batch []IssueComment
		if err := json.Unmarshal(resp.body, &batch); err != nil {
			return nil, resp.status, false, fmt.Errorf("github: decode issue comments: %w", err)
		}
		if len(batch) == 0 && viaNext {
			return comments, resp.status, true, nil
		}
		comments = append(comments, batch...)
		rawNext, hasNext := nextLinkURL(resp.header.Values("Link"))
		if !hasNext {
			return comments, resp.status, false, nil
		}
		parsedNext, err := c.validateSameOrigin(rawNext)
		if err != nil {
			return nil, resp.status, false, err
		}
		if page == c.maxPages {
			return comments, resp.status, true, nil
		}
		nextURL = parsedNext
		viaNext = true
	}
	return comments, status, false, nil
}

func (c *Client) commentsURL(owner, repo, since string) *url.URL {
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/issues/comments"
	q := url.Values{}
	q.Set("sort", "updated")
	q.Set("direction", "asc")
	q.Set("per_page", strconv.Itoa(commentsPerPage))
	if since != "" {
		q.Set("since", since)
	}
	u.RawQuery = q.Encode()
	return &u
}

func (c *Client) issueCommentsURL(owner, repo string, issueNumber int64) *url.URL {
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/issues/" + strconv.FormatInt(issueNumber, 10) + "/comments"
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(commentsPerPage))
	u.RawQuery = q.Encode()
	return &u
}

func nextLinkURL(headers []string) (string, bool) {
	for _, header := range headers {
		if raw, ok := parseNextLink(header); ok {
			return raw, true
		}
	}
	return "", false
}

func parseNextLink(header string) (string, bool) {
	for i := 0; i < len(header); {
		i = skipLinkSeparators(header, i)
		if i >= len(header) {
			break
		}
		if header[i] != '<' {
			i = skipToNextLinkValue(header, i)
			continue
		}
		rawURL, isNext, next, ok := parseLinkEntry(header, i)
		if !ok {
			i = skipToNextLinkValue(header, next)
			continue
		}
		if isNext {
			return rawURL, true
		}
		i = next
	}
	return "", false
}

func parseLinkEntry(header string, i int) (rawURL string, isNext bool, next int, ok bool) {
	closeIdx := strings.IndexByte(header[i+1:], '>')
	if closeIdx < 0 {
		return "", false, len(header), false
	}
	rawURL = header[i+1 : i+1+closeIdx]
	i = i + 1 + closeIdx + 1
	for {
		i = skipOWS(header, i)
		if i >= len(header) || header[i] == ',' {
			if i < len(header) {
				i++
			}
			return rawURL, false, i, true
		}
		if header[i] != ';' {
			return rawURL, false, skipToNextLinkValue(header, i), true
		}
		name, value, after, paramOK := parseLinkParam(header, i)
		if !paramOK {
			return rawURL, false, skipToNextLinkValue(header, after), true
		}
		if strings.EqualFold(name, "rel") && hasNextRel(value) {
			return rawURL, true, after, true
		}
		i = after
	}
}

func parseLinkParam(header string, i int) (name, value string, next int, ok bool) {
	i = skipOWS(header, i+1)
	nameStart := i
	for i < len(header) && isLinkTokenChar(header[i]) {
		i++
	}
	name = header[nameStart:i]
	i = skipOWS(header, i)
	if i >= len(header) || header[i] != '=' {
		return name, "", i, true
	}
	i = skipOWS(header, i+1)
	if i < len(header) && header[i] == '"' {
		quoted, after, quotedOK := parseQuotedLinkValue(header, i)
		if !quotedOK {
			return name, "", after, false
		}
		return name, quoted, after, true
	}
	valueStart := i
	for i < len(header) && isLinkTokenChar(header[i]) {
		i++
	}
	return name, header[valueStart:i], i, true
}

func hasNextRel(value string) bool {
	for _, rel := range strings.Fields(value) {
		if strings.EqualFold(rel, "next") {
			return true
		}
	}
	return false
}

func skipLinkSeparators(header string, i int) int {
	for i < len(header) && (header[i] == ' ' || header[i] == '\t' || header[i] == ',') {
		i++
	}
	return i
}

func skipOWS(header string, i int) int {
	for i < len(header) && (header[i] == ' ' || header[i] == '\t') {
		i++
	}
	return i
}

func isLinkTokenChar(ch byte) bool {
	switch {
	case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9':
		return true
	}
	switch ch {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return false
}

func parseQuotedLinkValue(header string, i int) (string, int, bool) {
	var b strings.Builder
	i++
	for i < len(header) {
		ch := header[i]
		if ch == '"' {
			return b.String(), i + 1, true
		}
		if ch == '\\' {
			i++
			if i >= len(header) {
				return "", i, false
			}
			b.WriteByte(header[i])
			i++
			continue
		}
		b.WriteByte(ch)
		i++
	}
	return "", i, false
}

func skipToNextLinkValue(header string, i int) int {
	inQuote := false
	for i < len(header) {
		ch := header[i]
		if inQuote {
			if ch == '\\' {
				i += 2
				continue
			}
			if ch == '"' {
				inQuote = false
			}
			i++
			continue
		}
		if ch == '"' {
			inQuote = true
			i++
			continue
		}
		if ch == ',' {
			return i + 1
		}
		i++
	}
	return i
}

func (c *Client) validateSameOrigin(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("github: invalid next link")
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("github: next link must be absolute")
	}
	if !sameOrigin(parsed, c.baseURL) {
		return nil, errors.New("github: cross-origin next link rejected")
	}
	return parsed, nil
}

// PullRequest is the normalized snapshot returned by the GitHub PR endpoints.
type PullRequest struct {
	Number    int64
	State     string
	Merged    bool
	Draft     bool
	HeadSHA   string
	HeadRef   string
	BaseRef   string
	Author    string
	Labels    []string
	UpdatedAt time.Time
}

type prWireLabel struct {
	Name string `json:"name"`
}

type prWireRecord struct {
	Number    int64         `json:"number"`
	State     string        `json:"state"`
	Draft     bool          `json:"draft"`
	MergedAt  *string       `json:"merged_at"`
	Labels    []prWireLabel `json:"labels"`
	UpdatedAt string        `json:"updated_at"`
	Head      struct {
		SHA string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
	User struct {
		Login string `json:"login"`
	} `json:"user"`
}

type pullRequestPage struct {
	rows        []PullRequest
	header      http.Header
	notModified bool
}

func normalizePullRequest(raw prWireRecord) (PullRequest, error) {
	if raw.Number <= 0 {
		return PullRequest{}, errors.New("github: pull request has non-positive number")
	}
	updated, err := time.Parse(time.RFC3339Nano, raw.UpdatedAt)
	if err != nil {
		return PullRequest{}, fmt.Errorf("github: parse pull request updated_at: %w", err)
	}
	if updated.IsZero() {
		return PullRequest{}, errors.New("github: pull request updated_at must not be zero")
	}
	if strings.TrimSpace(raw.Head.SHA) == "" {
		return PullRequest{}, errors.New("github: pull request head sha must not be blank")
	}
	return PullRequest{
		Number:    raw.Number,
		State:     strings.ToLower(strings.TrimSpace(raw.State)),
		Merged:    raw.MergedAt != nil,
		Draft:     raw.Draft,
		HeadSHA:   raw.Head.SHA,
		HeadRef:   raw.Head.Ref,
		BaseRef:   raw.Base.Ref,
		Author:    raw.User.Login,
		Labels:    normalizePRLabels(raw.Labels),
		UpdatedAt: updated.UTC(),
	}, nil
}

func normalizePRLabels(raw []prWireLabel) []string {
	seen := make(map[string]struct{}, len(raw))
	labels := make([]string, 0, len(raw))
	for _, label := range raw {
		if _, ok := seen[label.Name]; ok {
			continue
		}
		seen[label.Name] = struct{}{}
		labels = append(labels, label.Name)
	}
	slices.Sort(labels)
	return labels
}

func (c *Client) pullRequestsURLForState(owner, repo, state string) *url.URL {
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls"
	q := url.Values{}
	q.Set("state", state)
	q.Set("sort", "updated")
	q.Set("direction", "desc")
	q.Set("per_page", strconv.Itoa(pullRequestsPerPage))
	u.RawQuery = q.Encode()
	return &u
}

func (c *Client) fetchPullRequestPage(ctx context.Context, target *url.URL, validator string) (pullRequestPage, error) {
	resp, err := c.do(ctx, requestSpec{method: http.MethodGet, url: target, ifNoneMatch: validator})
	if resp.status == http.StatusNotModified {
		return pullRequestPage{header: resp.header, notModified: true}, nil
	}
	if resp.status != 0 {
		if _, statusErr := c.checkStatus(resp); statusErr != nil {
			return pullRequestPage{}, statusErr
		}
	}
	if err != nil {
		return pullRequestPage{}, err
	}
	if resp.status != http.StatusOK {
		return pullRequestPage{}, &statusError{StatusCode: resp.status}
	}
	var records []prWireRecord
	if err := json.Unmarshal(resp.body, &records); err != nil {
		return pullRequestPage{}, fmt.Errorf("github: decode pull requests: %w", err)
	}
	rows := make([]PullRequest, 0, len(records))
	for _, record := range records {
		pr, err := normalizePullRequest(record)
		if err != nil {
			return pullRequestPage{}, err
		}
		rows = append(rows, pr)
	}
	return pullRequestPage{rows: rows, header: resp.header}, nil
}

func (c *Client) ListPullRequests(ctx context.Context, owner, repo, etag string) ([]PullRequest, string, bool, error) {
	return c.listPullRequests(ctx, owner, repo, "all", etag)
}

func (c *Client) ListOpenPullRequests(ctx context.Context, owner, repo string) ([]PullRequest, error) {
	rows, _, _, err := c.listPullRequests(ctx, owner, repo, "open", "")
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (c *Client) listPullRequests(ctx context.Context, owner, repo, state, etag string) ([]PullRequest, string, bool, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return nil, "", false, err
	}
	nextURL := c.pullRequestsURLForState(owner, repo, state)
	byNumber := make(map[int64]PullRequest)
	singlePageETag := ""
	for fetched := 1; fetched <= c.maxPages; fetched++ {
		validator := ""
		if fetched == 1 {
			validator = etag
		}
		page, err := c.fetchPullRequestPage(ctx, nextURL, validator)
		if err != nil {
			return nil, "", false, err
		}
		if page.notModified {
			return nil, page.header.Get("ETag"), true, nil
		}
		for _, pr := range page.rows {
			existing, ok := byNumber[pr.Number]
			if !ok || pr.UpdatedAt.After(existing.UpdatedAt) {
				byNumber[pr.Number] = pr
			}
		}
		rawNext, hasNext := nextLinkURL(page.header.Values("Link"))
		if !hasNext {
			if fetched == 1 {
				singlePageETag = page.header.Get("ETag")
			}
			break
		}
		nextURL, err = c.validateSameOrigin(rawNext)
		if err != nil {
			return nil, "", false, err
		}
		if fetched == c.maxPages {
			if len(nextURL.String()) > maxContinuationURLLength {
				return nil, "", false, errors.New("github: pagination continuation exceeds limit")
			}
			break
		}
	}
	rows := make([]PullRequest, 0, len(byNumber))
	for _, pr := range byNumber {
		rows = append(rows, pr)
	}
	slices.SortFunc(rows, func(a, b PullRequest) int { return cmp.Compare(a.Number, b.Number) })
	return rows, singlePageETag, false, nil
}

func (c *Client) GetPullRequest(ctx context.Context, owner, repo string, prNumber int64) (PullRequest, int, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return PullRequest{}, 0, err
	}
	if prNumber <= 0 {
		return PullRequest{}, 0, errors.New("github: pull request number must be positive")
	}
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls/" + strconv.FormatInt(prNumber, 10)
	u.RawQuery = ""
	resp, err := c.do(ctx, requestSpec{method: http.MethodGet, url: &u})
	status := resp.status
	if resp.status != 0 {
		if _, statusErr := c.checkStatus(resp); statusErr != nil {
			return PullRequest{}, status, statusErr
		}
	}
	if err != nil {
		return PullRequest{}, status, err
	}
	if resp.status != http.StatusOK {
		return PullRequest{}, status, &statusError{StatusCode: resp.status}
	}
	var record prWireRecord
	if err := json.Unmarshal(resp.body, &record); err != nil {
		return PullRequest{}, status, fmt.Errorf("github: decode pull request: %w", err)
	}
	pr, err := normalizePullRequest(record)
	if err != nil {
		return PullRequest{}, status, err
	}
	return pr, status, nil
}

// CheckRun is a check run returned for a Git ref.
type CheckRun struct {
	ID          int64
	Name        string
	Status      string
	Conclusion  string
	HeadSHA     string
	CompletedAt *time.Time
}

// PullReview is a review submitted on a pull request.
type PullReview struct {
	ID          int64
	UserLogin   string
	State       string
	CommitID    string
	SubmittedAt time.Time
}

func ValidateRef(ref string) error {
	if ref == "" || len(ref) > 128 || ref == "." || strings.Contains(ref, "..") {
		return fmt.Errorf("github: invalid git ref %q", ref)
	}
	for i := 0; i < len(ref); i++ {
		ch := ref[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			continue
		}
		return fmt.Errorf("github: invalid git ref %q", ref)
	}
	return nil
}

type checkRunWire struct {
	ID          int64   `json:"id"`
	Name        string  `json:"name"`
	Status      string  `json:"status"`
	Conclusion  string  `json:"conclusion"`
	HeadSHA     string  `json:"head_sha"`
	CompletedAt *string `json:"completed_at"`
}

type checkRunListWire struct {
	CheckRuns []checkRunWire `json:"check_runs"`
}

func normalizeCheckRun(raw checkRunWire) (CheckRun, error) {
	if raw.ID <= 0 {
		return CheckRun{}, errors.New("github: check run id must be positive")
	}
	var completedAt *time.Time
	if raw.CompletedAt != nil {
		parsed, err := time.Parse(time.RFC3339Nano, *raw.CompletedAt)
		if err != nil {
			return CheckRun{}, fmt.Errorf("github: parse check run completed_at: %w", err)
		}
		if parsed.IsZero() {
			return CheckRun{}, errors.New("github: check run completed_at must not be zero")
		}
		completed := parsed.UTC()
		completedAt = &completed
	}
	return CheckRun{
		ID:          raw.ID,
		Name:        raw.Name,
		Status:      raw.Status,
		Conclusion:  raw.Conclusion,
		HeadSHA:     raw.HeadSHA,
		CompletedAt: completedAt,
	}, nil
}

type pullReviewWire struct {
	ID   int64 `json:"id"`
	User struct {
		Login string `json:"login"`
	} `json:"user"`
	State       string  `json:"state"`
	CommitID    string  `json:"commit_id"`
	SubmittedAt *string `json:"submitted_at"`
}

func normalizePullReview(raw pullReviewWire) (PullReview, error) {
	if raw.ID <= 0 {
		return PullReview{}, errors.New("github: pull review id must be positive")
	}
	var submittedAt time.Time
	if raw.SubmittedAt != nil && strings.TrimSpace(*raw.SubmittedAt) != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *raw.SubmittedAt)
		if err != nil {
			return PullReview{}, fmt.Errorf("github: parse pull review submitted_at: %w", err)
		}
		if parsed.IsZero() {
			return PullReview{}, errors.New("github: pull review submitted_at must not be zero")
		}
		submittedAt = parsed.UTC()
	}
	return PullReview{
		ID:          raw.ID,
		UserLogin:   raw.User.Login,
		State:       raw.State,
		CommitID:    raw.CommitID,
		SubmittedAt: submittedAt,
	}, nil
}

func (c *Client) checkRunsURL(owner, repo, ref string) *url.URL {
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/commits/" + url.PathEscape(ref) + "/check-runs"
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(checksAndReviewsPerPage))
	u.RawQuery = q.Encode()
	return &u
}

func (c *Client) pullReviewsURL(owner, repo string, prNumber int64) *url.URL {
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls/" + strconv.FormatInt(prNumber, 10) + "/reviews"
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(checksAndReviewsPerPage))
	u.RawQuery = q.Encode()
	return &u
}

func (c *Client) listPaged(ctx context.Context, firstURL *url.URL, decodePage func([]byte) error) (bool, error) {
	nextURL := firstURL
	for fetched := 1; fetched <= c.maxPages; fetched++ {
		resp, err := c.do(ctx, requestSpec{method: http.MethodGet, url: nextURL})
		if resp.status != 0 {
			if _, statusErr := c.checkStatus(resp); statusErr != nil {
				return false, statusErr
			}
		}
		if err != nil {
			return false, err
		}
		if resp.status != http.StatusOK {
			return false, &statusError{StatusCode: resp.status}
		}
		if err := decodePage(resp.body); err != nil {
			return false, err
		}
		rawNext, hasNext := nextLinkURL(resp.header.Values("Link"))
		if !hasNext {
			return false, nil
		}
		nextURL, err = c.validateSameOrigin(rawNext)
		if err != nil {
			return false, err
		}
		if len(nextURL.String()) > maxContinuationURLLength {
			return false, errors.New("github: pagination continuation exceeds limit")
		}
		if fetched == c.maxPages {
			return true, nil
		}
	}
	return false, nil
}

func (c *Client) ListCheckRunsForRef(ctx context.Context, owner, repo, ref string) ([]CheckRun, bool, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return nil, false, err
	}
	if err := ValidateRef(ref); err != nil {
		return nil, false, err
	}
	runs := make([]CheckRun, 0)
	truncated, err := c.listPaged(ctx, c.checkRunsURL(owner, repo, ref), func(body []byte) error {
		var page checkRunListWire
		if err := json.Unmarshal(body, &page); err != nil {
			return fmt.Errorf("github: decode check runs: %w", err)
		}
		for _, raw := range page.CheckRuns {
			run, err := normalizeCheckRun(raw)
			if err != nil {
				return err
			}
			runs = append(runs, run)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return runs, truncated, nil
}

func (c *Client) ListPullReviews(ctx context.Context, owner, repo string, prNumber int64) ([]PullReview, bool, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return nil, false, err
	}
	if prNumber <= 0 {
		return nil, false, errors.New("github: pull request number must be positive")
	}
	reviews := make([]PullReview, 0)
	truncated, err := c.listPaged(ctx, c.pullReviewsURL(owner, repo, prNumber), func(body []byte) error {
		var page []pullReviewWire
		if err := json.Unmarshal(body, &page); err != nil {
			return fmt.Errorf("github: decode pull reviews: %w", err)
		}
		for _, raw := range page {
			review, err := normalizePullReview(raw)
			if err != nil {
				return err
			}
			reviews = append(reviews, review)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return reviews, truncated, nil
}

// MergePRRequest describes a conditional pull request merge.
type MergePRRequest struct {
	ExpectedHeadSHA string
	MergeMethod     string
	CommitTitle     string
	CommitMessage   string
}

// MergePRResult is GitHub's response to a pull request merge request.
type MergePRResult struct {
	Merged  bool   `json:"merged"`
	SHA     string `json:"sha"`
	Message string `json:"message"`
}

// MergePullRequest sends GitHub's conditional merge request. The expected head
// SHA is always included in the wire body so the operation cannot become an
// unconditional merge.
func (c *Client) MergePullRequest(ctx context.Context, owner, repo string, prNumber int64, req MergePRRequest) (MergePRResult, int, error) {
	if _, _, err := ValidateRepo(owner + "/" + repo); err != nil {
		return MergePRResult{}, 0, err
	}
	if prNumber <= 0 {
		return MergePRResult{}, 0, errors.New("github: pull request number must be positive")
	}
	if err := ValidateRef(req.ExpectedHeadSHA); err != nil {
		return MergePRResult{}, 0, err
	}
	method := req.MergeMethod
	if method == "" {
		method = "squash"
	}
	if method != "merge" && method != "squash" && method != "rebase" {
		return MergePRResult{}, 0, errors.New("github: invalid merge method")
	}
	u := *c.baseURL
	u.Path = strings.TrimRight(u.Path, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/pulls/" + strconv.FormatInt(prNumber, 10) + "/merge"
	u.RawQuery = ""
	body, err := json.Marshal(struct {
		SHA           string `json:"sha"`
		MergeMethod   string `json:"merge_method"`
		CommitTitle   string `json:"commit_title,omitempty"`
		CommitMessage string `json:"commit_message,omitempty"`
	}{req.ExpectedHeadSHA, method, req.CommitTitle, req.CommitMessage})
	if err != nil {
		return MergePRResult{}, 0, errors.New("github: encode merge request")
	}
	resp, err := c.do(ctx, requestSpec{method: http.MethodPut, url: &u, body: body})
	status := resp.status
	token := resp.tokenUsed
	if resp.status != 0 {
		if _, statusErr := c.checkStatus(resp); statusErr != nil {
			return MergePRResult{}, status, redactSecretError(statusErr, token)
		}
	}
	if err != nil {
		return MergePRResult{}, status, redactSecretError(err, token)
	}
	if resp.status != http.StatusOK {
		return MergePRResult{}, status, redactSecretError(&statusError{StatusCode: resp.status}, token)
	}
	var result MergePRResult
	if err := json.Unmarshal(resp.body, &result); err != nil {
		return MergePRResult{}, status, redactSecretError(fmt.Errorf("github: decode merge response: %w", err), token)
	}
	result.Message = redactSecret(result.Message, token)
	return result, status, nil
}
