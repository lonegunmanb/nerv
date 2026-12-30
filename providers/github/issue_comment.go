package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	IssueCommentSignal = "github_issue_comment"
	CommentIssueAction = "github_comment_issue"

	defaultOriginID         = "nerv"
	defaultOpTargetCapacity = 4096
	remoteRefPrefix         = "github.github_comment_issue:"
)

var errReconcileUnknown = errors.New("github: reconcile outcome unknown")

type commentCursor struct {
	Since     string `json:"since"`
	LastID    int64  `json:"last_id"`
	ETag      string `json:"etag,omitempty"`
	ETagSince string `json:"etag_since,omitempty"`
	NextURL   string `json:"next_url,omitempty"`
}

type visitConfig struct {
	Repo     string `json:"repo"`
	TokenRef string `json:"token_ref"`
	BaseURL  string `json:"base_url"`
	OriginID string `json:"origin_id"`
}

func (cfg visitConfig) clientConfig(deps plugin.ProviderDeps) ClientConfig {
	return ClientConfig{
		BaseURL:    cfg.BaseURL,
		TokenRef:   cfg.TokenRef,
		Secrets:    deps.Secrets,
		HTTPClient: deps.HTTPClient,
	}
}

func resolveNow(now func() time.Time) func() time.Time {
	if now == nil {
		return time.Now
	}
	return now
}

type commentPayload struct {
	CommentID         int64  `json:"comment_id"`
	IssueNumber       int64  `json:"issue_number"`
	Author            string `json:"author"`
	AuthorID          int64  `json:"author_id"`
	AuthorAssociation string `json:"author_association"`
	Body              string `json:"body"`
	HTMLURL           string `json:"html_url"`
	CreatedAt         string `json:"created_at"`
	UpdatedAt         string `json:"updated_at"`
}

type issueCommentPoller struct {
	client *Client
	owner  string
	repo   string
	full   string
	echo   *plugin.EchoGuard
	now    func() time.Time
	signal string
}

func newIssueCommentPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	var cfg visitConfig
	if err := json.Unmarshal(spec.ConfigJSON, &cfg); err != nil {
		return nil, fmt.Errorf("github: decode poller config: %w", err)
	}
	owner, repo, err := ValidateRepo(cfg.Repo)
	if err != nil {
		return nil, err
	}
	client, err := NewClient(cfg.clientConfig(deps))
	if err != nil {
		return nil, err
	}
	signalName := spec.ID
	if strings.TrimSpace(signalName) == "" {
		signalName = IssueCommentSignal
	}
	return (&issueCommentPoller{
		client: client,
		owner:  owner,
		repo:   repo,
		full:   cfg.Repo,
		echo:   deps.Echo,
		now:    resolveNow(deps.Now),
		signal: signalName,
	}).poll, nil
}

func (p *issueCommentPoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	cur, curSince, err := p.decodeCursor(rawCursor)
	if err != nil {
		return plugin.PollResult{}, err
	}
	querySince := pollQuerySince(rawCursor == "", curSince)
	page, err := p.fetchPage(ctx, cur, querySince)
	if err != nil {
		var rateLimit *RateLimitError
		if errors.As(err, &rateLimit) {
			return plugin.PollResult{RetryAfter: rateLimit.RetryAfter}, err
		}
		return plugin.PollResult{}, err
	}
	if page.notModified {
		cur.Since = curSince.UTC().Format(time.RFC3339Nano)
		return p.cursorResult(cur, nil)
	}
	events, nextCur, err := p.processPage(cur, curSince, querySince, page)
	if err != nil {
		return plugin.PollResult{}, err
	}
	return p.cursorResult(nextCur, events)
}

func pollQuerySince(coldStart bool, watermark time.Time) string {
	if coldStart {
		return watermark.UTC().Truncate(time.Second).Format(time.RFC3339Nano)
	}
	return watermark.UTC().Truncate(time.Second).Add(-time.Second).Format(time.RFC3339Nano)
}

func (p *issueCommentPoller) fetchPage(ctx context.Context, cur commentCursor, querySince string) (issueCommentPage, error) {
	continuation, err := p.client.validateContinuation(cur.NextURL)
	if err != nil {
		return issueCommentPage{}, err
	}
	if continuation != nil && !sameQuerySince(continuation.Query().Get("since"), querySince) {
		continuation = nil
	}
	etag := ""
	if continuation == nil && cur.ETag != "" && cur.ETagSince == querySince {
		etag = cur.ETag
	}
	return p.client.listIssueComments(ctx, p.owner, p.repo, querySince, etag, continuation)
}

func sameQuerySince(got, want string) bool {
	gotTime, err := time.Parse(time.RFC3339Nano, got)
	if err != nil {
		return false
	}
	wantTime, err := time.Parse(time.RFC3339Nano, want)
	if err != nil {
		return false
	}
	return gotTime.Equal(wantTime)
}

func (p *issueCommentPoller) processPage(cur commentCursor, curSince time.Time, querySince string, page issueCommentPage) ([]protocol.EventEnvelope, commentCursor, error) {
	nextSince := curSince
	nextLastID := cur.LastID
	observedAt := p.now().UTC()
	events := make([]protocol.EventEnvelope, 0, len(page.comments))
	for _, comment := range page.comments {
		updated, err := time.Parse(time.RFC3339Nano, comment.UpdatedAt)
		if err != nil {
			return nil, commentCursor{}, fmt.Errorf("github: parse comment updated_at: %w", err)
		}
		if _, err := time.Parse(time.RFC3339Nano, comment.CreatedAt); err != nil {
			return nil, commentCursor{}, fmt.Errorf("github: parse comment created_at: %w", err)
		}
		if updated.Before(curSince) || (updated.Equal(curSince) && comment.ID <= cur.LastID) {
			continue
		}
		if updated.After(nextSince) || (updated.Equal(nextSince) && comment.ID > nextLastID) {
			nextSince = updated
			nextLastID = comment.ID
		}
		if p.isSelfEcho(comment) {
			continue
		}
		event, err := p.buildEvent(comment, updated, observedAt)
		if err != nil {
			return nil, commentCursor{}, err
		}
		events = append(events, event)
	}
	nextCur := commentCursor{
		Since:  nextSince.UTC().Format(time.RFC3339Nano),
		LastID: nextLastID,
	}
	if page.singlePageETag != "" && nextSince.Equal(curSince) && !page.truncated && page.nextURL == "" {
		nextCur.ETag = page.singlePageETag
		nextCur.ETagSince = querySince
	}
	if page.truncated && page.nextURL != "" && nextSince.Equal(curSince) {
		nextCur.NextURL = page.nextURL
	}
	return events, nextCur, nil
}

func (p *issueCommentPoller) cursorResult(cur commentCursor, events []protocol.EventEnvelope) (plugin.PollResult, error) {
	nextCursor, err := encodeCursor(cur)
	if err != nil {
		return plugin.PollResult{}, err
	}
	return plugin.PollResult{Events: events, NextCursor: nextCursor}, nil
}

func (p *issueCommentPoller) decodeCursor(raw string) (commentCursor, time.Time, error) {
	if raw == "" {
		baseline := p.now().UTC().Truncate(time.Second)
		return commentCursor{Since: baseline.Format(time.RFC3339Nano)}, baseline, nil
	}
	var cur commentCursor
	if err := json.Unmarshal([]byte(raw), &cur); err != nil {
		return commentCursor{}, time.Time{}, fmt.Errorf("github: decode cursor: %w", err)
	}
	since, err := time.Parse(time.RFC3339Nano, cur.Since)
	if err != nil {
		return commentCursor{}, time.Time{}, fmt.Errorf("github: parse cursor since: %w", err)
	}
	cur.Since = since.UTC().Format(time.RFC3339Nano)
	return cur, since, nil
}

func encodeCursor(cur commentCursor) (string, error) {
	data, err := json.Marshal(cur)
	if err != nil {
		return "", fmt.Errorf("github: encode cursor: %w", err)
	}
	return string(data), nil
}

func (p *issueCommentPoller) isSelfEcho(comment IssueComment) bool {
	if p.echo == nil {
		return false
	}
	if p.echo.IsSelfEcho(comment.User.Login, comment.Body) {
		return true
	}
	return p.echo.IsSelfEcho(strconv.FormatInt(comment.User.ID, 10), comment.Body)
}

func (p *issueCommentPoller) buildEvent(comment IssueComment, updated, observedAt time.Time) (protocol.EventEnvelope, error) {
	issueNumber, err := parseIssueNumber(comment.IssueURL)
	if err != nil {
		return protocol.EventEnvelope{}, err
	}
	payload, err := json.Marshal(commentPayload{
		CommentID:         comment.ID,
		IssueNumber:       issueNumber,
		Author:            comment.User.Login,
		AuthorID:          comment.User.ID,
		AuthorAssociation: comment.AuthorAssociation,
		Body:              comment.Body,
		HTMLURL:           comment.HTMLURL,
		CreatedAt:         comment.CreatedAt,
		UpdatedAt:         comment.UpdatedAt,
	})
	if err != nil {
		return protocol.EventEnvelope{}, fmt.Errorf("github: encode event payload: %w", err)
	}
	eventID := fmt.Sprintf("%s:%s#%d:%d:%d", IssueCommentSignal, p.full, issueNumber, comment.ID, updated.UTC().UnixNano())
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		OccurredAt:   &updated,
		ObservedAt:   observedAt,
		SignalType:   IssueCommentSignal,
		SignalName:   p.signal,
		ResourceKey:  fmt.Sprintf("%s#%d", p.full, issueNumber),
		Payload:      payload,
	}, nil
}

func parseIssueNumber(issueURL string) (int64, error) {
	parsed, err := url.Parse(strings.TrimSpace(issueURL))
	if err != nil {
		return 0, errors.New("github: invalid issue URL")
	}
	path := strings.TrimRight(parsed.Path, "/")
	idx := strings.LastIndex(path, "/")
	if idx < 0 || idx == len(path)-1 {
		return 0, errors.New("github: issue URL has no issue number")
	}
	number, err := strconv.ParseInt(path[idx+1:], 10, 64)
	if err != nil || number <= 0 {
		return 0, errors.New("github: invalid issue number in issue URL")
	}
	return number, nil
}

type opTarget struct {
	repo        string
	issueNumber int64
}

type targetFIFO struct {
	mu       sync.Mutex
	capacity int
	items    map[string]opTarget
	order    []string
}

func newTargetFIFO(capacity int) *targetFIFO {
	if capacity <= 0 {
		capacity = defaultOpTargetCapacity
	}
	return &targetFIFO{capacity: capacity, items: make(map[string]opTarget)}
}

func (f *targetFIFO) put(operationID string, target opTarget) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.items[operationID]; exists {
		f.items[operationID] = target
		return
	}
	f.items[operationID] = target
	f.order = append(f.order, operationID)
	if len(f.order) > f.capacity {
		oldest := f.order[0]
		f.order[0] = ""
		f.order = f.order[1:]
		delete(f.items, oldest)
	}
}

func (f *targetFIFO) get(operationID string) (opTarget, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	target, ok := f.items[operationID]
	return target, ok
}

type commentIssueHandler struct {
	client   *Client
	fullRepo string
	originID string
	echo     *plugin.EchoGuard
	now      func() time.Time
	targets  *targetFIFO
}

func newCommentIssueHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	var cfg visitConfig
	if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
		return nil, fmt.Errorf("github: decode action config: %w", err)
	}
	fullRepo := ""
	if cfg.Repo != "" {
		if _, _, err := ValidateRepo(cfg.Repo); err != nil {
			return nil, err
		}
		fullRepo = cfg.Repo
	}
	client, err := NewClient(cfg.clientConfig(deps))
	if err != nil {
		return nil, err
	}
	originID := cfg.OriginID
	if originID == "" {
		originID = defaultOriginID
	}
	if _, err := plugin.FormatMarkers(originID, "validate"); err != nil {
		return nil, fmt.Errorf("github: invalid origin_id: %w", err)
	}
	return &commentIssueHandler{
		client:   client,
		fullRepo: fullRepo,
		originID: originID,
		echo:     deps.Echo,
		now:      resolveNow(deps.Now),
		targets:  newTargetFIFO(defaultOpTargetCapacity),
	}, nil
}

func (h *commentIssueHandler) receipt(operationID string, status spi.ActionStatus, remoteRef string) spi.ActionReceipt {
	return spi.ActionReceipt{
		OperationID: operationID,
		Status:      status,
		RemoteRef:   remoteRef,
		ObservedAt:  h.now().UTC(),
	}
}

func (h *commentIssueHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	opID := req.Causal.OperationID
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, ""), err
	}
	var payload struct {
		IssueNumber int64  `json:"issue_number"`
		Body        string `json:"body"`
	}
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, ""), fmt.Errorf("github: decode action payload: %w", err)
	}
	if payload.IssueNumber <= 0 {
		return h.receipt(opID, spi.ActionStatusFailed, ""), errors.New("github: issue_number must be positive")
	}
	if strings.TrimSpace(payload.Body) == "" {
		return h.receipt(opID, spi.ActionStatusFailed, ""), errors.New("github: comment body must not be blank")
	}
	target, err := h.resolveExecuteTarget(req.Causal.ResourceKey, payload.IssueNumber)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, ""), err
	}
	body, err := h.commentBody(payload.Body, opID)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, ""), err
	}
	if h.echo != nil {
		if err := h.echo.RecordOperation(opID); err != nil {
			return h.receipt(opID, spi.ActionStatusFailed, ""), err
		}
	}
	h.targets.put(opID, target)
	owner, repo, _ := strings.Cut(target.repo, "/")
	created, status, err := h.client.CreateIssueComment(ctx, owner, repo, target.issueNumber, body)
	switch status {
	case http.StatusConflict, http.StatusPreconditionFailed:
		return h.receipt(opID, spi.ActionStatusConflict, ""), nil
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity:
		return h.receipt(opID, spi.ActionStatusFailed, ""), nil
	}
	if err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, ""), err
	}
	ref := fmt.Sprintf("%s%s#%d:%d", remoteRefPrefix, target.repo, target.issueNumber, created.ID)
	return h.receipt(opID, spi.ActionStatusSucceeded, ref), nil
}

func (h *commentIssueHandler) commentBody(body, operationID string) (string, error) {
	markers, err := plugin.FormatMarkers(h.originID, operationID)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(body, "\n") {
		body += "\n"
	}
	return body + markers, nil
}

func (h *commentIssueHandler) resolveExecuteTarget(resourceKey string, issueNumber int64) (opTarget, error) {
	if h.fullRepo != "" {
		return opTarget{repo: h.fullRepo, issueNumber: issueNumber}, nil
	}
	target, ok := parseResourceTarget(resourceKey)
	if !ok {
		return opTarget{}, errors.New("github: causal resource key must identify owner/repo#issue")
	}
	if target.issueNumber != issueNumber {
		return opTarget{}, errors.New("github: causal resource issue does not match action issue_number")
	}
	return target, nil
}

func parseResourceTarget(resourceKey string) (opTarget, bool) {
	repo, issuePart, ok := strings.Cut(resourceKey, "#")
	if !ok || repo == "" || issuePart == "" || strings.Contains(issuePart, "#") {
		return opTarget{}, false
	}
	if _, _, err := ValidateRepo(repo); err != nil {
		return opTarget{}, false
	}
	issueNumber, err := strconv.ParseInt(issuePart, 10, 64)
	if err != nil || issueNumber <= 0 {
		return opTarget{}, false
	}
	return opTarget{repo: repo, issueNumber: issueNumber}, true
}

func (h *commentIssueHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	target, ok := h.resolveTarget(operationID, remoteRef)
	if !ok {
		return h.receipt(operationID, spi.ActionStatusUnknown, ""), nil
	}
	owner, repo, ok := strings.Cut(target.repo, "/")
	if !ok {
		return h.receipt(operationID, spi.ActionStatusUnknown, ""), nil
	}
	comments, truncated, err := h.listForReconcile(ctx, owner, repo, target.issueNumber)
	if errors.Is(err, errReconcileUnknown) {
		return h.receipt(operationID, spi.ActionStatusUnknown, ""), nil
	}
	if err != nil {
		return h.receipt(operationID, spi.ActionStatusUnknown, ""), err
	}
	for _, comment := range comments {
		for _, marker := range plugin.ExtractAllMarkers(comment.Body) {
			if marker.OperationID == operationID {
				ref := fmt.Sprintf("%s%s#%d:%d", remoteRefPrefix, target.repo, target.issueNumber, comment.ID)
				return h.receipt(operationID, spi.ActionStatusSucceeded, ref), nil
			}
		}
	}
	if truncated {
		return h.receipt(operationID, spi.ActionStatusUnknown, ""), nil
	}
	return h.receipt(operationID, spi.ActionStatusFailed, ""), nil
}

func (h *commentIssueHandler) listForReconcile(ctx context.Context, owner, repo string, issueNumber int64) ([]IssueComment, bool, error) {
	comments, status, truncated, err := h.client.ListCommentsForIssue(ctx, owner, repo, issueNumber)
	if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound {
		return nil, false, errReconcileUnknown
	}
	if err != nil {
		return nil, false, err
	}
	return comments, truncated, nil
}

func (h *commentIssueHandler) resolveTarget(operationID, remoteRef string) (opTarget, bool) {
	if remoteRef != "" {
		if target, ok := parseRemoteRef(remoteRef); ok {
			return target, true
		}
	}
	return h.targets.get(operationID)
}

func parseRemoteRef(ref string) (opTarget, bool) {
	rest, ok := strings.CutPrefix(ref, remoteRefPrefix)
	if !ok {
		return opTarget{}, false
	}
	repo, tail, ok := strings.Cut(rest, "#")
	if !ok {
		return opTarget{}, false
	}
	if _, _, err := ValidateRepo(repo); err != nil {
		return opTarget{}, false
	}
	issuePart, _, ok := strings.Cut(tail, ":")
	if !ok {
		return opTarget{}, false
	}
	issueNumber, err := strconv.ParseInt(issuePart, 10, 64)
	if err != nil || issueNumber <= 0 {
		return opTarget{}, false
	}
	return opTarget{repo: repo, issueNumber: issueNumber}, true
}
