package github

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	ChecksRollupSignal = "github_checks_rollup"
	PullReviewSignal   = "github_pr_review"

	defaultMaxOpenPRs   = 50
	defaultMinApprovals = 1
)

type checksReviewConfig struct {
	Repo         string `json:"repo"`
	TokenRef     string `json:"token_ref"`
	BaseURL      string `json:"base_url"`
	MaxOpenPRs   *int   `json:"max_open_prs"`
	MinApprovals *int   `json:"min_approvals"`
}

type checksRollupPayload struct {
	PRNumber      int64  `json:"pr_number"`
	HeadSHA       string `json:"head_sha"`
	Conclusion    string `json:"conclusion"`
	TotalChecks   int    `json:"total_checks"`
	PassedChecks  int    `json:"passed_checks"`
	FailedChecks  int    `json:"failed_checks"`
	PendingChecks int    `json:"pending_checks"`
	Revision      uint64 `json:"revision"`
}

type pullReviewPayload struct {
	PRNumber         int64    `json:"pr_number"`
	HeadSHA          string   `json:"head_sha"`
	Verdict          string   `json:"verdict"`
	Approvals        int      `json:"approvals"`
	ChangesRequested int      `json:"changes_requested"`
	Reviewers        []string `json:"reviewers"`
	Revision         uint64   `json:"revision"`
}

type checksReviewPoller struct {
	client       *Client
	owner        string
	repo         string
	full         string
	now          func() time.Time
	signalName   string
	signalType   string
	maxOpenPRs   int
	minApprovals int
}

func newChecksRollupPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	return newChecksReviewPoller(spec, deps, ChecksRollupSignal)
}

func newPullReviewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	return newChecksReviewPoller(spec, deps, PullReviewSignal)
}

func newChecksReviewPoller(spec spi.CollectorSpec, deps plugin.ProviderDeps, signalType string) (plugin.PollFunc, error) {
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	var cfg checksReviewConfig
	if err := json.Unmarshal(spec.ConfigJSON, &cfg); err != nil {
		return nil, fmt.Errorf("github: decode %s poller config: %w", signalType, err)
	}
	owner, repo, err := ValidateRepo(cfg.Repo)
	if err != nil {
		return nil, err
	}
	maxOpenPRs := defaultMaxOpenPRs
	if cfg.MaxOpenPRs != nil {
		if *cfg.MaxOpenPRs <= 0 {
			return nil, errors.New("github: max_open_prs must be positive")
		}
		maxOpenPRs = *cfg.MaxOpenPRs
	}
	minApprovals := defaultMinApprovals
	if signalType == PullReviewSignal && cfg.MinApprovals != nil {
		if *cfg.MinApprovals <= 0 {
			return nil, errors.New("github: min_approvals must be positive")
		}
		minApprovals = *cfg.MinApprovals
	}
	client, err := NewClient(ClientConfig{
		BaseURL:    cfg.BaseURL,
		TokenRef:   cfg.TokenRef,
		Secrets:    deps.Secrets,
		HTTPClient: deps.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	signalName := strings.TrimSpace(spec.ID)
	if signalName == "" {
		signalName = signalType
	}
	return (&checksReviewPoller{
		client:       client,
		owner:        owner,
		repo:         repo,
		full:         cfg.Repo,
		now:          resolveNow(deps.Now),
		signalName:   signalName,
		signalType:   signalType,
		maxOpenPRs:   maxOpenPRs,
		minApprovals: minApprovals,
	}).poll, nil
}

func (p *checksReviewPoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	cur, err := decodePRStateCursor(rawCursor)
	if err != nil {
		return plugin.PollResult{}, err
	}
	prs, err := p.client.ListOpenPullRequests(ctx, p.owner, p.repo)
	if err != nil {
		return rateLimitedPollResult(err)
	}
	selected := selectChecksReviewPRs(prs, p.maxOpenPRs)
	nextCur := cur.clone()
	nextCur.ETag = ""
	observedAt := p.now().UTC()
	events := make([]protocol.EventEnvelope, 0, len(selected))
	for _, pr := range selected {
		event, changed, err := p.pollPullRequest(ctx, &nextCur, pr, observedAt)
		if err != nil {
			return rateLimitedPollResult(err)
		}
		if changed {
			events = append(events, event)
		}
	}
	return p.cursorResult(nextCur, events)
}

func rateLimitedPollResult(err error) (plugin.PollResult, error) {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return plugin.PollResult{RetryAfter: rateLimit.RetryAfter}, err
	}
	return plugin.PollResult{}, err
}

func selectChecksReviewPRs(prs []PullRequest, limit int) []PullRequest {
	selected := append([]PullRequest(nil), prs...)
	slices.SortFunc(selected, func(a, b PullRequest) int { return cmp.Compare(a.Number, b.Number) })
	if len(selected) > limit {
		selected = selected[:limit]
	}
	slices.SortStableFunc(selected, func(a, b PullRequest) int {
		switch {
		case a.UpdatedAt.Before(b.UpdatedAt):
			return -1
		case a.UpdatedAt.After(b.UpdatedAt):
			return 1
		default:
			return cmp.Compare(a.Number, b.Number)
		}
	})
	return selected
}

func (p *checksReviewPoller) pollPullRequest(ctx context.Context, cur *prStateCursor, pr PullRequest, observedAt time.Time) (protocol.EventEnvelope, bool, error) {
	key := strconv.FormatInt(pr.Number, 10)
	switch p.signalType {
	case ChecksRollupSignal:
		runs, truncated, err := p.client.ListCheckRunsForRef(ctx, p.owner, p.repo, pr.HeadSHA)
		if err != nil {
			return protocol.EventEnvelope{}, false, err
		}
		conclusion, total, passed, failed, pending := rollupChecks(runs, truncated)
		sig := checksRollupSignature(pr.HeadSHA, conclusion, passed, failed, pending)
		prev, seen := cur.Seen[key]
		if seen && prev.Sig == sig {
			return protocol.EventEnvelope{}, false, nil
		}
		rev := nextChecksReviewRevision(prev, seen)
		event, err := p.buildChecksEvent(pr, conclusion, total, passed, failed, pending, rev, observedAt)
		if err != nil {
			return protocol.EventEnvelope{}, false, err
		}
		recordPRWatermark(cur, key, prWatermark{Sig: sig, Rev: rev}, seen)
		return event, true, nil
	case PullReviewSignal:
		reviews, truncated, err := p.client.ListPullReviews(ctx, p.owner, p.repo, pr.Number)
		if err != nil {
			return protocol.EventEnvelope{}, false, err
		}
		verdict, approvals, changesRequested, reviewers := aggregatePullReviews(reviews, pr.Author, pr.HeadSHA, p.minApprovals, truncated)
		sig := pullReviewSignature(pr.HeadSHA, verdict, approvals, changesRequested, reviewers)
		prev, seen := cur.Seen[key]
		if seen && prev.Sig == sig {
			return protocol.EventEnvelope{}, false, nil
		}
		rev := nextChecksReviewRevision(prev, seen)
		event, err := p.buildReviewEvent(pr, verdict, approvals, changesRequested, reviewers, rev, observedAt)
		if err != nil {
			return protocol.EventEnvelope{}, false, err
		}
		recordPRWatermark(cur, key, prWatermark{Sig: sig, Rev: rev}, seen)
		return event, true, nil
	default:
		return protocol.EventEnvelope{}, false, fmt.Errorf("github: unsupported checks review signal %q", p.signalType)
	}
}

func nextChecksReviewRevision(prev prWatermark, seen bool) uint64 {
	if !seen {
		return 1
	}
	return prev.Rev + 1
}

func rollupChecks(runs []CheckRun, truncated bool) (conclusion string, total, passed, failed, pending int) {
	deduped := make(map[string]CheckRun, len(runs))
	for _, run := range runs {
		key := strings.TrimSpace(run.Name)
		if key == "" {
			key = fmt.Sprintf("#%d", run.ID)
		}
		existing, ok := deduped[key]
		if !ok || run.ID > existing.ID {
			deduped[key] = run
		}
	}
	total = len(deduped)
	for _, run := range deduped {
		if strings.ToLower(run.Status) != "completed" {
			pending++
			continue
		}
		switch strings.ToLower(run.Conclusion) {
		case "success", "neutral", "skipped":
			passed++
		default:
			failed++
		}
	}
	switch {
	case truncated || total == 0 || pending > 0:
		conclusion = "pending"
	case failed > 0:
		conclusion = "failure"
	default:
		conclusion = "success"
	}
	return conclusion, total, passed, failed, pending
}

func checksRollupSignature(headSHA, conclusion string, passed, failed, pending int) string {
	return fmt.Sprintf("%s|%s|%d|%d|%d", headSHA, conclusion, passed, failed, pending)
}

func aggregatePullReviews(reviews []PullReview, author, headSHA string, minApprovals int, truncated bool) (verdict string, approvals, changesRequested int, reviewers []string) {
	ordered := append([]PullReview(nil), reviews...)
	slices.SortStableFunc(ordered, func(a, b PullReview) int {
		switch {
		case a.SubmittedAt.Before(b.SubmittedAt):
			return -1
		case a.SubmittedAt.After(b.SubmittedAt):
			return 1
		default:
			return cmp.Compare(a.ID, b.ID)
		}
	})
	decisions := make(map[string]string)
	author = strings.TrimSpace(author)
	for _, review := range ordered {
		login := strings.TrimSpace(review.UserLogin)
		if login == "" || strings.EqualFold(login, author) {
			continue
		}
		key := strings.ToLower(login)
		switch strings.ToUpper(strings.TrimSpace(review.State)) {
		case "COMMENTED", "PENDING":
			continue
		case "DISMISSED":
			delete(decisions, key)
		case "CHANGES_REQUESTED":
			decisions[key] = "CHANGES_REQUESTED"
		case "APPROVED":
			if review.CommitID == headSHA {
				decisions[key] = "APPROVED"
			}
		}
	}
	reviewers = make([]string, 0, len(decisions))
	for login, decision := range decisions {
		switch decision {
		case "APPROVED":
			approvals++
			reviewers = append(reviewers, login)
		case "CHANGES_REQUESTED":
			changesRequested++
		}
	}
	slices.Sort(reviewers)
	switch {
	case truncated:
		verdict = "PENDING"
	case changesRequested > 0:
		verdict = "CHANGES_REQUESTED"
	case approvals >= minApprovals:
		verdict = "APPROVED"
	default:
		verdict = "PENDING"
	}
	return verdict, approvals, changesRequested, reviewers
}

func pullReviewSignature(headSHA, verdict string, approvals, changesRequested int, reviewers []string) string {
	return fmt.Sprintf("%s|%s|%d|%d|%s", headSHA, verdict, approvals, changesRequested, strings.Join(reviewers, ","))
}

func (p *checksReviewPoller) buildChecksEvent(pr PullRequest, conclusion string, total, passed, failed, pending int, rev uint64, observedAt time.Time) (protocol.EventEnvelope, error) {
	payload, err := json.Marshal(checksRollupPayload{
		PRNumber:      pr.Number,
		HeadSHA:       pr.HeadSHA,
		Conclusion:    conclusion,
		TotalChecks:   total,
		PassedChecks:  passed,
		FailedChecks:  failed,
		PendingChecks: pending,
		Revision:      rev,
	})
	if err != nil {
		return protocol.EventEnvelope{}, fmt.Errorf("github: encode checks rollup payload: %w", err)
	}
	eventID := fmt.Sprintf("%s:%s#%d:%d", ChecksRollupSignal, p.full, pr.Number, rev)
	occurredAt := pr.UpdatedAt.UTC()
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		OccurredAt:   &occurredAt,
		ObservedAt:   observedAt,
		SignalType:   ChecksRollupSignal,
		SignalName:   p.signalName,
		ResourceKey:  fmt.Sprintf("%s#%d", p.full, pr.Number),
		Payload:      payload,
	}, nil
}

func (p *checksReviewPoller) buildReviewEvent(pr PullRequest, verdict string, approvals, changesRequested int, reviewers []string, rev uint64, observedAt time.Time) (protocol.EventEnvelope, error) {
	if reviewers == nil {
		reviewers = []string{}
	}
	payload, err := json.Marshal(pullReviewPayload{
		PRNumber:         pr.Number,
		HeadSHA:          pr.HeadSHA,
		Verdict:          verdict,
		Approvals:        approvals,
		ChangesRequested: changesRequested,
		Reviewers:        reviewers,
		Revision:         rev,
	})
	if err != nil {
		return protocol.EventEnvelope{}, fmt.Errorf("github: encode pull review payload: %w", err)
	}
	eventID := fmt.Sprintf("%s:%s#%d:%d", PullReviewSignal, p.full, pr.Number, rev)
	occurredAt := pr.UpdatedAt.UTC()
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		OccurredAt:   &occurredAt,
		ObservedAt:   observedAt,
		SignalType:   PullReviewSignal,
		SignalName:   p.signalName,
		ResourceKey:  fmt.Sprintf("%s#%d", p.full, pr.Number),
		Payload:      payload,
	}, nil
}

func (p *checksReviewPoller) cursorResult(cur prStateCursor, events []protocol.EventEnvelope) (plugin.PollResult, error) {
	nextCursor, err := encodePRStateCursor(cur)
	if err != nil {
		return plugin.PollResult{}, err
	}
	return plugin.PollResult{Events: events, NextCursor: nextCursor}, nil
}
