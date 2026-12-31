package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	PullRequestStateSignal = "github_pr_state"
	prStateCursorCapacity  = 4096
)

type prStateConfig struct {
	Repo     string `json:"repo"`
	TokenRef string `json:"token_ref"`
	BaseURL  string `json:"base_url"`
}

type prWatermark struct {
	Sig string `json:"sig"`
	Rev uint64 `json:"rev"`
}

type prStateCursor struct {
	Seen  map[string]prWatermark `json:"seen"`
	Order []string               `json:"order"`
	ETag  string                 `json:"etag,omitempty"`
}

type prStatePayload struct {
	PRNumber  int64    `json:"pr_number"`
	State     string   `json:"state"`
	HeadSHA   string   `json:"head_sha"`
	HeadRef   string   `json:"head_ref"`
	BaseRef   string   `json:"base_ref"`
	Draft     bool     `json:"draft"`
	Merged    bool     `json:"merged"`
	Labels    []string `json:"labels"`
	Author    string   `json:"author"`
	Revision  uint64   `json:"revision"`
	UpdatedAt string   `json:"updated_at"`
}

type prStatePoller struct {
	client *Client
	owner  string
	repo   string
	full   string
	now    func() time.Time
	signal string
}

func newPullRequestStatePoller(spec spi.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	var cfg prStateConfig
	if err := json.Unmarshal(spec.ConfigJSON, &cfg); err != nil {
		return nil, fmt.Errorf("github: decode PR state poller config: %w", err)
	}
	owner, repo, err := ValidateRepo(cfg.Repo)
	if err != nil {
		return nil, err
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
	signalName := spec.ID
	if strings.TrimSpace(signalName) == "" {
		signalName = PullRequestStateSignal
	}
	return (&prStatePoller{
		client: client,
		owner:  owner,
		repo:   repo,
		full:   cfg.Repo,
		now:    resolveNow(deps.Now),
		signal: signalName,
	}).poll, nil
}

func (p *prStatePoller) poll(ctx context.Context, rawCursor string) (plugin.PollResult, error) {
	cur, err := decodePRStateCursor(rawCursor)
	if err != nil {
		return plugin.PollResult{}, err
	}
	prs, singlePageETag, notModified, err := p.client.ListPullRequests(ctx, p.owner, p.repo, cur.ETag)
	if err != nil {
		var rateLimit *RateLimitError
		if errors.As(err, &rateLimit) {
			return plugin.PollResult{RetryAfter: rateLimit.RetryAfter}, err
		}
		return plugin.PollResult{}, err
	}
	if notModified {
		if singlePageETag != "" {
			cur.ETag = singlePageETag
		}
		return p.cursorResult(cur, []protocol.EventEnvelope{})
	}
	nextCur := cur.clone()
	nextCur.ETag = singlePageETag
	events, err := p.applySnapshots(&nextCur, prs)
	if err != nil {
		return plugin.PollResult{}, err
	}
	return p.cursorResult(nextCur, events)
}

func (c prStateCursor) clone() prStateCursor {
	next := prStateCursor{
		Seen:  make(map[string]prWatermark, len(c.Seen)),
		Order: append([]string(nil), c.Order...),
		ETag:  c.ETag,
	}
	for key, mark := range c.Seen {
		next.Seen[key] = mark
	}
	if next.Order == nil {
		next.Order = []string{}
	}
	return next
}

func (p *prStatePoller) applySnapshots(cur *prStateCursor, prs []PullRequest) ([]protocol.EventEnvelope, error) {
	observedAt := p.now().UTC()
	events := make([]protocol.EventEnvelope, 0, len(prs))
	for _, pr := range prs {
		state := normPRState(pr)
		labels := canonicalPRLabels(pr.Labels)
		updated := pr.UpdatedAt.UTC()
		sig := prStateSignature(state, pr, labels, updated)
		key := strconv.FormatInt(pr.Number, 10)
		prev, seen := cur.Seen[key]
		if seen && prev.Sig == sig {
			continue
		}
		rev := nextPRRevision(prev, seen, updated)
		event, err := p.buildEvent(pr, state, labels, rev, updated, observedAt)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
		recordPRWatermark(cur, key, prWatermark{Sig: sig, Rev: rev}, seen)
	}
	return events, nil
}

func recordPRWatermark(cur *prStateCursor, key string, mark prWatermark, seen bool) {
	cur.Seen[key] = mark
	if seen {
		return
	}
	if len(cur.Order) >= prStateCursorCapacity {
		oldest := cur.Order[0]
		delete(cur.Seen, oldest)
		cur.Order = append(cur.Order[1:], key)
		return
	}
	cur.Order = append(cur.Order, key)
}

func nextPRRevision(prev prWatermark, seen bool, updated time.Time) uint64 {
	tsRev := uint64(max(int64(1), updated.UnixMicro()))
	if seen && tsRev <= prev.Rev {
		return prev.Rev + 1
	}
	return tsRev
}

func prStateSignature(state string, pr PullRequest, labels []string, updated time.Time) string {
	return fmt.Sprintf("%s|%s|%t|%s|%s", state, pr.HeadSHA, pr.Draft, labelsDigest(labels), updated.Format(time.RFC3339Nano))
}

func normPRState(pr PullRequest) string {
	if pr.Merged {
		return "merged"
	}
	return strings.ToLower(pr.State)
}

func canonicalPRLabels(labels []string) []string {
	if len(labels) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(labels))
	out := make([]string, 0, len(labels))
	for _, label := range labels {
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		out = append(out, label)
	}
	slices.Sort(out)
	return out
}

func labelsDigest(labels []string) string {
	if labels == nil {
		labels = []string{}
	}
	data, err := json.Marshal(labels)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])[:16]
}

func (p *prStatePoller) buildEvent(pr PullRequest, state string, labels []string, rev uint64, updated, observedAt time.Time) (protocol.EventEnvelope, error) {
	payload, err := json.Marshal(prStatePayload{
		PRNumber:  pr.Number,
		State:     state,
		HeadSHA:   pr.HeadSHA,
		HeadRef:   pr.HeadRef,
		BaseRef:   pr.BaseRef,
		Draft:     pr.Draft,
		Merged:    pr.Merged,
		Labels:    labels,
		Author:    pr.Author,
		Revision:  rev,
		UpdatedAt: updated.Format(time.RFC3339Nano),
	})
	if err != nil {
		return protocol.EventEnvelope{}, fmt.Errorf("github: encode PR state payload: %w", err)
	}
	eventID := fmt.Sprintf("%s:%s#%d:%d", PullRequestStateSignal, p.full, pr.Number, rev)
	occurredAt := updated
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		OccurredAt:   &occurredAt,
		ObservedAt:   observedAt,
		SignalType:   PullRequestStateSignal,
		SignalName:   p.signal,
		ResourceKey:  fmt.Sprintf("%s#%d", p.full, pr.Number),
		Payload:      payload,
	}, nil
}

func (p *prStatePoller) cursorResult(cur prStateCursor, events []protocol.EventEnvelope) (plugin.PollResult, error) {
	nextCursor, err := encodePRStateCursor(cur)
	if err != nil {
		return plugin.PollResult{}, err
	}
	return plugin.PollResult{Events: events, NextCursor: nextCursor}, nil
}

func decodePRStateCursor(raw string) (prStateCursor, error) {
	if raw == "" {
		return prStateCursor{Seen: make(map[string]prWatermark), Order: []string{}}, nil
	}
	var cur *prStateCursor
	if err := json.Unmarshal([]byte(raw), &cur); err != nil {
		return prStateCursor{}, fmt.Errorf("github: decode PR state cursor: %w", err)
	}
	if cur == nil {
		return prStateCursor{}, errors.New("github: decode PR state cursor: cursor must be a JSON object")
	}
	if cur.Seen == nil {
		cur.Seen = make(map[string]prWatermark)
	}
	cur.Order = normalizePRCursorOrder(cur.Seen, cur.Order)
	return *cur, nil
}

func normalizePRCursorOrder(seen map[string]prWatermark, order []string) []string {
	normalized := make([]string, 0, len(seen))
	kept := make(map[string]struct{}, len(seen))
	for _, key := range order {
		if _, exists := seen[key]; !exists {
			continue
		}
		if _, dup := kept[key]; dup {
			continue
		}
		kept[key] = struct{}{}
		normalized = append(normalized, key)
	}
	missing := make([]string, 0, len(seen)-len(normalized))
	for key := range seen {
		if _, ok := kept[key]; !ok {
			missing = append(missing, key)
		}
	}
	slices.Sort(missing)
	normalized = append(normalized, missing...)
	if len(normalized) > prStateCursorCapacity {
		overflow := len(normalized) - prStateCursorCapacity
		for _, key := range normalized[:overflow] {
			delete(seen, key)
		}
		normalized = append([]string(nil), normalized[overflow:]...)
	}
	return normalized
}

func encodePRStateCursor(cur prStateCursor) (string, error) {
	if cur.Seen == nil {
		cur.Seen = make(map[string]prWatermark)
	}
	if cur.Order == nil {
		cur.Order = []string{}
	}
	data, err := json.Marshal(cur)
	if err != nil {
		return "", fmt.Errorf("github: encode PR state cursor: %w", err)
	}
	return string(data), nil
}
