// Package nibprovider implements the pure-HTTP nib provider: cluster
// introspection signals, the generic task escape hatch, and the local
// emergency alert channel. It imports no nib SDK packages.
package nibprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	defaultHTTPTimeout   = 10 * time.Second
	maxResponseBodyBytes = 4 << 20
	minRetryAfter        = time.Second
	defaultEventPageSize = 100
	eventsPath           = "/api/v1/events"
	workersPath          = "/api/v1/workers"
	decisionsPath        = "/api/v1/decisions"
)

// ClientConfig configures the pure-HTTP nib REST client.
type ClientConfig struct {
	BaseURL    string
	TokenRef   string
	Secrets    plugin.SecretResolver
	HTTPClient *http.Client
}

// RateLimitError reports an HTTP 429 response and the server-provided backoff.
type RateLimitError struct {
	StatusCode int
	RetryAfter time.Duration
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("nib: rate limited (status %d), retry after %s", e.StatusCode, e.RetryAfter)
}

type statusError struct {
	method     string
	path       string
	statusCode int
	retryAfter time.Duration
}

func (e *statusError) Error() string {
	return fmt.Sprintf("nib: %s %s returned HTTP %d", e.method, e.path, e.statusCode)
}

func statusCodeOf(err error) (int, bool) {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return rateLimit.StatusCode, true
	}
	var status *statusError
	if errors.As(err, &status) {
		return status.statusCode, true
	}
	return 0, false
}

func isStatus(err error, code int) bool {
	got, ok := statusCodeOf(err)
	return ok && got == code
}

// TaskEventFilter narrows one incremental task-event journal page.
type TaskEventFilter struct {
	AfterCursor uint64
	Limit       int
	Namespace   string
	TaskID      string
}

// TaskEvent is one journal event projected by the pure-HTTP client.
type TaskEvent struct {
	Cursor          uint64
	EventID         string
	Type            string
	Namespace       string
	Service         string
	OwnerKind       string
	OwnerID         string
	RunID           string
	TaskID          string
	Generation      uint64
	Timestamp       time.Time
	Payload         json.RawMessage
	NervDiagDepth   *int
	DiagDepth       *int
	Status          string
	WaitingHumanSec *int64
}

// TaskEventPage is one cursor page of task events.
type TaskEventPage struct {
	Events         []TaskEvent
	NextCursor     uint64
	EarliestCursor uint64
	Gap            bool
}

// WorkerView is the introspected projection of one nib worker.
type WorkerView struct {
	ProcessID       string
	AppID           string
	Status          string
	QueueDepth      int
	ActiveSlots     int
	MaxConcurrency  int
	PendingClaims   int
	LastHeartbeatAt time.Time
}

// WorkersPage is the ListWorkers projection.
type WorkersPage struct {
	Workers           []WorkerView
	PendingQueueDepth int
}

// DecisionFilter narrows the ListDecisions query.
type DecisionFilter struct {
	OwnerNamespace string
	OwnerKind      string
	OwnerID        string
	OwnerSubID     string
	TaskID         string
	Status         string
}

// Decision is one human decision projected by the pure-HTTP client.
type Decision struct {
	ID         string
	TaskID     string
	Status     string
	Prompt     string
	CreatedAt  time.Time
	AnsweredAt time.Time
}

// Client is a pure-HTTP REST client for the nib control plane.
type Client struct {
	baseURL    string
	tokenRef   string
	secrets    plugin.SecretResolver
	httpClient *http.Client
}

// NewClient validates configuration and builds a pure-HTTP nib client.
func NewClient(cfg ClientConfig) (*Client, error) {
	baseURL, err := normalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	tokenRef := strings.TrimSpace(cfg.TokenRef)
	var secrets plugin.SecretResolver
	if tokenRef != "" {
		if _, err := plugin.ParseSecretRef(tokenRef); err != nil {
			return nil, fmt.Errorf("nib: invalid token_ref: %w", err)
		}
		if isNilSecretResolver(cfg.Secrets) {
			return nil, errors.New("nib: token_ref requires a secret resolver")
		}
		secrets = cfg.Secrets
	}
	return &Client{
		baseURL:    baseURL,
		tokenRef:   tokenRef,
		secrets:    secrets,
		httpClient: newBoundedHTTPClient(cfg.HTTPClient),
	}, nil
}

func normalizeBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("nib: base_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", errors.New("nib: invalid base_url")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("nib: unsupported base_url scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", errors.New("nib: base_url must include a host")
	}
	if parsed.User != nil {
		return "", errors.New("nib: base_url must not include embedded credentials")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || strings.Contains(trimmed, "#") {
		return "", errors.New("nib: base_url must not include a query or fragment")
	}
	normalized := strings.TrimRight(trimmed, "/")
	normalized = scheme + normalized[len(parsed.Scheme):]
	return normalized, nil
}

func isNilSecretResolver(resolver plugin.SecretResolver) bool {
	if resolver == nil {
		return true
	}
	value := reflect.ValueOf(resolver)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func newBoundedHTTPClient(base *http.Client) *http.Client {
	if base == nil {
		return &http.Client{Timeout: defaultHTTPTimeout}
	}
	cloned := *base
	if cloned.Timeout <= 0 || cloned.Timeout > defaultHTTPTimeout {
		cloned.Timeout = defaultHTTPTimeout
	}
	return &cloned
}

// ListTaskEvents fetches one incremental page from the nib event journal.
func (c *Client) ListTaskEvents(ctx context.Context, filter TaskEventFilter) (TaskEventPage, error) {
	query := url.Values{}
	if filter.AfterCursor > 0 {
		query.Set("after_cursor", strconv.FormatUint(filter.AfterCursor, 10))
	}
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultEventPageSize
	}
	query.Set("limit", strconv.Itoa(limit))
	if namespace := strings.TrimSpace(filter.Namespace); namespace != "" {
		query.Set("namespace", namespace)
	}
	if taskID := strings.TrimSpace(filter.TaskID); taskID != "" {
		query.Set("task_id", taskID)
	}
	body, _, err := c.do(ctx, http.MethodGet, eventsPath, query)
	if err != nil {
		return TaskEventPage{}, err
	}
	var wire struct {
		Events         []wireTaskEvent `json:"events"`
		NextCursor     uint64          `json:"next_cursor"`
		EarliestCursor uint64          `json:"earliest_cursor"`
		Gap            bool            `json:"gap"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return TaskEventPage{}, fmt.Errorf("nib: decode task events: %w", err)
	}
	page := TaskEventPage{
		Events:         make([]TaskEvent, 0, len(wire.Events)),
		NextCursor:     wire.NextCursor,
		EarliestCursor: wire.EarliestCursor,
		Gap:            wire.Gap,
	}
	for _, ev := range wire.Events {
		out := TaskEvent{
			Cursor:     ev.Cursor,
			EventID:    ev.EventID,
			Type:       ev.Type,
			Namespace:  ev.Namespace,
			Service:    ev.Service,
			OwnerKind:  ev.OwnerKind,
			OwnerID:    ev.OwnerID,
			RunID:      ev.RunID,
			TaskID:     ev.TaskID,
			Generation: ev.Generation,
			Timestamp:  ev.Timestamp.Time,
			Status:     ev.Status,
		}
		if len(ev.Payload) > 0 {
			out.Payload = append(json.RawMessage(nil), ev.Payload...)
		}
		if ev.NervDiagDepth != nil {
			value := int(*ev.NervDiagDepth)
			out.NervDiagDepth = &value
		}
		if ev.DiagDepth != nil {
			value := int(*ev.DiagDepth)
			out.DiagDepth = &value
		}
		if ev.WaitingHumanSec != nil {
			value := int64(*ev.WaitingHumanSec)
			out.WaitingHumanSec = &value
		}
		page.Events = append(page.Events, out)
	}
	return page, nil
}

// ListWorkers fetches the worker registry snapshot.
func (c *Client) ListWorkers(ctx context.Context, includeDead bool) (WorkersPage, error) {
	query := url.Values{}
	if includeDead {
		query.Set("include_dead", "true")
	}
	body, _, err := c.do(ctx, http.MethodGet, workersPath, query)
	if err != nil {
		return WorkersPage{}, err
	}
	var wire struct {
		Workers           []wireWorkerView `json:"workers"`
		PendingQueueDepth flexInt          `json:"pending_queue_depth"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return WorkersPage{}, fmt.Errorf("nib: decode workers: %w", err)
	}
	page := WorkersPage{
		Workers:           make([]WorkerView, 0, len(wire.Workers)),
		PendingQueueDepth: int(wire.PendingQueueDepth),
	}
	for _, worker := range wire.Workers {
		view := WorkerView{
			ProcessID:       worker.ProcessID,
			AppID:           worker.AppID,
			Status:          worker.Status,
			PendingClaims:   decodeCount(worker.PendingClaims),
			LastHeartbeatAt: worker.LastHeartbeatAt.Time,
		}
		if worker.QueueDepth != nil {
			view.QueueDepth = int(*worker.QueueDepth)
		}
		if worker.ActiveSlots != nil {
			view.ActiveSlots = int(*worker.ActiveSlots)
		}
		if worker.MaxConcurrency != nil {
			view.MaxConcurrency = int(*worker.MaxConcurrency)
		}
		page.Workers = append(page.Workers, view)
	}
	return page, nil
}

// ListDecisions fetches human decisions matching filter.
func (c *Client) ListDecisions(ctx context.Context, filter DecisionFilter) ([]Decision, error) {
	query := url.Values{}
	setQueryValue(query, "owner_namespace", filter.OwnerNamespace)
	setQueryValue(query, "owner_kind", filter.OwnerKind)
	setQueryValue(query, "owner_id", filter.OwnerID)
	setQueryValue(query, "owner_sub_id", filter.OwnerSubID)
	setQueryValue(query, "task_id", filter.TaskID)
	setQueryValue(query, "status", filter.Status)
	body, _, err := c.do(ctx, http.MethodGet, decisionsPath, query)
	if err != nil {
		return nil, err
	}
	var wire struct {
		Decisions []wireDecision `json:"decisions"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("nib: decode decisions: %w", err)
	}
	decisions := make([]Decision, 0, len(wire.Decisions))
	for _, d := range wire.Decisions {
		decisions = append(decisions, Decision{
			ID:         d.ID,
			TaskID:     d.TaskID,
			Status:     d.Status,
			Prompt:     d.Prompt,
			CreatedAt:  d.CreatedAt.Time,
			AnsweredAt: d.AnsweredAt.Time,
		})
	}
	return decisions, nil
}

func setQueryValue(query url.Values, key, value string) {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		query.Set(key, trimmed)
	}
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values) ([]byte, http.Header, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	target := c.baseURL + path
	if encoded := query.Encode(); encoded != "" {
		target += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("nib: build %s request", method)
	}
	req.Header.Set("Accept", "application/json")
	if c.tokenRef != "" {
		secret, err := c.secrets.Resolve(ctx, c.tokenRef)
		if err != nil {
			return nil, nil, safeSecretResolveError(err)
		}
		req.Header.Set("Authorization", "Bearer "+secret.Value())
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, nil, safeTransportError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, resp.Header, &RateLimitError{
			StatusCode: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		return nil, nil, safeTransportError(ctx, err)
	}
	if len(body) > maxResponseBodyBytes {
		return nil, nil, errors.New("nib: response exceeds size limit")
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, resp.Header, &statusError{
			method:     method,
			path:       path,
			statusCode: resp.StatusCode,
			retryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	return body, resp.Header, nil
}

func safeTransportError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("nib: request canceled: %w", ctxErr)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("nib: request canceled: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("nib: request deadline exceeded: %w", context.DeadlineExceeded)
	default:
		return errors.New("nib: request failed")
	}
}

func safeSecretResolveError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("nib: resolve token_ref: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("nib: resolve token_ref: %w", context.DeadlineExceeded)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return fmt.Errorf("nib: resolve token_ref: %w", plugin.ErrSecretNotFound)
	case errors.Is(err, plugin.ErrInvalidSecretRef):
		return fmt.Errorf("nib: resolve token_ref: %w", plugin.ErrInvalidSecretRef)
	default:
		return errors.New("nib: resolve token_ref failed")
	}
}

func parseRetryAfter(header string, now time.Time) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return minRetryAfter
	}
	if seconds, err := strconv.ParseInt(header, 10, 64); err == nil {
		if seconds <= 0 {
			return minRetryAfter
		}
		if seconds > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64)
		}
		wait := time.Duration(seconds) * time.Second
		if wait < minRetryAfter {
			return minRetryAfter
		}
		return wait
	}
	if at, err := http.ParseTime(header); err == nil {
		wait := at.Sub(now)
		if wait < minRetryAfter {
			return minRetryAfter
		}
		return wait
	}
	return minRetryAfter
}

func retryablePollError(err error) (plugin.PollResult, error) {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return plugin.PollResult{RetryAfter: rateLimit.RetryAfter}, err
	}
	var status *statusError
	if errors.As(err, &status) && (status.statusCode == http.StatusTooManyRequests || status.statusCode >= http.StatusInternalServerError) {
		return plugin.PollResult{RetryAfter: status.retryAfter}, err
	}
	return plugin.PollResult{}, err
}

type wireTaskEvent struct {
	Cursor          uint64          `json:"cursor"`
	EventID         string          `json:"event_id"`
	Type            string          `json:"type"`
	Namespace       string          `json:"namespace"`
	Service         string          `json:"service"`
	OwnerKind       string          `json:"owner_kind"`
	OwnerID         string          `json:"owner_id"`
	RunID           string          `json:"run_id"`
	TaskID          string          `json:"task_id"`
	Generation      uint64          `json:"generation"`
	Timestamp       wireTime        `json:"timestamp"`
	Payload         json.RawMessage `json:"payload"`
	NervDiagDepth   *flexInt        `json:"nerv_diag_depth"`
	DiagDepth       *flexInt        `json:"diag_depth"`
	Status          string          `json:"status"`
	WaitingHumanSec *flexInt        `json:"waiting_human_sec"`
}

type wireWorkerView struct {
	ProcessID       string          `json:"process_id"`
	AppID           string          `json:"app_id"`
	Status          string          `json:"status"`
	QueueDepth      *flexInt        `json:"queue_depth"`
	ActiveSlots     *flexInt        `json:"active_slots"`
	MaxConcurrency  *flexInt        `json:"max_concurrency"`
	PendingClaims   json.RawMessage `json:"pending_claims"`
	LastHeartbeatAt wireTime        `json:"last_heartbeat_at"`
}

type wireDecision struct {
	ID         string   `json:"id"`
	TaskID     string   `json:"task_id"`
	Status     string   `json:"status"`
	Prompt     string   `json:"prompt"`
	CreatedAt  wireTime `json:"created_at"`
	AnsweredAt wireTime `json:"answered_at"`
}

type wireTime struct{ time.Time }

func (t *wireTime) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		t.Time = time.Time{}
		return nil
	}
	if trimmed[0] != '"' {
		return errors.New("nib: invalid timestamp")
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		t.Time = time.Time{}
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return fmt.Errorf("nib: invalid timestamp: %w", err)
	}
	t.Time = parsed
	return nil
}

func decodeCount(raw json.RawMessage) int {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0
	}
	switch trimmed[0] {
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return 0
		}
		return len(items)
	case '{':
		return 1
	default:
		var value flexInt
		if err := value.UnmarshalJSON(trimmed); err != nil {
			return 0
		}
		return int(value)
	}
}
