package erya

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
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	contextLinksPath     = "/api/v1/events/context-links"
	observationsPath     = "/api/v1/observations"
	maxResponseBodyBytes = 1 << 20
	maxPayloadBytes      = 4096
	defaultHTTPTimeout   = 10 * time.Second
	minRetryAfter        = time.Second
	maxErrorMessageBytes = 512
)

var bearerPattern = regexp.MustCompile(`(?i)bearer\s+\S+`)

type client struct {
	baseURL    string
	tokenRef   string
	secrets    plugin.SecretResolver
	httpClient *http.Client
	now        func() time.Time
}

type httpResult struct {
	statusCode int
	body       []byte
	header     http.Header
}

func newClient(cfgJSON []byte, deps plugin.ProviderDeps) (*client, error) {
	cfg, err := decodeConfig(cfgJSON)
	if err != nil {
		return nil, err
	}
	baseURL, err := normalizeBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	tokenRef := strings.TrimSpace(cfg.TokenRef)
	secrets, err := validateTokenRef(tokenRef, deps)
	if err != nil {
		return nil, err
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &client{
		baseURL:    baseURL,
		tokenRef:   tokenRef,
		secrets:    secrets,
		httpClient: providerHTTPClient(deps.HTTPClient),
		now:        now,
	}, nil
}

func providerHTTPClient(provided *http.Client) *http.Client {
	client := &http.Client{Timeout: defaultHTTPTimeout}
	if provided != nil {
		copied := *provided
		client = &copied
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client
}

func (c *client) do(
	ctx context.Context,
	method, path string,
	body []byte,
	idempotencyKey string,
) (httpResult, error) {
	if err := ctx.Err(); err != nil {
		return httpResult{}, safeIOError(method+" "+path, "", err)
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return httpResult{}, errors.New("erya: build HTTP request failed")
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	if err := c.applyAuth(ctx, req); err != nil {
		return httpResult{}, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return httpResult{}, safeIOError(method+" "+path, "", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		return httpResult{}, safeIOError(method+" "+path, "", err)
	}
	if len(data) > maxResponseBodyBytes {
		return httpResult{}, fmt.Errorf("erya: %s %s response exceeds %d bytes", method, path, maxResponseBodyBytes)
	}
	return httpResult{statusCode: resp.StatusCode, body: data, header: resp.Header}, nil
}

func (c *client) applyAuth(ctx context.Context, req *http.Request) error {
	if c.tokenRef == "" {
		return nil
	}
	secret, err := c.secrets.Resolve(ctx, c.tokenRef)
	if err != nil {
		return safeSecretError(err)
	}
	token := secret.Value()
	if strings.TrimSpace(token) == "" {
		return errors.New("erya: resolved credential is empty")
	}
	if strings.ContainsAny(token, "\r\n") {
		return errors.New("erya: resolved credential contains invalid header characters")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

func safeIOError(operation, token string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("erya: %s: %w", operation, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("erya: %s: %w", operation, context.DeadlineExceeded)
	default:
		message := err.Error()
		if token != "" {
			message = strings.ReplaceAll(message, token, "[REDACTED]")
		}
		return fmt.Errorf("erya: %s failed: %s", operation, sanitizeMessage(message))
	}
}

func safeSecretError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("erya: resolve token_ref: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("erya: resolve token_ref: %w", context.DeadlineExceeded)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return fmt.Errorf("erya: resolve token_ref: %w", plugin.ErrSecretNotFound)
	case errors.Is(err, plugin.ErrInvalidSecretRef):
		return fmt.Errorf("erya: resolve token_ref: %w", plugin.ErrInvalidSecretRef)
	default:
		return errors.New("erya: resolve token_ref failed")
	}
}

func sanitizeMessage(message string) string {
	if message == "" {
		return ""
	}
	message = bearerPattern.ReplaceAllString(message, "Bearer [REDACTED]")
	if len(message) > maxErrorMessageBytes {
		cut := maxErrorMessageBytes
		for cut > 0 && !utf8.RuneStart(message[cut]) {
			cut--
		}
		message = message[:cut]
	}
	return message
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

type contextPoller struct {
	client     *client
	signalName string
}

func newContextPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	c, err := newClient(spec.ConfigJSON, deps)
	if err != nil {
		return nil, err
	}
	signalName := spec.ID
	if strings.TrimSpace(signalName) == "" {
		signalName = signalContextLinked
	}
	poller := &contextPoller{client: c, signalName: signalName}
	return poller.poll, nil
}

type contextLink struct {
	EventID    string          `json:"event_id"`
	EntityKey  string          `json:"entity_key"`
	Relation   string          `json:"relation"`
	OccurredAt string          `json:"occurred_at"`
	Payload    json.RawMessage `json:"payload"`
}

type contextLinksResponse struct {
	Events     []contextLink `json:"events"`
	NextCursor string        `json:"next_cursor"`
}

func (p *contextPoller) poll(ctx context.Context, cursor string) (plugin.PollResult, error) {
	query := url.Values{}
	query.Set("cursor", cursor)
	res, err := p.client.do(ctx, http.MethodGet, contextLinksPath+"?"+query.Encode(), nil, "")
	if err != nil {
		return plugin.PollResult{}, err
	}
	if res.statusCode == http.StatusTooManyRequests {
		retryAfter := parseRetryAfter(res.header.Get("Retry-After"), p.client.now())
		return plugin.PollResult{RetryAfter: retryAfter}, errors.New("erya: context-links poll rate limited (status 429)")
	}
	if res.statusCode < http.StatusOK || res.statusCode >= http.StatusMultipleChoices {
		return plugin.PollResult{}, fmt.Errorf("erya: context-links poll returned HTTP %d", res.statusCode)
	}
	return p.decodeResult(res.body, cursor)
}

func (p *contextPoller) decodeResult(body []byte, cursor string) (plugin.PollResult, error) {
	var wire contextLinksResponse
	if err := json.Unmarshal(body, &wire); err != nil {
		return plugin.PollResult{}, fmt.Errorf("erya: decode context-links response: %w", err)
	}
	observedAt := p.client.now().UTC()
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	events := make([]plugin.EventEnvelope, 0, len(wire.Events))
	for _, linked := range wire.Events {
		env, err := buildLinkedEvent(linked, p.signalName, observedAt)
		if err != nil {
			return plugin.PollResult{}, err
		}
		events = append(events, env)
	}
	nextCursor := wire.NextCursor
	if nextCursor == "" {
		nextCursor = cursor
	}
	return plugin.PollResult{Events: events, NextCursor: nextCursor}, nil
}

func buildLinkedEvent(
	linked contextLink,
	signalName string,
	observedAt time.Time,
) (plugin.EventEnvelope, error) {
	eventID := strings.TrimSpace(linked.EventID)
	if eventID == "" {
		return plugin.EventEnvelope{}, errors.New("erya: context-links event missing event_id")
	}
	entityKey := strings.TrimSpace(linked.EntityKey)
	if entityKey == "" {
		return plugin.EventEnvelope{}, fmt.Errorf("erya: context-links event %q missing entity_key", eventID)
	}
	relation := strings.TrimSpace(linked.Relation)
	payload, err := mergeLinkedPayload(linked.Payload, entityKey, relation)
	if err != nil {
		return plugin.EventEnvelope{}, fmt.Errorf("erya: context-links event %q: %w", eventID, err)
	}
	occurredAt, err := parseOccurredAt(linked.OccurredAt)
	if err != nil {
		return plugin.EventEnvelope{}, fmt.Errorf("erya: context-links event %q: %w", eventID, err)
	}
	env := plugin.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		OccurredAt:   occurredAt,
		ObservedAt:   observedAt,
		SignalType:   signalContextLinked,
		SignalName:   signalName,
		ResourceKey:  entityKey,
		Payload:      payload,
	}
	if err := env.Validate(); err != nil {
		return plugin.EventEnvelope{}, fmt.Errorf("erya: invalid context-links event %q: %w", eventID, err)
	}
	return env, nil
}

func mergeLinkedPayload(raw json.RawMessage, entityKey, relation string) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		trimmed = []byte("{}")
	}
	if !json.Valid(trimmed) {
		return nil, errors.New("payload is not valid JSON")
	}
	if len(trimmed) > maxPayloadBytes {
		return nil, fmt.Errorf("payload exceeds %d bytes", maxPayloadBytes)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		fields = map[string]json.RawMessage{
			"payload": append(json.RawMessage(nil), trimmed...),
		}
	}
	if fields == nil {
		fields = make(map[string]json.RawMessage)
	}
	entityKeyJSON, err := json.Marshal(entityKey)
	if err != nil {
		return nil, errors.New("encode entity_key failed")
	}
	relationJSON, err := json.Marshal(relation)
	if err != nil {
		return nil, errors.New("encode relation failed")
	}
	fields["entity_key"] = entityKeyJSON
	fields["relation"] = relationJSON
	merged, err := json.Marshal(fields)
	if err != nil {
		return nil, errors.New("encode payload failed")
	}
	if len(merged) > maxPayloadBytes {
		return nil, fmt.Errorf("payload exceeds %d bytes", maxPayloadBytes)
	}
	return merged, nil
}

func parseOccurredAt(raw string) (*time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return nil, errors.New("occurred_at is not RFC3339")
	}
	parsed = parsed.UTC()
	return &parsed, nil
}

type recordObservationHandler struct {
	client *client
}

func newRecordObservationHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	c, err := newClient(cfgJSON, deps)
	if err != nil {
		return nil, err
	}
	return &recordObservationHandler{client: c}, nil
}

type observationPayload struct {
	StoryKey    string `json:"story_key"`
	EvidenceKey string `json:"evidence_key"`
	Polarity    string `json:"polarity"`
	Summary     string `json:"summary"`
	SourceURL   string `json:"source_url"`
	Topic       string `json:"topic"`
	IsRetracted bool   `json:"is_retracted"`
	ArtifactRef string `json:"artifact_ref"`
}

type observationResponse struct {
	ObservationID string `json:"observation_id"`
}

func (h *recordObservationHandler) receipt(
	operationID string,
	status spi.ActionStatus,
	remoteRef, errMsg string,
) plugin.ActionReceipt {
	observedAt := h.client.now().UTC()
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	return plugin.ActionReceipt{
		OperationID:  operationID,
		Status:       status,
		RemoteRef:    remoteRef,
		ErrorMessage: sanitizeMessage(errMsg),
		ObservedAt:   observedAt,
	}
}

func (h *recordObservationHandler) Execute(
	ctx context.Context,
	req plugin.ActionRequest,
) (plugin.ActionReceipt, error) {
	opID := req.Causal.OperationID
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	var payload observationPayload
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", "erya: decode action payload failed"),
			fmt.Errorf("erya: decode action payload: %w", err)
	}
	payload.Polarity = strings.TrimSpace(payload.Polarity)
	if !validPolarity(payload.Polarity) {
		return h.receipt(opID, spi.ActionStatusFailed, "", "erya: invalid polarity"), nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", "erya: encode observation request failed"),
			fmt.Errorf("erya: encode observation request: %w", err)
	}
	res, err := h.client.do(ctx, http.MethodPost, observationsPath, body, opID)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	return h.handleExecuteResponse(opID, res)
}

func validPolarity(polarity string) bool {
	switch polarity {
	case "positive", "negative", "retraction":
		return true
	default:
		return false
	}
}

func (h *recordObservationHandler) handleExecuteResponse(
	opID string,
	res httpResult,
) (plugin.ActionReceipt, error) {
	switch res.statusCode {
	case http.StatusOK, http.StatusCreated:
		var resp observationResponse
		if err := json.Unmarshal(res.body, &resp); err != nil {
			err := errors.New("erya: decode observation response failed")
			return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		if strings.TrimSpace(resp.ObservationID) == "" {
			err := errors.New("erya: observation response missing observation_id")
			return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		return h.receipt(opID, spi.ActionStatusSucceeded, resp.ObservationID, ""), nil
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
		msg := fmt.Sprintf("erya: observation endpoint returned HTTP %d", res.statusCode)
		return h.receipt(opID, spi.ActionStatusFailed, "", msg), nil
	case http.StatusTooManyRequests:
		err := errors.New("erya: observation endpoint rate limited (status 429)")
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		err := fmt.Errorf("erya: observation endpoint returned HTTP %d", res.statusCode)
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	}
}

func (h *recordObservationHandler) Reconcile(
	ctx context.Context,
	operationID, remoteRef string,
) (plugin.ActionReceipt, error) {
	if strings.TrimSpace(operationID) == "" {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
	path := observationsPath + "/by-op/" + url.PathEscape(operationID)
	res, err := h.client.do(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	switch res.statusCode {
	case http.StatusOK:
		remote := remoteRef
		var resp observationResponse
		if err := json.Unmarshal(res.body, &resp); err == nil && strings.TrimSpace(resp.ObservationID) != "" {
			remote = resp.ObservationID
		}
		return h.receipt(operationID, spi.ActionStatusSucceeded, remote, ""), nil
	case http.StatusNotFound:
		return h.receipt(operationID, spi.ActionStatusFailed, "", ""), nil
	case http.StatusTooManyRequests:
		err := errors.New("erya: observation reconcile rate limited (status 429)")
		return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		if res.statusCode >= http.StatusInternalServerError {
			err := fmt.Errorf("erya: observation reconcile returned HTTP %d", res.statusCode)
			return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
}
