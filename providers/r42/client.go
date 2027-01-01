package r42

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	researchesPath       = "/api/v1/researches"
	maxResponseBodyBytes = 1 << 20
	defaultHTTPTimeout   = 10 * time.Second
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
		return httpResult{}, safeIOError(method+" "+path, err)
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return httpResult{}, errors.New("r42: build HTTP request failed")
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
		return httpResult{}, safeIOError(method+" "+path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
	if err != nil {
		return httpResult{}, safeIOError(method+" "+path, err)
	}
	if len(data) > maxResponseBodyBytes {
		return httpResult{}, fmt.Errorf("r42: %s %s response exceeds %d bytes", method, path, maxResponseBodyBytes)
	}
	return httpResult{statusCode: resp.StatusCode, body: data}, nil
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
		return errors.New("r42: resolved credential is empty")
	}
	if strings.ContainsAny(token, "\r\n") {
		return errors.New("r42: resolved credential contains invalid header characters")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

func safeIOError(operation string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("r42: %s: %w", operation, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("r42: %s: %w", operation, context.DeadlineExceeded)
	default:
		return fmt.Errorf("r42: %s failed: %s", operation, sanitizeMessage(err.Error()))
	}
}

func safeSecretError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("r42: resolve token_ref: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("r42: resolve token_ref: %w", context.DeadlineExceeded)
	case errors.Is(err, plugin.ErrSecretNotFound):
		return fmt.Errorf("r42: resolve token_ref: %w", plugin.ErrSecretNotFound)
	case errors.Is(err, plugin.ErrInvalidSecretRef):
		return fmt.Errorf("r42: resolve token_ref: %w", plugin.ErrInvalidSecretRef)
	default:
		return errors.New("r42: resolve token_ref failed")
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

type researchHandler struct {
	client *client
}

func newResearchHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	c, err := newClient(cfgJSON, deps)
	if err != nil {
		return nil, err
	}
	return &researchHandler{client: c}, nil
}

type researchPayload struct {
	TopicKey        string          `json:"topic_key"`
	WorkflowPlan    string          `json:"workflow_plan"`
	Brief           string          `json:"brief"`
	Inputs          json.RawMessage `json:"inputs,omitempty"`
	EvidenceLineage json.RawMessage `json:"evidence_lineage,omitempty"`
}

type researchResponse struct {
	ResearchID string `json:"research_id"`
	Status     string `json:"status"`
}

func (h *researchHandler) receipt(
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

func (h *researchHandler) Execute(
	ctx context.Context,
	req plugin.ActionRequest,
) (plugin.ActionReceipt, error) {
	opID := req.Causal.OperationID
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	var payload researchPayload
	if trimmed := bytes.TrimSpace(req.PayloadJSON); len(trimmed) > 0 {
		if err := json.Unmarshal(trimmed, &payload); err != nil {
			return h.receipt(opID, spi.ActionStatusFailed, "", "r42: decode action payload failed"),
				fmt.Errorf("r42: decode action payload: %w", err)
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusFailed, "", "r42: encode research request failed"),
			fmt.Errorf("r42: encode research request: %w", err)
	}
	res, err := h.client.do(ctx, http.MethodPost, researchesPath, body, opID)
	if err != nil {
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	return h.handleExecuteResponse(opID, res)
}

func (h *researchHandler) handleExecuteResponse(
	opID string,
	res httpResult,
) (plugin.ActionReceipt, error) {
	switch res.statusCode {
	case http.StatusOK, http.StatusCreated:
		var resp researchResponse
		if err := json.Unmarshal(res.body, &resp); err != nil {
			err := errors.New("r42: decode research response failed")
			return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		if strings.TrimSpace(resp.ResearchID) == "" {
			err := errors.New("r42: research response missing research_id")
			return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		return h.receipt(opID, spi.ActionStatusSucceeded, resp.ResearchID, ""), nil
	case http.StatusConflict, http.StatusPreconditionFailed:
		return h.receipt(opID, spi.ActionStatusConflict, "", ""), nil
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
		msg := fmt.Sprintf("r42: research endpoint returned HTTP %d", res.statusCode)
		return h.receipt(opID, spi.ActionStatusFailed, "", msg), nil
	case http.StatusTooManyRequests:
		err := errors.New("r42: research endpoint rate limited (status 429)")
		return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		err := fmt.Errorf("r42: research endpoint returned HTTP %d", res.statusCode)
		if res.statusCode >= http.StatusInternalServerError {
			return h.receipt(opID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		return h.receipt(opID, spi.ActionStatusFailed, "", err.Error()), nil
	}
}

func (h *researchHandler) Reconcile(
	ctx context.Context,
	operationID, remoteRef string,
) (plugin.ActionReceipt, error) {
	opID := strings.TrimSpace(operationID)
	ref := strings.TrimSpace(remoteRef)
	if opID == "" && ref == "" {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
	var path string
	if ref != "" {
		path = researchesPath + "/" + url.PathEscape(ref)
	} else {
		path = researchesPath + "/by-op/" + url.PathEscape(opID)
	}
	res, err := h.client.do(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	return h.handleReconcileResponse(operationID, ref, res)
}

func (h *researchHandler) handleReconcileResponse(
	operationID, ref string,
	res httpResult,
) (plugin.ActionReceipt, error) {
	switch res.statusCode {
	case http.StatusOK:
		return h.applyStatus(operationID, ref, res.body)
	case http.StatusNotFound:
		return h.receipt(operationID, spi.ActionStatusFailed, "", ""), nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	case http.StatusTooManyRequests:
		err := errors.New("r42: research reconcile rate limited (status 429)")
		return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		if res.statusCode >= http.StatusInternalServerError {
			err := fmt.Errorf("r42: research reconcile returned HTTP %d", res.statusCode)
			return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
		}
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
}

func (h *researchHandler) applyStatus(
	operationID, ref string,
	body []byte,
) (plugin.ActionReceipt, error) {
	var resp researchResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		err := errors.New("r42: decode research status failed")
		return h.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	remote := ref
	if strings.TrimSpace(resp.ResearchID) != "" {
		remote = resp.ResearchID
	}
	switch strings.ToLower(strings.TrimSpace(resp.Status)) {
	case "queued", "running", "succeeded", "completed":
		return h.receipt(operationID, spi.ActionStatusSucceeded, remote, ""), nil
	case "pending":
		return h.receipt(operationID, spi.ActionStatusPending, remote, ""), nil
	case "failed", "canceled", "cancelled":
		return h.receipt(operationID, spi.ActionStatusFailed, remote, ""), nil
	default:
		return h.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
}
