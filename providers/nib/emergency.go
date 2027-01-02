package nibprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	emergencyTimeout = 10 * time.Second
	emergencyDrain   = 64 << 10
)

type emergencyAlertConfig struct {
	WebhookURL string `json:"webhook_url"`
	TokenRef   string `json:"token_ref"`
	Severity   string `json:"severity"`
	Summary    string `json:"summary"`
	Detail     string `json:"detail"`
}

// Config returns the validated emergency alert configuration.
func (h *emergencyAlertHandler) Config() emergencyAlertConfig {
	return h.cfg
}

type emergencyAlertHandler struct {
	cfg        emergencyAlertConfig
	secrets    plugin.SecretResolver
	httpClient *http.Client
	now        func() time.Time
}

var _ plugin.ActionHandler = (*emergencyAlertHandler)(nil)

func newEmergencyAlertHandler(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	cfg, err := parseEmergencyAlertConfig(cfgJSON, deps)
	if err != nil {
		return nil, err
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	httpClient := newBoundedHTTPClient(deps.HTTPClient)
	if httpClient.Timeout <= 0 || httpClient.Timeout > emergencyTimeout {
		httpClient.Timeout = emergencyTimeout
	}
	return &emergencyAlertHandler{
		cfg:        cfg,
		secrets:    deps.Secrets,
		httpClient: httpClient,
		now:        now,
	}, nil
}

func parseEmergencyAlertConfig(cfgJSON []byte, deps plugin.ProviderDeps) (emergencyAlertConfig, error) {
	var cfg emergencyAlertConfig
	if err := decodeConfigJSON(cfgJSON, &cfg); err != nil {
		return emergencyAlertConfig{}, err
	}
	webhook, err := normalizeWebhookURL(cfg.WebhookURL)
	if err != nil {
		return emergencyAlertConfig{}, err
	}
	cfg.WebhookURL = webhook
	cfg.Severity = strings.TrimSpace(cfg.Severity)
	if cfg.Severity == "" {
		return emergencyAlertConfig{}, errors.New("nib: nib_emergency_alert severity is required")
	}
	cfg.Summary = strings.TrimSpace(cfg.Summary)
	if cfg.Summary == "" {
		return emergencyAlertConfig{}, errors.New("nib: nib_emergency_alert summary is required")
	}
	cfg.TokenRef = strings.TrimSpace(cfg.TokenRef)
	if cfg.TokenRef != "" {
		if _, err := plugin.ParseSecretRef(cfg.TokenRef); err != nil {
			return emergencyAlertConfig{}, fmt.Errorf("nib: invalid token_ref: %w", err)
		}
		if isNilSecretResolver(deps.Secrets) {
			return emergencyAlertConfig{}, errors.New("nib: token_ref requires a secret resolver")
		}
	}
	return cfg, nil
}

func normalizeWebhookURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("nib: nib_emergency_alert webhook_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", errors.New("nib: invalid webhook_url")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("nib: unsupported webhook_url scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", errors.New("nib: webhook_url must include a host")
	}
	if parsed.User != nil {
		return "", errors.New("nib: webhook_url must not include embedded credentials")
	}
	if parsed.Fragment != "" {
		return "", errors.New("nib: webhook_url must not include a fragment")
	}
	return trimmed, nil
}

// Execute delivers the emergency alert directly over local pure HTTP,
// independent of nib cluster availability.
func (h *emergencyAlertHandler) Execute(ctx context.Context, req plugin.ActionRequest) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return spi.ActionReceipt{}, err
	}
	operationID := req.Causal.OperationID
	observedAt := h.now().UTC()
	token, err := h.resolveToken(ctx)
	if err != nil {
		return spi.ActionReceipt{
			OperationID:  operationID,
			Status:       spi.ActionStatusFailed,
			ErrorMessage: err.Error(),
			ObservedAt:   observedAt,
		}, err
	}
	requestCtx := ctx
	if req.Timeout > 0 && req.Timeout < emergencyTimeout {
		var cancel context.CancelFunc
		requestCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	httpReq, err := h.newRequest(requestCtx, operationID, token)
	if err != nil {
		return spi.ActionReceipt{}, err
	}
	resp, err := h.httpClient.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return spi.ActionReceipt{
				OperationID: operationID,
				Status:      spi.ActionStatusUnknown,
				ObservedAt:  observedAt,
			}, ctxErr
		}
		return spi.ActionReceipt{
			OperationID:  operationID,
			Status:       spi.ActionStatusUnknown,
			ErrorMessage: "nib: emergency alert delivery uncertain",
			ObservedAt:   observedAt,
		}, nil
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, emergencyDrain))
	return emergencyDeliveryReceipt(operationID, resp.StatusCode, h.now().UTC()), nil
}

func (h *emergencyAlertHandler) resolveToken(ctx context.Context) (string, error) {
	if h.cfg.TokenRef == "" {
		return "", nil
	}
	secret, err := h.secrets.Resolve(ctx, h.cfg.TokenRef)
	if err != nil {
		return "", safeSecretResolveError(err)
	}
	return secret.Value(), nil
}

func (h *emergencyAlertHandler) newRequest(ctx context.Context, operationID, token string) (*http.Request, error) {
	body, err := json.Marshal(struct {
		OperationID string `json:"operation_id"`
		Severity    string `json:"severity"`
		Summary     string `json:"summary"`
		Detail      string `json:"detail,omitempty"`
	}{
		OperationID: operationID,
		Severity:    h.cfg.Severity,
		Summary:     h.cfg.Summary,
		Detail:      h.cfg.Detail,
	})
	if err != nil {
		return nil, fmt.Errorf("nib: encode emergency alert: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("nib: build emergency alert request")
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("X-Nerv-Operation-ID", operationID)
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	return httpReq, nil
}

func emergencyDeliveryReceipt(operationID string, statusCode int, observedAt time.Time) spi.ActionReceipt {
	receipt := spi.ActionReceipt{
		OperationID: operationID,
		ObservedAt:  observedAt,
	}
	switch {
	case statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices:
		receipt.Status = spi.ActionStatusSucceeded
		receipt.RemoteRef = "nib.nib_emergency_alert:" + operationID
	case statusCode >= http.StatusBadRequest && statusCode < http.StatusInternalServerError && statusCode != http.StatusTooManyRequests:
		receipt.Status = spi.ActionStatusFailed
		receipt.ErrorMessage = "nib: emergency webhook rejected alert"
	default:
		receipt.Status = spi.ActionStatusUnknown
		receipt.ErrorMessage = "nib: emergency webhook delivery uncertain"
	}
	return receipt
}

// Reconcile never re-sends an alert: a webhook has no read-only status route.
func (h *emergencyAlertHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	if err := ctx.Err(); err != nil {
		return spi.ActionReceipt{}, err
	}
	return spi.ActionReceipt{
		OperationID: operationID,
		Status:      spi.ActionStatusUnknown,
		RemoteRef:   remoteRef,
		ObservedAt:  h.now().UTC(),
	}, nil
}
