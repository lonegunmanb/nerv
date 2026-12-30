package sofa

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
)

const (
	defaultCursorCapacity = 4096
	deletedSig            = "DELETED"
	remoteRefPrefix       = "sofa.sofa_new_run:"
)

type blockConfig struct {
	BaseURL  string `json:"base_url"`
	TokenRef string `json:"token_ref"`
	RunID    string `json:"run_id"`
}

func parseBlockConfig(raw []byte) (blockConfig, error) {
	var cfg blockConfig
	if len(bytes.TrimSpace(raw)) == 0 {
		return cfg, nil
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return blockConfig{}, fmt.Errorf("sofa: decode block config: %w", err)
	}
	if cfg.RunID != "" {
		if err := ValidateRunID(cfg.RunID); err != nil {
			return blockConfig{}, err
		}
	}
	return cfg, nil
}

type runCursor struct {
	Seen  map[string]string `json:"seen"`
	Order []string          `json:"order"`
}

func decodeRunCursor(raw string) (runCursor, error) {
	cur := runCursor{Seen: make(map[string]string), Order: make([]string, 0)}
	if strings.TrimSpace(raw) == "" {
		return cur, nil
	}
	if err := json.Unmarshal([]byte(raw), &cur); err != nil {
		return runCursor{}, fmt.Errorf("sofa: decode cursor: %w", err)
	}
	cur.normalize()
	return cur, nil
}

func (c *runCursor) normalize() {
	if c.Seen == nil {
		c.Seen = make(map[string]string)
	}
	seen := make(map[string]struct{}, len(c.Order))
	order := make([]string, 0, len(c.Seen))
	for _, id := range c.Order {
		if _, exists := c.Seen[id]; !exists {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		order = append(order, id)
	}
	missing := make([]string, 0)
	for id := range c.Seen {
		if _, exists := seen[id]; !exists {
			missing = append(missing, id)
		}
	}
	slices.Sort(missing)
	order = append(order, missing...)
	c.Order = order
}

func (c *runCursor) set(runID, sig string, capacity int) bool {
	if capacity <= 0 {
		capacity = defaultCursorCapacity
	}
	if previous, exists := c.Seen[runID]; exists {
		if previous == sig {
			return false
		}
		c.Seen[runID] = sig
		return true
	}
	c.Seen[runID] = sig
	c.Order = append(c.Order, runID)
	for len(c.Order) > capacity {
		evicted := c.Order[0]
		c.Order = c.Order[1:]
		delete(c.Seen, evicted)
	}
	return true
}

func (c runCursor) encode() (string, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("sofa: encode cursor: %w", err)
	}
	return string(data), nil
}

type runEventPayload struct {
	RunID     string    `json:"run_id"`
	Status    string    `json:"status"`
	PlanFile  string    `json:"plan_file"`
	PRNumber  int       `json:"pr_number"`
	UpdatedAt time.Time `json:"updated_at"`
}

func runSignature(info RunInfo) string {
	return info.Status + "|" + info.UpdatedAt.UTC().Format(time.RFC3339Nano)
}

func newRunEvent(
	spec plugin.CollectorSpec,
	runID, sig string,
	payload runEventPayload,
	observedAt time.Time,
) (plugin.EventEnvelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return plugin.EventEnvelope{}, fmt.Errorf("sofa: encode event payload: %w", err)
	}
	eventID := fmt.Sprintf("sofa:run:%s:%s", runID, sig)
	signalName := spec.ID
	if strings.TrimSpace(signalName) == "" {
		signalName = spec.SignalType
	}
	return plugin.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   observedAt.UTC(),
		SignalType:   spec.SignalType,
		SignalName:   signalName,
		ResourceKey:  "sofa:run:" + runID,
		Payload:      raw,
	}, nil
}

func isStatus(err error, code int) bool {
	got, ok := statusCodeOf(err)
	return ok && got == code
}

func retryablePollError(err error) (plugin.PollResult, error) {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return plugin.PollResult{RetryAfter: rateLimit.RetryAfter}, rateLimit
	}
	return plugin.PollResult{}, err
}

type runPoller struct {
	spec   plugin.CollectorSpec
	client *Client
	runID  string
	now    func() time.Time
}

func newRunPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	cfg, err := parseBlockConfig(spec.ConfigJSON)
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
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	poller := &runPoller{spec: spec, client: client, runID: cfg.RunID, now: now}
	return poller.poll, nil
}

func (p *runPoller) poll(ctx context.Context, cursor string) (plugin.PollResult, error) {
	cur, err := decodeRunCursor(cursor)
	if err != nil {
		return plugin.PollResult{}, err
	}
	var events []plugin.EventEnvelope
	if p.runID != "" {
		events, err = p.pollSingle(ctx, &cur)
	} else {
		events, err = p.pollList(ctx, &cur)
	}
	if err != nil {
		return retryablePollError(err)
	}
	next, err := cur.encode()
	if err != nil {
		return plugin.PollResult{}, err
	}
	return plugin.PollResult{Events: events, NextCursor: next}, nil
}

func (p *runPoller) pollSingle(ctx context.Context, cur *runCursor) ([]plugin.EventEnvelope, error) {
	info, err := p.client.GetRun(ctx, p.runID)
	if err != nil {
		if isStatus(err, http.StatusNotFound) {
			return p.tombstone(cur)
		}
		return nil, err
	}
	sig := runSignature(info)
	if cur.Seen[info.RunID] == sig {
		return nil, nil
	}
	event, err := newRunEvent(p.spec, info.RunID, sig, runEventPayload(info), p.now())
	if err != nil {
		return nil, err
	}
	cur.set(info.RunID, sig, defaultCursorCapacity)
	return []plugin.EventEnvelope{event}, nil
}

func (p *runPoller) tombstone(cur *runCursor) ([]plugin.EventEnvelope, error) {
	if cur.Seen[p.runID] == deletedSig {
		return nil, nil
	}
	event, err := newRunEvent(p.spec, p.runID, deletedSig, runEventPayload{
		RunID:  p.runID,
		Status: deletedSig,
	}, p.now())
	if err != nil {
		return nil, err
	}
	cur.set(p.runID, deletedSig, defaultCursorCapacity)
	return []plugin.EventEnvelope{event}, nil
}

func (p *runPoller) pollList(ctx context.Context, cur *runCursor) ([]plugin.EventEnvelope, error) {
	runs, err := p.client.ListRuns(ctx)
	if err != nil {
		return nil, err
	}
	type pendingRun struct {
		info RunInfo
		sig  string
	}
	pending := make([]pendingRun, 0)
	for _, info := range runs {
		sig := runSignature(info)
		if cur.Seen[info.RunID] == sig {
			continue
		}
		pending = append(pending, pendingRun{info: info, sig: sig})
	}
	events := make([]plugin.EventEnvelope, 0, len(pending))
	for _, item := range pending {
		event, err := newRunEvent(p.spec, item.info.RunID, item.sig, runEventPayload(item.info), p.now())
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	for _, item := range pending {
		cur.set(item.info.RunID, item.sig, defaultCursorCapacity)
	}
	return events, nil
}

type actionPayload struct {
	PlanFile string            `json:"plan_file"`
	RunID    string            `json:"run_id"`
	Envs     map[string]string `json:"envs"`
}

type runAction struct {
	client      *Client
	staticRunID string
	now         func() time.Time
	mu          sync.Mutex
	opRunID     map[string]string
	opOrder     []string
}

func newRunAction(cfgJSON []byte, deps plugin.ProviderDeps) (*runAction, error) {
	cfg, err := parseBlockConfig(cfgJSON)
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
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	return &runAction{
		client:      client,
		staticRunID: cfg.RunID,
		now:         now,
		opRunID:     make(map[string]string),
	}, nil
}

func (a *runAction) remember(operationID, runID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.opRunID == nil {
		a.opRunID = make(map[string]string)
	}
	if _, exists := a.opRunID[operationID]; !exists {
		a.opOrder = append(a.opOrder, operationID)
		for len(a.opOrder) > defaultCursorCapacity {
			evicted := a.opOrder[0]
			a.opOrder = a.opOrder[1:]
			delete(a.opRunID, evicted)
		}
	}
	a.opRunID[operationID] = runID
}

func (a *runAction) lookup(operationID string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	runID, ok := a.opRunID[operationID]
	return runID, ok
}

func (a *runAction) receipt(
	operationID string,
	status spi.ActionStatus,
	remoteRef, errMsg string,
) plugin.ActionReceipt {
	return plugin.ActionReceipt{
		OperationID:  operationID,
		Status:       status,
		RemoteRef:    remoteRef,
		ErrorMessage: errMsg,
		ObservedAt:   a.now().UTC(),
	}
}

func (a *runAction) reject(operationID string, err error) (plugin.ActionReceipt, error) {
	return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
}

func (a *runAction) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return a.reject(req.Causal.OperationID, err)
	}
	var payload actionPayload
	if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
		return a.reject(req.Causal.OperationID, fmt.Errorf("sofa: decode action payload: %w", err))
	}
	if strings.TrimSpace(payload.PlanFile) == "" {
		return a.reject(req.Causal.OperationID, errors.New("sofa: action payload plan_file must not be blank"))
	}
	runID := payload.RunID
	if runID == "" {
		runID = a.staticRunID
	}
	if runID == "" {
		runID = DeriveRunID(req.Causal.OperationID)
	}
	if err := ValidateRunID(runID); err != nil {
		return a.reject(req.Causal.OperationID, err)
	}
	a.remember(req.Causal.OperationID, runID)

	_, err := a.client.CreateRun(ctx, CreateRunRequest{
		RunID:    runID,
		PlanFile: payload.PlanFile,
		Envs:     payload.Envs,
	})
	if err == nil {
		return a.receipt(req.Causal.OperationID, spi.ActionStatusSucceeded, remoteRefPrefix+runID, ""), nil
	}
	code, ok := statusCodeOf(err)
	if !ok {
		return a.receipt(req.Causal.OperationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	switch code {
	case http.StatusConflict:
		return a.resolveConflict(ctx, req.Causal.OperationID, runID)
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
		http.StatusNotFound, http.StatusUnprocessableEntity:
		return a.receipt(req.Causal.OperationID, spi.ActionStatusFailed, "", err.Error()), nil
	default:
		return a.receipt(req.Causal.OperationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
}

func (a *runAction) resolveConflict(
	ctx context.Context,
	operationID, runID string,
) (plugin.ActionReceipt, error) {
	_, err := a.client.GetRun(ctx, runID)
	if err == nil {
		return a.receipt(operationID, spi.ActionStatusSucceeded, remoteRefPrefix+runID, ""), nil
	}
	code, ok := statusCodeOf(err)
	if !ok {
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	switch code {
	case http.StatusNotFound, http.StatusConflict:
		return a.receipt(operationID, spi.ActionStatusConflict, "", ""), nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return a.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	case http.StatusTooManyRequests:
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		if code >= http.StatusBadRequest && code < http.StatusInternalServerError {
			return a.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
		}
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
}

func (a *runAction) Reconcile(
	ctx context.Context,
	operationID, remoteRef string,
) (plugin.ActionReceipt, error) {
	runID, ok := a.reconcileRunID(operationID, remoteRef)
	if !ok {
		return a.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	}
	_, err := a.client.GetRun(ctx, runID)
	if err == nil {
		return a.receipt(operationID, spi.ActionStatusSucceeded, remoteRefPrefix+runID, ""), nil
	}
	code, ok := statusCodeOf(err)
	if !ok {
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
	switch code {
	case http.StatusNotFound:
		return a.receipt(operationID, spi.ActionStatusFailed, "", ""), nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return a.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
	case http.StatusTooManyRequests:
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	default:
		if code >= http.StatusBadRequest && code < http.StatusInternalServerError {
			return a.receipt(operationID, spi.ActionStatusUnknown, "", ""), nil
		}
		return a.receipt(operationID, spi.ActionStatusUnknown, "", err.Error()), err
	}
}

func (a *runAction) reconcileRunID(operationID, remoteRef string) (string, bool) {
	if remoteRef != "" {
		runID, found := strings.CutPrefix(remoteRef, remoteRefPrefix)
		if !found || ValidateRunID(runID) != nil {
			return "", false
		}
		return runID, true
	}
	if runID, found := a.lookup(operationID); found {
		if ValidateRunID(runID) != nil {
			return "", false
		}
		return runID, true
	}
	if a.staticRunID != "" {
		if ValidateRunID(a.staticRunID) != nil {
			return "", false
		}
		return a.staticRunID, true
	}
	runID := DeriveRunID(operationID)
	if ValidateRunID(runID) != nil {
		return "", false
	}
	return runID, true
}
