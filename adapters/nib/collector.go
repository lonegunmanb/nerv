package nibadapter

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
)

var (
	// ErrIngressUnauthorized rejects missing, wrong, or revoked scoped tokens.
	ErrIngressUnauthorized = errors.New("nibadapter: ingress unauthorized")
	// ErrIngressInvalid rejects event batches that fail EventEnvelope validation.
	ErrIngressInvalid = errors.New("nibadapter: invalid ingress event")
	// ErrCollectorAlreadyRunning rejects duplicate collector IDs.
	ErrCollectorAlreadyRunning = errors.New("nibadapter: collector already running")
	// ErrCollectorNotFound reports a Stop for an unknown collector ID.
	ErrCollectorNotFound = errors.New("nibadapter: collector not found")
	// ErrCollectorStopped reports that a collector was stopped while Start was
	// still in flight; Start never returns success for an untracked collector.
	ErrCollectorStopped = errors.New("nibadapter: collector stopped during start")
)

type ingressDeliveryContextKey struct{}

// WithIngressDelivery marks a context as carrying an authenticated remote
// collector ingress event so hosts do not acknowledge an HTTP request before
// the event is durably accepted.
func WithIngressDelivery(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ingressDeliveryContextKey{}, true)
}

// IsIngressDelivery reports whether ctx carries a remote ingress event.
func IsIngressDelivery(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	marked, _ := ctx.Value(ingressDeliveryContextKey{}).(bool)
	return marked
}

type collectorEntry struct {
	local           bool
	id              string
	token           string
	revoked         bool
	stopRequested   bool
	cancelConfirmed bool
	secretSource    string
	secretDeleted   bool
	taskID          string
	generation      uint64
	sink            spi.EventSink
	submitDone      chan struct{}
	submitClosed    bool
	submitAccepted  bool
	submitErr       error
	cleanupGate     chan struct{}
}

// NibCollectorHost runs pure-network collectors locally when configured and
// offloads everything else as resident nib tasks with scoped Ingress tokens.
type NibCollectorHost struct {
	adapter    *Adapter
	mu         sync.RWMutex
	collectors map[string]*collectorEntry
}

var _ spi.CollectorHost = (*NibCollectorHost)(nil)

// Kind identifies the nib collector host.
func (*NibCollectorHost) Kind() string {
	return "nib"
}

// Start delegates safe pure-network collectors locally and submits all other
// collectors as resident nib tasks.
func (h *NibCollectorHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	if isNilInterface(sink) {
		return errors.New("nibadapter: collector sink must not be nil")
	}
	if spec.Execution == spi.ExecutionPureNetworkIO && h.adapter.cfg.LocalCollectors != nil {
		return h.startLocal(ctx, spec, sink)
	}
	return h.startRemote(ctx, spec, sink)
}

func (h *NibCollectorHost) startLocal(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	entry := &collectorEntry{
		local:       true,
		id:          spec.ID,
		generation:  taskGeneration,
		sink:        sink,
		submitDone:  make(chan struct{}),
		cleanupGate: make(chan struct{}, 1),
	}
	if err := h.reserve(spec.ID, entry); err != nil {
		return err
	}
	if err := h.adapter.cfg.LocalCollectors.Start(ctx, spec, sink); err != nil {
		h.removeIfSame(spec.ID, entry)
		return err
	}
	if h.isStopRequested(entry) {
		stopErr := h.adapter.cfg.LocalCollectors.Stop(ctx, spec.ID)
		h.removeIfSame(spec.ID, entry)
		return errors.Join(ErrCollectorStopped, stopErr)
	}
	return nil
}

func (h *NibCollectorHost) startRemote(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	ingressURL := strings.TrimSpace(h.adapter.cfg.IngressURL)
	if ingressURL == "" {
		return errors.New("nibadapter: ingress URL must be configured for remote collectors")
	}
	if h.adapter.cfg.IngressSecrets == nil {
		return ErrIngressSecretUnavailable
	}
	token, err := randomHex(32)
	if err != nil {
		return err
	}
	attempt, err := randomHex(16)
	if err != nil {
		return err
	}
	wireID := collectorWireTaskID(spec.ID, attempt)
	canonicalID := DeterministicTaskID(kindCollector, spec.ID)
	source, err := h.adapter.cfg.IngressSecrets.StoreIngressSecret(ctx, ingressSecretName, token)
	if err != nil {
		return fmt.Errorf("nibadapter: store ingress secret for collector %q: %w", spec.ID, err)
	}
	source = strings.TrimSpace(source)
	if source == "" {
		return errors.New("nibadapter: ingress secret store returned a blank source")
	}
	payload, err := buildCollectorPayload(spec, ingressURL, ingressSecretName, canonicalID, wireID)
	if err != nil {
		_ = h.deleteSecretBounded(ctx, source)
		return err
	}
	taskSpec := nibmodel.TaskSpec{
		TaskID:     wireID,
		Owner:      nibmodel.OwnerRef{Namespace: nervNamespace, Kind: kindCollector, ID: spec.ID, SubID: attempt},
		Executor:   nervExecutor,
		Generation: taskGeneration,
		Resources:  nibmodel.ResourceRequest{Tolerations: []string{TolerationDedicatedNerv}},
		Payload:    payload,
		SecretRefs: []nibmodel.SecretRef{{
			Name:   ingressSecretName,
			Source: source,
			Scope:  nibmodel.SecretScopeHarnessEnv,
		}},
		RequeueOnWorkerLoss: ptrBool(true),
		TaskKind:            kindCollector,
	}
	entry := &collectorEntry{
		id:           spec.ID,
		token:        token,
		secretSource: source,
		taskID:       wireID,
		generation:   taskGeneration,
		sink:         sink,
		submitDone:   make(chan struct{}),
		cleanupGate:  make(chan struct{}, 1),
	}
	if err := h.reserve(spec.ID, entry); err != nil {
		_ = h.deleteSecretBounded(ctx, source)
		return err
	}
	response, rejected, submitErr := submitTask(ctx, h.adapter.transport, wireID, taskSpec)
	h.finishSubmit(entry, response, submitErr)
	if submitErr != nil {
		if rejected {
			_ = h.deleteSecretBounded(ctx, source)
			h.removeIfSame(spec.ID, entry)
			return submitErr
		}
		h.revokeEntry(entry)
		cleanupErr := h.cleanupRemoteEntry(ctx, entry, true)
		return errors.Join(submitErr, cleanupErr)
	}
	if h.isStopRequested(entry) {
		cleanupErr := h.cleanupRemoteEntry(ctx, entry, true)
		return errors.Join(ErrCollectorStopped, cleanupErr)
	}
	return nil
}

// Stop immediately revokes the collector token and retains retryable cleanup
// state until remote cancellation and secret deletion are confirmed.
func (h *NibCollectorHost) Stop(ctx context.Context, collectorID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	collectorID = strings.TrimSpace(collectorID)
	if collectorID == "" {
		return ErrCollectorNotFound
	}
	h.mu.Lock()
	entry, exists := h.collectors[collectorID]
	if !exists || entry == nil {
		h.mu.Unlock()
		return ErrCollectorNotFound
	}
	entry.stopRequested = true
	entry.revoked = true
	entry.token = ""
	local := entry.local
	h.mu.Unlock()

	if local {
		if err := h.adapter.cfg.LocalCollectors.Stop(ctx, collectorID); err != nil {
			return err
		}
		h.removeIfSame(collectorID, entry)
		return nil
	}
	return h.cleanupRemoteEntry(ctx, entry, false)
}

// HandleIngressBatch authenticates a collector batch with its scoped token,
// stamps and validates each event, and delivers events outside the lock. The
// active registration is rechecked before every sink call so revocation or a
// same-ID restart cannot authorize a later event in an old batch.
func (h *NibCollectorHost) HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	entry, err := h.activeEntry(collectorID, bearerToken)
	if err != nil {
		return err
	}
	deliveryCtx := WithIngressDelivery(ctx)
	for index := range events {
		sink, err := h.activeSink(collectorID, entry, bearerToken)
		if err != nil {
			return err
		}
		event := events[index]
		if event.IngestedAt.IsZero() {
			event.IngestedAt = h.adapter.now().UTC()
		}
		if err := event.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrIngressInvalid, err)
		}
		if err := sink(deliveryCtx, event); err != nil {
			return fmt.Errorf("nibadapter: ingress sink event %q: %w", event.EventID, err)
		}
	}
	return nil
}

func (h *NibCollectorHost) activeEntry(collectorID, bearerToken string) (*collectorEntry, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	entry, exists := h.collectors[collectorID]
	if !exists || entry == nil || entry.revoked || entry.stopRequested || entry.token == "" {
		return nil, ErrIngressUnauthorized
	}
	if subtle.ConstantTimeCompare([]byte(entry.token), []byte(bearerToken)) != 1 {
		return nil, ErrIngressUnauthorized
	}
	return entry, nil
}

func (h *NibCollectorHost) activeSink(collectorID string, entry *collectorEntry, bearerToken string) (spi.EventSink, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	current, exists := h.collectors[collectorID]
	if !exists || current != entry || entry.revoked || entry.stopRequested || entry.token == "" {
		return nil, ErrIngressUnauthorized
	}
	if subtle.ConstantTimeCompare([]byte(entry.token), []byte(bearerToken)) != 1 {
		return nil, ErrIngressUnauthorized
	}
	return entry.sink, nil
}

func (h *NibCollectorHost) cleanupRemoteEntry(parent context.Context, entry *collectorEntry, force bool) error {
	if entry == nil {
		return nil
	}
	if parent == nil {
		parent = context.Background()
	}
	if entry.cleanupGate == nil {
		entry.cleanupGate = make(chan struct{}, 1)
	}
	select {
	case entry.cleanupGate <- struct{}{}:
	case <-parent.Done():
		return parent.Err()
	}
	defer func() { <-entry.cleanupGate }()
	var cleanupCtx context.Context
	var cancel context.CancelFunc
	if force {
		cleanupCtx, cancel = context.WithTimeout(context.WithoutCancel(parent), h.adapter.cfg.CleanupTimeout)
	} else {
		cleanupCtx, cancel = context.WithTimeout(parent, h.adapter.cfg.CleanupTimeout)
	}
	defer cancel()

	h.mu.RLock()
	secretSource := entry.secretSource
	secretDeleted := entry.secretDeleted
	cancelConfirmed := entry.cancelConfirmed
	wireID := entry.taskID
	generation := entry.generation
	h.mu.RUnlock()

	var cleanupErrs []error
	if secretSource != "" && !secretDeleted {
		if h.adapter.cfg.IngressSecrets == nil {
			cleanupErrs = append(cleanupErrs, ErrIngressSecretUnavailable)
		} else if err := h.adapter.cfg.IngressSecrets.DeleteIngressSecret(cleanupCtx, secretSource); err != nil {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("nibadapter: delete ingress secret for collector %q: %w", entry.id, err))
		} else {
			h.mu.Lock()
			entry.secretDeleted = true
			h.mu.Unlock()
		}
	}
	if !cancelConfirmed {
		response, err := h.adapter.transport.CancelTask(cleanupCtx, nibtask.CancelTaskReq{
			TaskID:     wireID,
			Generation: generation,
			Reason:     "collector stopped",
		})
		switch {
		case err != nil:
			cleanupErrs = append(cleanupErrs, fmt.Errorf("nibadapter: cancel collector task %q: %w", wireID, err))
		case response == nil:
			cleanupErrs = append(cleanupErrs, fmt.Errorf("nibadapter: cancel collector task %q: nil response", wireID))
		case response.Accepted || isTerminalTaskStatus(response.Status):
			h.mu.Lock()
			entry.cancelConfirmed = true
			h.mu.Unlock()
		default:
			reason := strings.TrimSpace(response.Reason)
			if reason == "" {
				reason = "cancel rejected"
			}
			cleanupErrs = append(cleanupErrs, fmt.Errorf("nibadapter: cancel collector task %q: %s", wireID, reason))
		}
	}
	if len(cleanupErrs) == 0 {
		h.removeIfSame(entry.id, entry)
		return nil
	}
	return errors.Join(cleanupErrs...)
}

func (h *NibCollectorHost) finishSubmit(entry *collectorEntry, response *nibtask.SubmitTaskResp, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if entry.submitClosed {
		return
	}
	entry.submitAccepted = err == nil && response != nil && response.Accepted
	entry.submitErr = err
	entry.submitClosed = true
	close(entry.submitDone)
}

func (h *NibCollectorHost) revokeEntry(entry *collectorEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry.stopRequested = true
	entry.revoked = true
	entry.token = ""
}

func (h *NibCollectorHost) isStopRequested(entry *collectorEntry) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return entry.stopRequested
}

func (h *NibCollectorHost) reserve(id string, entry *collectorEntry) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.collectors[id]; exists {
		return ErrCollectorAlreadyRunning
	}
	h.collectors[id] = entry
	return nil
}

func (h *NibCollectorHost) removeIfSame(id string, entry *collectorEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.collectors[id] == entry {
		delete(h.collectors, id)
	}
}

func (h *NibCollectorHost) deleteSecretBounded(parent context.Context, source string) error {
	if h.adapter.cfg.IngressSecrets == nil {
		return ErrIngressSecretUnavailable
	}
	if parent == nil {
		parent = context.Background()
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), h.adapter.cfg.CleanupTimeout)
	defer cancel()
	return h.adapter.cfg.IngressSecrets.DeleteIngressSecret(cleanupCtx, source)
}

type collectorTaskPayload struct {
	CanonicalTaskID    string          `json:"canonical_task_id"`
	WireTaskID         string          `json:"wire_task_id"`
	CollectorID        string          `json:"collector_id"`
	Provider           string          `json:"provider"`
	SignalType         string          `json:"signal_type"`
	Execution          string          `json:"execution"`
	Guarantee          string          `json:"guarantee"`
	PollIntervalMS     int64           `json:"poll_interval_ms"`
	IngressURL         string          `json:"ingress_url"`
	IngressTokenSecret string          `json:"ingress_token_secret"`
	Config             json.RawMessage `json:"config,omitempty"`
	ConfigBase64       string          `json:"config_base64,omitempty"`
}

func buildCollectorPayload(spec spi.CollectorSpec, ingressURL, secretName, canonicalID, wireID string) (json.RawMessage, error) {
	rawConfig, base64Config := splitPayload(spec.ConfigJSON)
	encoded, err := json.Marshal(collectorTaskPayload{
		CanonicalTaskID:    canonicalID,
		WireTaskID:         wireID,
		CollectorID:        spec.ID,
		Provider:           spec.Provider,
		SignalType:         spec.SignalType,
		Execution:          string(spec.Execution),
		Guarantee:          string(spec.Guarantee),
		PollIntervalMS:     spec.PollInterval.Milliseconds(),
		IngressURL:         ingressURL,
		IngressTokenSecret: secretName,
		Config:             rawConfig,
		ConfigBase64:       base64Config,
	})
	if err != nil {
		return nil, fmt.Errorf("nibadapter: encode collector payload: %w", err)
	}
	return json.RawMessage(encoded), nil
}

func collectorWireTaskID(collectorID, attempt string) string {
	return nibmodel.TaskID(nibmodel.OwnerRef{
		Namespace: nervNamespace,
		Kind:      kindCollector,
		ID:        collectorID,
		SubID:     attempt,
	}, taskGeneration)
}

const maxRandomHexBytes = 64

func randomHex(byteCount int) (string, error) {
	if byteCount <= 0 || byteCount > maxRandomHexBytes {
		return "", fmt.Errorf("nibadapter: invalid random token byte count %d", byteCount)
	}
	buffer := make([]byte, byteCount)
	if _, err := rand.Read(buffer); err != nil {
		return "", fmt.Errorf("nibadapter: generate random token: %w", err)
	}
	return hex.EncodeToString(buffer), nil
}
