// Package nibadapter bridges nerv's runtime SPIs to a remote nib work plane.
//
// Wire identity note: pinned sofa/nib v0.3.0 requires
// TaskSpec.TaskID == model.TaskID(TaskSpec.Owner, TaskSpec.Generation). The
// canonical nerv identifier returned by DeterministicTaskID is therefore kept
// as metadata, while NativeTaskID is used for every wire submission, read, and
// cancellation. Operation IDs are used verbatim on every path so a cold
// Reconcile with an empty RemoteRef reconstructs the identical native task ID.
// Action and task subtypes are preserved in payload metadata rather than in the
// identity-bearing OwnerRef.SubID; resident collectors use a unique per-start
// SubID so a restart after cancellation never collides with an old tombstone.
//
// Executor deployment contract: every submitted task selects the static nib
// executor named "nerv". Operators must register that executor in their nib
// worker. The worker executor receives the adapter's JSON payloads and is
// responsible for:
//   - resident collectors: reading the scoped ingress bearer from
//     rt.Secrets().ValuesForScope("harness_env")[ingress_token_secret], posting
//     batches to ingress_url with that bearer, and advancing checkpoints only
//     after a 200 OK response;
//   - read-only tasks: enforcing timeout_ms and the absolute deadline_unix_ms
//     before launch and throughout execution (including replay after worker
//     loss), and writing the JSON result artifact named result.json;
//   - actions: preserving the declared idempotency policy and surfacing any
//     external side-effect receipt without automatic replay when
//     requeue_on_worker_loss is false.
//
// The adapter tests use a strict protocol double that mirrors the pinned nib
// HTTP wire contract; production deployment requires the worker executor and
// the secret/deletion capabilities configured below.
package nibadapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
)

const (
	// TolerationDedicatedNerv is the anti-starvation toleration attached to
	// every task submitted to nib on behalf of nerv.
	TolerationDedicatedNerv = "dedicated:nerv"

	defaultPollInterval    = 200 * time.Millisecond
	defaultHTTPTimeout     = 30 * time.Second
	defaultCleanupTimeout  = 5 * time.Second
	nervNamespace          = "nerv"
	nervExecutor           = "nerv"
	kindReflex             = "nerv.reflex"
	kindTask               = "nerv.task"
	kindCollector          = "nerv.collector"
	taskGeneration         = uint64(1)
	ingressSecretName      = "ingress_token"
	resultArtifactFileName = "result.json"
)

var (
	// ErrBlobDeleteUnsupported reports that blob deletion was requested without
	// a supported namespace-scoped deletion capability. Pinned nib v0.3.0 has
	// no DELETE blob route and rejects DELETE presign capabilities.
	ErrBlobDeleteUnsupported = errors.New("nibadapter: blob deletion requires a namespace-scoped BlobDeleter capability")
	// ErrIngressSecretUnavailable reports that a remote collector cannot be
	// started because secure worker-only credential delivery is not configured.
	ErrIngressSecretUnavailable = errors.New("nibadapter: secure ingress secret delivery is unavailable")
)

// BlobDeleter is a namespace-scoped deletion capability supplied by the host.
// Pinned nib v0.3.0 exposes only GET/HEAD/PUT presign capabilities and rejects
// DELETE on the blob object route, so deletion must be provided by an operator
// trusted backend or control-plane endpoint. Implementations must actually
// delete key and return ErrBlobNotFound (or nil) for a missing object so
// NibBlobStore.Delete remains idempotent.
type BlobDeleter interface {
	DeleteBlob(ctx context.Context, key string) error
}

// IngressSecretStore provisions and revokes worker-only host secret sources.
// StoreIngressSecret must make value resolvable by the authorized nib worker
// under the returned uppercase host key name without persisting value in nib
// task state. DeleteIngressSecret removes that source during collector Stop.
type IngressSecretStore interface {
	StoreIngressSecret(ctx context.Context, name, value string) (source string, err error)
	DeleteIngressSecret(ctx context.Context, source string) error
}

// Config configures the nib adapter. It intentionally exposes no sofa/nib
// types so core packages can assemble the adapter without importing nib.
type Config struct {
	BaseURL         string
	BearerToken     string
	IngressURL      string
	HTTPClient      *http.Client
	LocalCollectors spi.CollectorHost
	LocalActions    spi.ActionRunner
	// LocalRouteLookup reports the durable local provider route for an
	// operation recovered after restart. It lets Reconcile restore local
	// ownership even when RemoteRef is empty, while genuinely offloaded
	// operations (which have no durable local route) still query nib.
	LocalRouteLookup func(ctx context.Context, operationID string) (provider, actionType string, ok bool, err error)
	PollInterval     time.Duration
	Now              func() time.Time
	// CleanupTimeout bounds best-effort cancellation/secret cleanup issued after
	// a task deadline expires or a submission outcome becomes ambiguous.
	CleanupTimeout time.Duration
	// BlobDeleter supplies the supported namespace-scoped deletion capability
	// required by BlobStore.Delete. Without it Delete fails closed.
	BlobDeleter BlobDeleter
	// IngressSecrets supplies worker-only secret delivery for resident collector
	// ingress tokens. Without it remote collector Start fails closed.
	IngressSecrets IngressSecretStore
	// EvalCacheStore optionally persists compiled code-evaluation artifact
	// references so a cold restart can reuse build output without recompiling.
	EvalCacheStore store.Store
	// TerminalEffect is invoked exactly once for each accepted terminal receipt
	// delivered through the adapter's terminal-notification ingress handler.
	TerminalEffect func(OwnerRef, TerminalReceipt)
}

// Adapter exposes the four nerv SPIs backed by nib plus the scoped Ingress
// callback used by resident collectors.
type Adapter struct {
	cfg           Config
	transport     nibTransport
	collectorHost *NibCollectorHost
	actionRunner  *NibActionRunner
	taskRunner    *NibTaskRunner
	blobStore     *NibBlobStore
	evalCache     *EvalArtifactCache
	notifier      *TerminalNotifier
}

// nibTransport is the package-private seam wrapping sofa/nib/client.Client.
type nibTransport interface {
	SubmitTask(ctx context.Context, spec nibmodel.TaskSpec) (*nibtask.SubmitTaskResp, error)
	GetTask(ctx context.Context, taskID string) (*nibtask.GetTaskResp, error)
	CancelTask(ctx context.Context, req nibtask.CancelTaskReq) (*nibtask.CancelTaskResp, error)
	ListDecisions(ctx context.Context, filter nibclient.DecisionFilter) (*nibclient.ListDecisionsResponse, error)
	PresignBlob(ctx context.Context, req nibclient.PresignBlobRequest) (*nibclient.PresignBlobResponse, error)
}

type sofaNibTransport struct {
	client *nibclient.Client
}

func (t *sofaNibTransport) SubmitTask(ctx context.Context, spec nibmodel.TaskSpec) (*nibtask.SubmitTaskResp, error) {
	return t.client.SubmitTask(ctx, spec, nibclient.SubmitTaskOptions{})
}

func (t *sofaNibTransport) GetTask(ctx context.Context, taskID string) (*nibtask.GetTaskResp, error) {
	return t.client.GetTask(ctx, taskID, 0)
}

func (t *sofaNibTransport) CancelTask(ctx context.Context, req nibtask.CancelTaskReq) (*nibtask.CancelTaskResp, error) {
	return t.client.CancelTask(ctx, req)
}

func (t *sofaNibTransport) ListDecisions(ctx context.Context, filter nibclient.DecisionFilter) (*nibclient.ListDecisionsResponse, error) {
	return t.client.ListDecisions(ctx, filter)
}

func (t *sofaNibTransport) PresignBlob(ctx context.Context, req nibclient.PresignBlobRequest) (*nibclient.PresignBlobResponse, error) {
	return t.client.PresignBlob(ctx, req)
}

// New constructs a nib-backed Adapter.
func New(cfg Config) (*Adapter, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	client := &nibclient.Client{
		BaseURL:    normalized.BaseURL,
		HTTPClient: normalized.HTTPClient,
		Token:      normalized.BearerToken,
	}
	adapter := &Adapter{
		cfg:       normalized,
		transport: &sofaNibTransport{client: client},
	}
	adapter.collectorHost = &NibCollectorHost{adapter: adapter, collectors: make(map[string]*collectorEntry)}
	adapter.actionRunner = &NibActionRunner{adapter: adapter, localOps: make(map[string]struct{}), maxLocalOps: maxLocalActionOwnership}
	adapter.taskRunner = &NibTaskRunner{adapter: adapter}
	adapter.blobStore = &NibBlobStore{adapter: adapter}
	adapter.evalCache = newEvalArtifactCache(normalized.EvalCacheStore)
	if normalized.TerminalEffect != nil {
		adapter.notifier = NewTerminalNotifierWithEffect(normalized.TerminalEffect)
	} else {
		adapter.notifier = NewTerminalNotifier()
	}
	return adapter, nil
}

func normalizeConfig(cfg Config) (Config, error) {
	cfg.BaseURL = strings.TrimSpace(cfg.BaseURL)
	if cfg.BaseURL == "" {
		return Config{}, errors.New("nibadapter: base URL must not be blank")
	}
	if cfg.PollInterval < 0 {
		return Config{}, fmt.Errorf("nibadapter: poll interval %s must not be negative", cfg.PollInterval)
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.CleanupTimeout < 0 {
		return Config{}, fmt.Errorf("nibadapter: cleanup timeout %s must not be negative", cfg.CleanupTimeout)
	}
	if cfg.CleanupTimeout == 0 {
		cfg.CleanupTimeout = defaultCleanupTimeout
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if isNilInterface(cfg.LocalCollectors) {
		cfg.LocalCollectors = nil
	}
	if isNilInterface(cfg.LocalActions) {
		cfg.LocalActions = nil
	}
	if isNilInterface(cfg.BlobDeleter) {
		cfg.BlobDeleter = nil
	}
	if isNilInterface(cfg.IngressSecrets) {
		cfg.IngressSecrets = nil
	}
	if isNilInterface(cfg.EvalCacheStore) {
		cfg.EvalCacheStore = nil
	}
	return cfg, nil
}

// CollectorHost returns the nib-backed CollectorHost.
func (a *Adapter) CollectorHost() spi.CollectorHost {
	return a.collectorHost
}

// ActionRunner returns the nib-backed ActionRunner.
func (a *Adapter) ActionRunner() spi.ActionRunner {
	return a.actionRunner
}

// TaskRunner returns the nib-backed TaskRunner.
func (a *Adapter) TaskRunner() spi.TaskRunner {
	return a.taskRunner
}

// BlobStore returns the nib-backed BlobStore.
func (a *Adapter) BlobStore() spi.BlobStore {
	return a.blobStore
}

// TerminalNotifier returns the nib terminal-notification ingress handler.
func (a *Adapter) TerminalNotifier() *TerminalNotifier {
	if a == nil {
		return nil
	}
	return a.notifier
}

// HandleIngressBatch authenticates and delivers one collector batch. A nil
// return is the 200-OK signal that allows the remote collector to advance its
// durable checkpoint cursor.
func (a *Adapter) HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error {
	return a.collectorHost.HandleIngressBatch(ctx, collectorID, bearerToken, events)
}

// DeterministicTaskID returns the canonical nerv identifier derived solely from
// (kind, operationID). It is stable across restarts and recorded in payload
// metadata; pinned nib submissions use NativeTaskID instead.
func DeterministicTaskID(kind, operationID string) string {
	canonical, err := json.Marshal(struct {
		Namespace string `json:"namespace"`
		Kind      string `json:"kind"`
		ID        string `json:"id"`
	}{Namespace: nervNamespace, Kind: kind, ID: operationID})
	if err != nil {
		// The struct contains only strings and cannot fail to marshal.
		panic(err)
	}
	sum := sha256.Sum256(canonical)
	return "nerv-" + hex.EncodeToString(sum[:])
}

// NativeTaskID returns the pinned nib wire task ID for an action or task. It is
// derived from stable owner fields (namespace, kind, verbatim operationID) and
// generation 1, matching model.TaskID(owner, generation) in sofa/nib v0.3.0.
// Reconcile reconstructs the same value when RemoteRef is empty.
func NativeTaskID(kind, operationID string) string {
	return nibmodel.TaskID(nibmodel.OwnerRef{
		Namespace: nervNamespace,
		Kind:      kind,
		ID:        operationID,
	}, taskGeneration)
}

func (a *Adapter) now() time.Time {
	if a == nil || a.cfg.Now == nil {
		return time.Now()
	}
	return a.cfg.Now()
}

func isNilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
