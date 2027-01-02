package nibprovider_test

import (
	"context"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/conformance"
	nibprovider "github.com/lonegunmanb/nerv/providers/nib"
	"github.com/zclconf/go-cty/cty"
)

const canarySecret = "nib-canary-secret-token"

func TestNibProvider_Adversarial(t *testing.T) {
	t.Parallel()
	t.Run("probe1_conformance", testProbe1Conformance)
	t.Run("probe2_diag_depth_storm_immunity", testProbe2DiagDepthStormImmunity)
	t.Run("probe3_emergency_alert_cluster_down", testProbe3EmergencyAlertClusterDown)
	t.Run("probe4_fail_closed_and_default_manual", testProbe4FailClosedAndDefaultManual)
	t.Run("probe5_zero_nib_imports", testProbe5ZeroNibImports)
	t.Run("pollers_cursor_dedup_and_retry", testPollersCursorDedupAndRetry)
	t.Run("client_redaction_and_url_validation", testClientRedactionAndURLValidation)
	t.Run("run_task_hcl_config", testRunTaskHCLConfig)
}

func fixedClock() time.Time {
	return time.Date(2026, 7, 20, 9, 0, 0, 0, time.UTC)
}

func encode(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return data
}

func causalEnvelope(operationID string) protocol.CausalEnvelope {
	return protocol.CausalEnvelope{
		ResourceKey:  "nerv/nib-cluster",
		EventID:      "evt-" + operationID,
		OperationID:  operationID,
		PlanRevision: "rev-1",
		AuthzEpoch:   1,
	}
}

func staticSecrets(t *testing.T, values map[string]string) plugin.SecretResolver {
	t.Helper()
	resolver, err := plugin.NewStaticSecretResolver(values)
	if err != nil {
		t.Fatalf("static secret resolver: %v", err)
	}
	return resolver
}

func testDeps(t *testing.T, secrets map[string]string, httpClient *http.Client) plugin.ProviderDeps {
	t.Helper()
	var resolver plugin.SecretResolver
	if secrets != nil {
		resolver = staticSecrets(t, secrets)
	}
	return plugin.ProviderDeps{
		Secrets:    resolver,
		HTTPClient: httpClient,
		Now:        fixedClock,
	}
}

type fakeNibServer struct {
	server            *httptest.Server
	mu                sync.Mutex
	events            []map[string]any
	nextCursor        uint64
	workers           []map[string]any
	pendingQueueDepth int
	decisions         []map[string]any
	statusByPath      map[string]int
	retryAfter        string
	requests          int
	lastQuery         map[string]string
	queriesByPath     map[string]map[string]string
	lastAuth          string
}

func newFakeNibServer(t *testing.T) *fakeNibServer {
	t.Helper()
	fake := &fakeNibServer{
		events:        make([]map[string]any, 0),
		workers:       make([]map[string]any, 0),
		decisions:     make([]map[string]any, 0),
		statusByPath:  make(map[string]int),
		queriesByPath: make(map[string]map[string]string),
	}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		fake.requests++
		fake.lastAuth = r.Header.Get("Authorization")
		fake.lastQuery = make(map[string]string, len(r.URL.Query()))
		for key, values := range r.URL.Query() {
			if len(values) > 0 {
				fake.lastQuery[key] = values[0]
			}
		}
		fake.queriesByPath[r.URL.Path] = fake.lastQuery
		if fake.retryAfter != "" {
			w.Header().Set("Retry-After", fake.retryAfter)
		}
		if status, ok := fake.statusByPath[r.URL.Path]; ok {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/events":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events":      fake.events,
				"next_cursor": fake.nextCursor,
			})
		case "/api/v1/decisions":
			_ = json.NewEncoder(w).Encode(map[string]any{"decisions": fake.decisions})
		case "/api/v1/workers":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workers":             fake.workers,
				"pending_queue_depth": fake.pendingQueueDepth,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *fakeNibServer) setEvents(events ...map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = events
}

func (f *fakeNibServer) setWorkers(workers ...map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workers = workers
}

func (f *fakeNibServer) setStatus(path string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusByPath[path] = status
}

func (f *fakeNibServer) setRetryAfter(value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retryAfter = value
}

func (f *fakeNibServer) queryValue(path, key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queriesByPath[path][key]
}

type webhookRequest struct {
	method string
	path   string
	header http.Header
	body   []byte
}

type fakeWebhook struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests []webhookRequest
	status   int
}

func newFakeWebhook(t *testing.T) *fakeWebhook {
	t.Helper()
	hook := &fakeWebhook{status: http.StatusOK}
	hook.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		hook.mu.Lock()
		hook.requests = append(hook.requests, webhookRequest{
			method: r.Method,
			path:   r.URL.Path,
			header: r.Header.Clone(),
			body:   body,
		})
		status := hook.status
		hook.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(hook.server.Close)
	return hook
}

func (h *fakeWebhook) setStatus(status int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.status = status
}

func (h *fakeWebhook) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.requests)
}

func (h *fakeWebhook) last() webhookRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.requests) == 0 {
		return webhookRequest{}
	}
	return h.requests[len(h.requests)-1]
}

func testProbe1Conformance(t *testing.T) {
	t.Parallel()
	fake := newFakeNibServer(t)
	fake.setEvents(map[string]any{
		"cursor":     1,
		"event_id":   "evt-task-1",
		"type":       "task_failed",
		"task_id":    "task-1",
		"timestamp":  "2026-07-20T08:00:00Z",
		"payload":    map[string]any{"status": "failed", "waiting_human_sec": 0, "nerv_diag_depth": 0},
		"generation": 1,
	})
	fake.nextCursor = 1
	fake.setWorkers(map[string]any{
		"process_id":        "worker-1",
		"status":            "healthy",
		"queue_depth":       2,
		"last_heartbeat_at": "2026-07-20T08:00:00Z",
	})
	hook := newFakeWebhook(t)
	deps := testDeps(t, map[string]string{"nib": canarySecret}, fake.server.Client())
	provider := nibprovider.NewProvider()

	taskSpec := spi.CollectorSpec{
		ID:         "conformance-nib-task-event",
		Provider:   "nib",
		SignalType: nibprovider.SignalTaskEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
		ConfigJSON: encode(t, map[string]any{
			"base_url":       fake.server.URL,
			"token_ref":      "nib",
			"namespace":      "nerv",
			"max_diag_depth": 1,
		}),
	}
	taskErrorSpec := taskSpec
	taskErrorSpec.ID = "conformance-error-nib-task-event"
	taskErrorSpec.ConfigJSON = encode(t, map[string]any{
		"base_url":       fake.server.URL,
		"token_ref":      "missing",
		"namespace":      "nerv",
		"max_diag_depth": 1,
	})
	workerSpec := spi.CollectorSpec{
		ID:         "conformance-nib-worker-event",
		Provider:   "nib",
		SignalType: nibprovider.SignalWorkerEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryStateSnapshot,
		ConfigJSON: encode(t, map[string]any{
			"base_url":  fake.server.URL,
			"token_ref": "nib",
		}),
	}
	workerErrorSpec := workerSpec
	workerErrorSpec.ID = "conformance-error-nib-worker-event"
	workerErrorSpec.ConfigJSON = encode(t, map[string]any{
		"base_url":  fake.server.URL,
		"token_ref": "missing",
	})

	fixture := conformance.ProviderFixture{
		Provider:            provider,
		CanarySecret:        canarySecret,
		AllowComplexOffload: true,
		Pollers: []conformance.PollerFixture{
			{Spec: taskSpec, Deps: deps, ErrorSpec: &taskErrorSpec},
			{Spec: workerSpec, Deps: deps, ErrorSpec: &workerErrorSpec},
		},
		Actions: []conformance.ActionFixture{
			{
				ActionType: nibprovider.ReflexRunTask,
				ConfigJSON: encode(t, map[string]any{
					"executor":          "nerv",
					"priority":          5,
					"resources":         map[string]string{"cpu": "1"},
					"inputs":            map[string]string{"k": "v"},
					"secret_refs":       []string{"nib"},
					"payload":           "{}",
					"recovery_policy":   "manual",
					"parent_diag_depth": 0,
					"max_diag_depth":    1,
				}),
				ErrorCfgJSON: encode(t, map[string]any{
					"executor":        "nerv",
					"recovery_policy": "manual",
				}),
				Deps: deps,
				SampleRequest: plugin.ActionRequest{
					Causal:      causalEnvelope("op-conformance-run-task"),
					Provider:    "nib",
					ActionType:  nibprovider.ReflexRunTask,
					Idempotency: spi.IdempotencyNonReplayable,
					Execution:   spi.ExecutionPureNetworkIO,
					PayloadJSON: []byte(`{}`),
				},
				SampleRemoteRef: "nib.nib_run_task:op-conformance-run-task",
			},
			{
				ActionType: nibprovider.ReflexEmergencyAlert,
				ConfigJSON: encode(t, map[string]any{
					"webhook_url": hook.server.URL + "/alert",
					"token_ref":   "nib",
					"severity":    "critical",
					"summary":     "nib cluster down",
					"detail":      "conformance",
				}),
				ErrorCfgJSON: encode(t, map[string]any{
					"webhook_url": hook.server.URL + "/alert",
					"token_ref":   "missing",
					"severity":    "critical",
					"summary":     "nib cluster down",
				}),
				Deps: deps,
				SampleRequest: plugin.ActionRequest{
					Causal:      causalEnvelope("op-conformance-alert"),
					Provider:    "nib",
					ActionType:  nibprovider.ReflexEmergencyAlert,
					Idempotency: spi.IdempotencyIdempotent,
					Execution:   spi.ExecutionPureNetworkIO,
					PayloadJSON: []byte(`{}`),
				},
				SampleRemoteRef: "nib.nib_emergency_alert:op-conformance-alert",
			},
		},
	}
	conformance.RunProviderConformance(t, fixture)
}

func testProbe2DiagDepthStormImmunity(t *testing.T) {
	t.Parallel()
	fake := newFakeNibServer(t)
	fake.setEvents(
		map[string]any{
			"cursor":    7,
			"event_id":  "evt-storm-payload",
			"type":      "task_failed",
			"task_id":   "task-storm",
			"timestamp": "2026-07-20T08:00:00Z",
			"payload":   map[string]any{"status": "failed", "nerv_diag_depth": 1},
		},
		map[string]any{
			"cursor":          8,
			"event_id":        "evt-storm-top",
			"type":            "task_failed",
			"task_id":         "task-storm-top",
			"nerv_diag_depth": 1,
			"timestamp":       "2026-07-20T08:00:01Z",
		},
	)
	fake.nextCursor = 8
	deps := testDeps(t, map[string]string{"nib": "token"}, fake.server.Client())
	poll, err := nibprovider.NewProvider().NewPoller(spi.CollectorSpec{
		ID:         "watch-nib-tasks",
		Provider:   "nib",
		SignalType: nibprovider.SignalTaskEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
		ConfigJSON: encode(t, map[string]any{
			"base_url":       fake.server.URL,
			"token_ref":      "nib",
			"max_diag_depth": 1,
		}),
	}, deps)
	if err != nil {
		t.Fatalf("construct task event poller: %v", err)
	}
	result, err := poll(context.Background(), "")
	if err != nil {
		t.Fatalf("poll task events: %v", err)
	}
	if len(result.Events) != 2 {
		t.Fatalf("task events = %d, want 2", len(result.Events))
	}
	for _, ev := range result.Events {
		var payload struct {
			TaskID     string `json:"task_id"`
			Status     string `json:"status"`
			DiagDepth  int    `json:"diag_depth"`
			DiagImmune bool   `json:"diag_immune"`
		}
		if err := json.Unmarshal(ev.Payload, &payload); err != nil {
			t.Fatalf("decode task event payload: %v", err)
		}
		if payload.TaskID == "" || payload.Status != "failed" {
			t.Fatalf("unexpected task event payload: %+v", payload)
		}
		if payload.DiagDepth != 1 || !payload.DiagImmune {
			t.Fatalf("diag depth = %d immune = %v, want depth 1 immune true", payload.DiagDepth, payload.DiagImmune)
		}
	}
	if _, err := nibprovider.ValidateDiagDepth(1, 1); !errors.Is(err, nibprovider.ErrDiagDepthExceeded) {
		t.Fatalf("ValidateDiagDepth(1,1) error = %v, want ErrDiagDepthExceeded", err)
	}
	if next, err := nibprovider.ValidateDiagDepth(0, 0); err != nil || next != 1 {
		t.Fatalf("ValidateDiagDepth(0,0) = (%d, %v), want (1, nil)", next, err)
	}
	if _, err := nibprovider.ValidateDiagDepth(-1, 1); err == nil {
		t.Fatal("ValidateDiagDepth(-1,1) accepted negative depth")
	}
	if _, err := nibprovider.ParseRunTaskConfig(encode(t, map[string]any{
		"executor":          "nerv",
		"parent_diag_depth": 1,
		"max_diag_depth":    1,
	})); !errors.Is(err, nibprovider.ErrDiagDepthExceeded) {
		t.Fatalf("run task config parent>=max error = %v, want ErrDiagDepthExceeded", err)
	}
}

func testProbe3EmergencyAlertClusterDown(t *testing.T) {
	t.Parallel()
	fake := newFakeNibServer(t)
	fake.server.Close()
	hook := newFakeWebhook(t)
	deps := testDeps(t, map[string]string{"nib": canarySecret}, nil)
	handler, err := nibprovider.NewProvider().NewActionHandler(nibprovider.ReflexEmergencyAlert, encode(t, map[string]any{
		"webhook_url": hook.server.URL + "/emergency",
		"token_ref":   "nib",
		"severity":    "critical",
		"summary":     "nib cluster unreachable",
		"detail":      "probe 3",
	}), deps)
	if err != nil {
		t.Fatalf("construct emergency alert handler: %v", err)
	}
	req := plugin.ActionRequest{
		Causal:      causalEnvelope("op-emergency-probe"),
		Provider:    "nib",
		ActionType:  nibprovider.ReflexEmergencyAlert,
		Idempotency: spi.IdempotencyIdempotent,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: []byte(`{}`),
	}
	receipt, err := handler.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("emergency alert execute: %v", err)
	}
	if receipt.Status != spi.ActionStatusSucceeded {
		t.Fatalf("emergency alert status = %q, want succeeded", receipt.Status)
	}
	if hook.count() != 1 {
		t.Fatalf("webhook requests = %d, want 1", hook.count())
	}
	got := hook.last()
	if got.method != http.MethodPost || got.path != "/emergency" {
		t.Fatalf("webhook request = %s %s, want POST /emergency", got.method, got.path)
	}
	if got.header.Get("X-Nerv-Operation-ID") != "op-emergency-probe" {
		t.Fatalf("X-Nerv-Operation-ID = %q", got.header.Get("X-Nerv-Operation-ID"))
	}
	if got.header.Get("Authorization") != "Bearer "+canarySecret {
		t.Fatalf("Authorization = %q, want bearer secret", got.header.Get("Authorization"))
	}
	var body struct {
		OperationID string `json:"operation_id"`
		Severity    string `json:"severity"`
		Summary     string `json:"summary"`
		Detail      string `json:"detail"`
	}
	if err := json.Unmarshal(got.body, &body); err != nil {
		t.Fatalf("decode webhook body: %v", err)
	}
	if body.OperationID != "op-emergency-probe" || body.Severity != "critical" || body.Summary != "nib cluster unreachable" || body.Detail != "probe 3" {
		t.Fatalf("unexpected webhook body: %+v", body)
	}
	reconciled, err := handler.Reconcile(context.Background(), "op-emergency-probe", "remote-ref")
	if err != nil {
		t.Fatalf("reconcile emergency alert: %v", err)
	}
	if reconciled.Status != spi.ActionStatusUnknown {
		t.Fatalf("reconcile status = %q, want unknown", reconciled.Status)
	}
	if hook.count() != 1 {
		t.Fatalf("reconcile re-sent webhook: requests = %d, want 1", hook.count())
	}
	for _, tc := range []struct {
		status int
		want   spi.ActionStatus
	}{
		{http.StatusBadRequest, spi.ActionStatusFailed},
		{http.StatusNotFound, spi.ActionStatusFailed},
		{http.StatusTooManyRequests, spi.ActionStatusUnknown},
		{http.StatusInternalServerError, spi.ActionStatusUnknown},
	} {
		hook.setStatus(tc.status)
		gotReceipt, gotErr := handler.Execute(context.Background(), req)
		if gotErr != nil {
			t.Fatalf("status %d execute error: %v", tc.status, gotErr)
		}
		if gotReceipt.Status != tc.want {
			t.Fatalf("status %d receipt = %q, want %q", tc.status, gotReceipt.Status, tc.want)
		}
	}
	hook.setStatus(http.StatusOK)
	deadHook := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := deadHook.URL
	deadHook.Close()
	deadHandler, err := nibprovider.NewProvider().NewActionHandler(nibprovider.ReflexEmergencyAlert, encode(t, map[string]any{
		"webhook_url": deadURL + "/alert",
		"severity":    "critical",
		"summary":     "network down",
	}), deps)
	if err != nil {
		t.Fatalf("construct dead webhook handler: %v", err)
	}
	deadReceipt, deadErr := deadHandler.Execute(context.Background(), req)
	if deadErr != nil {
		t.Fatalf("dead webhook execute error: %v", deadErr)
	}
	if deadReceipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("dead webhook status = %q, want unknown", deadReceipt.Status)
	}
}

type blockingRoundTripper struct {
	attempts atomic.Int64
}

func (b *blockingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	b.attempts.Add(1)
	return nil, errors.New("blocked outbound request")
}

func testProbe4FailClosedAndDefaultManual(t *testing.T) {
	t.Parallel()
	guard := &blockingRoundTripper{}
	deps := plugin.ProviderDeps{
		Secrets:    staticSecrets(t, map[string]string{"nib": canarySecret}),
		HTTPClient: &http.Client{Transport: guard},
		Now:        fixedClock,
	}
	provider := nibprovider.NewProvider()
	runCfg := encode(t, map[string]any{"executor": "nerv"})
	parsed, err := nibprovider.ParseRunTaskConfig(runCfg)
	if err != nil {
		t.Fatalf("parse default run task config: %v", err)
	}
	if parsed.RecoveryPolicy != "manual" {
		t.Fatalf("default recovery_policy = %q, want manual", parsed.RecoveryPolicy)
	}
	if parsed.MaxDiagDepth != 1 || parsed.ParentDiagDepth != 0 {
		t.Fatalf("default diag depth = (%d, %d), want (0, 1)", parsed.ParentDiagDepth, parsed.MaxDiagDepth)
	}
	if _, err := nibprovider.ParseRunTaskConfig(encode(t, map[string]any{
		"executor":        "nerv",
		"recovery_policy": "always",
	})); !errors.Is(err, nibprovider.ErrInvalidRecoveryPolicy) {
		t.Fatalf("invalid recovery_policy error = %v, want ErrInvalidRecoveryPolicy", err)
	}
	if automatic, err := nibprovider.ParseRunTaskConfig(encode(t, map[string]any{
		"executor":        "nerv",
		"recovery_policy": "automatic",
	})); err != nil || automatic.RecoveryPolicy != "automatic" {
		t.Fatalf("automatic recovery_policy = (%+v, %v)", automatic, err)
	}
	runHandler, err := provider.NewActionHandler(nibprovider.ReflexRunTask, runCfg, deps)
	if err != nil {
		t.Fatalf("construct run task handler: %v", err)
	}
	policyHandler, ok := runHandler.(interface{ RecoveryPolicy() string })
	if !ok || policyHandler.RecoveryPolicy() != "manual" {
		t.Fatal("run task handler does not report default manual recovery policy")
	}
	for _, execution := range []spi.ExecutionClass{spi.ExecutionComplexOffload, spi.ExecutionPureNetworkIO} {
		receipt, execErr := runHandler.Execute(context.Background(), plugin.ActionRequest{
			Causal:      causalEnvelope("op-run-task"),
			Provider:    "nib",
			ActionType:  nibprovider.ReflexRunTask,
			Idempotency: spi.IdempotencyNonReplayable,
			Execution:   execution,
		})
		if !errors.Is(execErr, spi.ErrNibRequired) {
			t.Fatalf("nib_run_task execute(%s) error = %v, want ErrNibRequired", execution, execErr)
		}
		if receipt.Status == spi.ActionStatusSucceeded {
			t.Fatalf("nib_run_task execute(%s) unexpectedly succeeded", execution)
		}
	}
	alertHandler, err := provider.NewActionHandler(nibprovider.ReflexEmergencyAlert, encode(t, map[string]any{
		"webhook_url": "http://127.0.0.1:1/alert",
		"severity":    "critical",
		"summary":     "down",
	}), deps)
	if err != nil {
		t.Fatalf("construct emergency handler: %v", err)
	}
	if _, err := alertHandler.Execute(context.Background(), plugin.ActionRequest{
		Causal:      causalEnvelope("op-alert-fail-closed"),
		Provider:    "nib",
		ActionType:  nibprovider.ReflexEmergencyAlert,
		Idempotency: spi.IdempotencyIdempotent,
		Execution:   spi.ExecutionComplexOffload,
	}); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("emergency alert complex offload error = %v, want ErrNibRequired", err)
	}
	if attempts := guard.attempts.Load(); attempts != 0 {
		t.Fatalf("outbound HTTP attempts = %d, want 0", attempts)
	}
	var runTaskSchema, alertSchema *plugin.BlockSchema
	for _, schema := range provider.Schemas() {
		switch schema.TypeName {
		case nibprovider.ReflexRunTask:
			copy := schema
			runTaskSchema = &copy
		case nibprovider.ReflexEmergencyAlert:
			copy := schema
			alertSchema = &copy
		}
	}
	if runTaskSchema == nil || runTaskSchema.Execution != spi.ExecutionComplexOffload || runTaskSchema.Idempotency != spi.IdempotencyNonReplayable {
		t.Fatalf("nib_run_task schema = %+v, want complex offload + non_replayable", runTaskSchema)
	}
	if _, ok := runTaskSchema.Attributes["recovery_policy"]; !ok {
		t.Fatal("nib_run_task schema missing recovery_policy attribute")
	}
	if alertSchema == nil || alertSchema.Execution != spi.ExecutionPureNetworkIO || alertSchema.Idempotency != spi.IdempotencyIdempotent {
		t.Fatalf("nib_emergency_alert schema = %+v, want pure network io + idempotent", alertSchema)
	}
	for _, name := range []string{"webhook_url", "severity", "summary"} {
		attr, ok := alertSchema.Attributes[name]
		if !ok || !attr.Required || attr.Type != cty.String {
			t.Fatalf("nib_emergency_alert attribute %q = %+v, want required string", name, attr)
		}
	}
	if attr := alertSchema.Attributes["token_ref"]; !attr.SecretRef {
		t.Fatal("nib_emergency_alert token_ref is not marked SecretRef")
	}
}

func testProbe5ZeroNibImports(t *testing.T) {
	t.Parallel()
	forbidden := []string{
		"github.com/lonegunmanb/sofa/nib",
		"github.com/lonegunmanb/nib",
		"adapters/nib",
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read provider directory: %v", err)
	}
	checked := 0
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		checked++
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import %s in %s: %v", imp.Path.Value, name, err)
			}
			for _, fragment := range forbidden {
				if strings.Contains(path, fragment) {
					t.Errorf("%s imports forbidden package %q", name, path)
				}
			}
		}
	}
	if checked < 4 {
		t.Fatalf("checked %d Go files, want at least 4", checked)
	}
}

func testPollersCursorDedupAndRetry(t *testing.T) {
	t.Parallel()
	fake := newFakeNibServer(t)
	fake.setEvents(map[string]any{
		"cursor":    3,
		"event_id":  "evt-dedup",
		"type":      "task_failed",
		"task_id":   "task-dedup",
		"timestamp": "2026-07-20T08:00:00Z",
		"payload":   map[string]any{"status": "failed"},
	})
	fake.nextCursor = 3
	deps := testDeps(t, map[string]string{"nib": "token"}, fake.server.Client())
	taskPoll, err := nibprovider.NewProvider().NewPoller(spi.CollectorSpec{
		ID:         "watch-tasks",
		Provider:   "nib",
		SignalType: nibprovider.SignalTaskEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
		ConfigJSON: encode(t, map[string]any{"base_url": fake.server.URL, "token_ref": "nib", "namespace": "nerv"}),
	}, deps)
	if err != nil {
		t.Fatalf("construct task poller: %v", err)
	}
	first, err := taskPoll(context.Background(), "")
	if err != nil {
		t.Fatalf("first task poll: %v", err)
	}
	if len(first.Events) != 1 {
		t.Fatalf("first task poll events = %d, want 1", len(first.Events))
	}
	if got := fake.queryValue("/api/v1/events", "namespace"); got != "nerv" {
		t.Fatalf("task poll namespace query = %q, want nerv", got)
	}
	second, err := taskPoll(context.Background(), first.NextCursor)
	if err != nil {
		t.Fatalf("second task poll: %v", err)
	}
	if len(second.Events) != 0 {
		t.Fatalf("second task poll replayed %d events, want 0", len(second.Events))
	}
	if got := fake.queryValue("/api/v1/events", "after_cursor"); got != "3" {
		t.Fatalf("task poll after_cursor = %q, want 3", got)
	}
	for _, badCursor := range []string{"{not-json", "null", "[]", "42", `"cursor"`} {
		if _, err := taskPoll(context.Background(), badCursor); err == nil {
			t.Errorf("task poller accepted malformed cursor %q", badCursor)
		}
	}

	fake.setWorkers(map[string]any{
		"process_id":        "worker-1",
		"status":            "healthy",
		"queue_depth":       2,
		"last_heartbeat_at": "2026-07-20T08:00:00Z",
	})
	workerPoll, err := nibprovider.NewProvider().NewPoller(spi.CollectorSpec{
		ID:         "watch-workers",
		Provider:   "nib",
		SignalType: nibprovider.SignalWorkerEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryStateSnapshot,
		ConfigJSON: encode(t, map[string]any{"base_url": fake.server.URL, "token_ref": "nib"}),
	}, deps)
	if err != nil {
		t.Fatalf("construct worker poller: %v", err)
	}
	w1, err := workerPoll(context.Background(), "")
	if err != nil || len(w1.Events) != 1 {
		t.Fatalf("worker poll 1 = (%d events, %v), want 1", len(w1.Events), err)
	}
	if got := fake.queryValue("/api/v1/workers", "include_dead"); got != "true" {
		t.Fatalf("worker poll include_dead = %q, want true", got)
	}
	var workerPayload struct {
		WorkerID        string `json:"worker_id"`
		Status          string `json:"status"`
		QueueDepth      int    `json:"queue_depth"`
		LastHeartbeatAt string `json:"last_heartbeat_at"`
	}
	if err := json.Unmarshal(w1.Events[0].Payload, &workerPayload); err != nil {
		t.Fatalf("decode worker payload: %v", err)
	}
	if workerPayload.WorkerID != "worker-1" || workerPayload.Status != "healthy" || workerPayload.QueueDepth != 2 || workerPayload.LastHeartbeatAt == "" {
		t.Fatalf("unexpected worker payload: %+v", workerPayload)
	}
	w2, err := workerPoll(context.Background(), w1.NextCursor)
	if err != nil || len(w2.Events) != 0 {
		t.Fatalf("worker poll 2 = (%d events, %v), want 0", len(w2.Events), err)
	}
	fake.setWorkers(map[string]any{
		"process_id":        "worker-1",
		"status":            "healthy",
		"queue_depth":       5,
		"last_heartbeat_at": "2026-07-20T08:01:00Z",
	})
	w3, err := workerPoll(context.Background(), w2.NextCursor)
	if err != nil || len(w3.Events) != 1 {
		t.Fatalf("worker backlog change = (%d events, %v), want 1", len(w3.Events), err)
	}
	if err := json.Unmarshal(w3.Events[0].Payload, &workerPayload); err != nil || workerPayload.QueueDepth != 5 {
		t.Fatalf("worker backlog payload = (%+v, %v), want queue_depth 5", workerPayload, err)
	}
	fake.setWorkers()
	w4, err := workerPoll(context.Background(), w3.NextCursor)
	if err != nil || len(w4.Events) != 1 {
		t.Fatalf("worker offline change = (%d events, %v), want 1", len(w4.Events), err)
	}
	if err := json.Unmarshal(w4.Events[0].Payload, &workerPayload); err != nil || workerPayload.Status != "offline" {
		t.Fatalf("worker offline payload = (%+v, %v), want offline", workerPayload, err)
	}
	fake.setWorkers(map[string]any{
		"process_id": "worker-1",
		"status":     "healthy",
	})
	w5, err := workerPoll(context.Background(), w4.NextCursor)
	if err != nil || len(w5.Events) != 1 {
		t.Fatalf("worker recovery change = (%d events, %v), want 1", len(w5.Events), err)
	}
	if err := json.Unmarshal(w5.Events[0].Payload, &workerPayload); err != nil || workerPayload.Status != "healthy" {
		t.Fatalf("worker recovery payload = (%+v, %v), want healthy", workerPayload, err)
	}
	for _, badCursor := range []string{"{not-json", "null", "[]"} {
		if _, err := workerPoll(context.Background(), badCursor); err == nil {
			t.Errorf("worker poller accepted malformed cursor %q", badCursor)
		}
	}

	fake.setStatus("/api/v1/events", http.StatusTooManyRequests)
	fake.setRetryAfter("5")
	retryResult, retryErr := taskPoll(context.Background(), w5.NextCursor)
	var rateLimit *nibprovider.RateLimitError
	if !errors.As(retryErr, &rateLimit) {
		t.Fatalf("429 error = %v, want RateLimitError", retryErr)
	}
	if retryResult.RetryAfter != 5*time.Second || rateLimit.RetryAfter != 5*time.Second {
		t.Fatalf("retry after = %s / %s, want 5s", retryResult.RetryAfter, rateLimit.RetryAfter)
	}
	fake.setStatus("/api/v1/events", http.StatusServiceUnavailable)
	fake.setRetryAfter("3")
	backoffResult, backoffErr := taskPoll(context.Background(), w5.NextCursor)
	if backoffErr == nil {
		t.Fatal("503 poll returned nil error")
	}
	if backoffResult.RetryAfter != 3*time.Second {
		t.Fatalf("503 retry after = %s, want 3s", backoffResult.RetryAfter)
	}
}

func testClientRedactionAndURLValidation(t *testing.T) {
	t.Parallel()
	for _, baseURL := range []string{
		"",
		"ftp://127.0.0.1:8080",
		"http://user:pass@127.0.0.1:8080",
		"http://127.0.0.1:8080?x=1",
		"http://127.0.0.1:8080#frag",
		"http:///missing-host",
	} {
		if _, err := nibprovider.NewClient(nibprovider.ClientConfig{BaseURL: baseURL}); err == nil {
			t.Errorf("NewClient accepted invalid base_url %q", baseURL)
		}
	}
	if _, err := nibprovider.NewClient(nibprovider.ClientConfig{BaseURL: "http://127.0.0.1:8080", TokenRef: "bad..ref", Secrets: staticSecrets(t, map[string]string{"nib": "token"})}); err == nil {
		t.Error("NewClient accepted invalid token_ref")
	}
	if _, err := nibprovider.NewClient(nibprovider.ClientConfig{BaseURL: "http://127.0.0.1:8080", TokenRef: "nib"}); err == nil {
		t.Error("NewClient accepted token_ref without a secret resolver")
	}

	fake := newFakeNibServer(t)
	fake.setStatus("/api/v1/events", http.StatusUnauthorized)
	deps := testDeps(t, map[string]string{"nib": canarySecret}, fake.server.Client())
	poll, err := nibprovider.NewProvider().NewPoller(spi.CollectorSpec{
		ID:         "watch-redaction",
		Provider:   "nib",
		SignalType: nibprovider.SignalTaskEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryEvent,
		ConfigJSON: encode(t, map[string]any{"base_url": fake.server.URL, "token_ref": "nib"}),
	}, deps)
	if err != nil {
		t.Fatalf("construct redaction poller: %v", err)
	}
	_, pollErr := poll(context.Background(), "")
	if pollErr == nil {
		t.Fatal("401 poll returned nil error")
	}
	if strings.Contains(pollErr.Error(), canarySecret) {
		t.Fatalf("poll error leaked canary secret: %s", pollErr.Error())
	}
	if fake.lastAuth != "Bearer "+canarySecret {
		t.Fatalf("fake nib saw Authorization = %q, want injected bearer", fake.lastAuth)
	}

	closed := newFakeNibServer(t)
	closed.server.Close()
	closedDeps := testDeps(t, map[string]string{"nib": canarySecret}, nil)
	closedPoll, err := nibprovider.NewProvider().NewPoller(spi.CollectorSpec{
		ID:         "watch-closed",
		Provider:   "nib",
		SignalType: nibprovider.SignalWorkerEvent,
		Execution:  spi.ExecutionPureNetworkIO,
		Guarantee:  spi.DeliveryStateSnapshot,
		ConfigJSON: encode(t, map[string]any{"base_url": closed.server.URL, "token_ref": "nib"}),
	}, closedDeps)
	if err != nil {
		t.Fatalf("construct closed poller: %v", err)
	}
	_, transportErr := closedPoll(context.Background(), "")
	if transportErr == nil {
		t.Fatal("closed server poll returned nil error")
	}
	if strings.Contains(transportErr.Error(), canarySecret) {
		t.Fatalf("transport error leaked canary secret: %s", transportErr.Error())
	}
	if !strings.Contains(transportErr.Error(), "request failed") {
		t.Fatalf("transport error = %q, want sanitized failure", transportErr.Error())
	}
}

func testRunTaskHCLConfig(t *testing.T) {
	t.Parallel()
	parsed, err := nibprovider.ParseRunTaskConfig(encode(t, map[string]any{
		"executor":          "nerv",
		"priority":          "7",
		"resources":         "{\n cpu = \"2\"\n memory = \"4Gi\"\n}",
		"inputs":            `{ branch = "main", issue = "65" }`,
		"secret_refs":       "[nib, github]",
		"payload":           `{"x":1}`,
		"parent_diag_depth": "0",
		"max_diag_depth":    "2",
	}))
	if err != nil {
		t.Fatalf("parse HCL-style run task config: %v", err)
	}
	if parsed.Executor != "nerv" || parsed.Priority != 7 || parsed.RecoveryPolicy != "manual" {
		t.Fatalf("unexpected scalar config: %+v", parsed)
	}
	if parsed.Resources["cpu"] != "2" || parsed.Resources["memory"] != "4Gi" {
		t.Fatalf("resources = %#v, want cpu=2 memory=4Gi", parsed.Resources)
	}
	if parsed.Inputs["branch"] != "main" || parsed.Inputs["issue"] != "65" {
		t.Fatalf("inputs = %#v, want branch=main issue=65", parsed.Inputs)
	}
	if len(parsed.SecretRefs) != 2 || parsed.SecretRefs[0] != "nib" || parsed.SecretRefs[1] != "github" {
		t.Fatalf("secret_refs = %#v, want [nib github]", parsed.SecretRefs)
	}
	if parsed.ParentDiagDepth != 0 || parsed.MaxDiagDepth != 2 {
		t.Fatalf("diag depths = (%d, %d), want (0, 2)", parsed.ParentDiagDepth, parsed.MaxDiagDepth)
	}
}
