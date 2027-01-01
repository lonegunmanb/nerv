package erya_test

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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/erya"
	"github.com/zclconf/go-cty/cty"
)

const (
	contextLinksPath  = "/api/v1/events/context-links"
	observationsPath  = "/api/v1/observations"
	actionObservation = "erya_record_observation"
	signalContextLink = "erya_context_linked"
	canaryToken       = "erya-canary-secret-token"
)

func TestEryaProvider_Adversarial(t *testing.T) {
	// Probe 1: cursor pagination/backoff and positive/retraction observation writes with reconciliation.
	// Probe 2: transport security, trailing-slash normalization, and zero token leakage.
	t.Parallel()
	t.Run("poll_cursor_pagination", testPollCursorPagination)
	t.Run("poll_signal_name_override", testPollSignalNameOverride)
	t.Run("poll_exposes_entity_key_and_relation", testPollExposesEntityKeyAndRelation)
	t.Run("poll_retry_and_errors", testPollRetryAndErrors)
	t.Run("poll_malformed_events", testPollMalformedEvents)
	t.Run("record_observation_writes", testRecordObservationWrites)
	t.Run("record_observation_validation", testRecordObservationValidation)
	t.Run("reconcile_statuses", testReconcileStatuses)
	t.Run("transport_security", testTransportSecurity)
	t.Run("trailing_slash_and_token_redaction", testTrailingSlashAndTokenRedaction)
	t.Run("secrets_resolved_per_request", testSecretsResolvedPerRequest)
	t.Run("schemas_and_registry", testSchemasAndRegistry)
	t.Run("forbidden_imports", testForbiddenImports)
}

type injectingTransport struct {
	base http.RoundTripper
}

func (t injectingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	cloned := r.Clone(r.Context())
	cloned.Header.Set("X-Erya-Test-Client", "injected")
	return t.base.RoundTrip(cloned)
}

func testHTTPClient(server *httptest.Server) *http.Client {
	client := *server.Client()
	client.Transport = injectingTransport{base: client.Transport}
	return &client
}

func fixedClock() time.Time {
	return time.Date(2026, 7, 20, 8, 0, 0, 0, time.UTC)
}

func jsonConfig(t *testing.T, baseURL, tokenRef string) []byte {
	t.Helper()
	cfg := map[string]string{"base_url": baseURL}
	if tokenRef != "" {
		cfg["token_ref"] = tokenRef
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func actionRequest(t *testing.T, opID string, payload any) plugin.ActionRequest {
	t.Helper()
	return plugin.ActionRequest{
		Causal: plugin.CausalEnvelope{
			ResourceKey: "story-1",
			EventID:     "evt-1",
			OperationID: opID,
		},
		Provider:    "erya",
		ActionType:  actionObservation,
		Idempotency: spi.IdempotencyIdempotent,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: mustJSON(t, payload),
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func echoRequestCheck(t *testing.T, r *http.Request, step string) {
	t.Helper()
	if r.Header.Get("X-Erya-Test-Client") != "injected" {
		t.Errorf("%s: provider bypassed the injected HTTP client", step)
	}
}

func testPollCursorPagination(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var cursors []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		echoRequestCheck(t, r, "poll")
		if r.Method != http.MethodGet || r.URL.Path != contextLinksPath {
			t.Errorf("request = %s %s, want GET %s", r.Method, r.URL.Path, contextLinksPath)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cursor := r.URL.Query().Get("cursor")
		mu.Lock()
		cursors = append(cursors, cursor)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch cursor {
		case "":
			_, _ = io.WriteString(w, `{"events":[
				{"event_id":"ev-1","entity_key":"entity-a","relation":"linked_to","occurred_at":"2026-07-20T07:55:00Z","payload":{"kind":"entity","score":0.9}},
				{"event_id":"ev-2","entity_key":"entity-b","relation":"mentions","occurred_at":"2026-07-20T07:56:00.500Z","payload":null}
			],"next_cursor":"cursor-2"}`)
		case "cursor-2":
			_, _ = io.WriteString(w, `{"events":[
				{"event_id":"ev-3","entity_key":"entity-c","relation":"refutes","occurred_at":"2026-07-20T07:57:00Z"}
			],"next_cursor":""}`)
		default:
			t.Errorf("unexpected cursor %q", cursor)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)

	provider := erya.NewProvider()
	poll, err := provider.NewPoller(plugin.CollectorSpec{
		ID:         "",
		Provider:   "erya",
		SignalType: signalContextLink,
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}

	first, err := poll(context.Background(), "")
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if first.NextCursor != "cursor-2" {
		t.Fatalf("first NextCursor = %q, want cursor-2", first.NextCursor)
	}
	if len(first.Events) != 2 {
		t.Fatalf("first poll events = %d, want 2", len(first.Events))
	}
	ev := first.Events[0]
	if ev.EventID != "ev-1" || ev.SignalType != signalContextLink || ev.SignalName != signalContextLink ||
		ev.ResourceKey != "entity-a" || !slices.Equal(ev.RootEventIDs, []string{"ev-1"}) {
		t.Fatalf("first event = %+v", ev)
	}
	if ev.OccurredAt == nil || !ev.OccurredAt.Equal(time.Date(2026, 7, 20, 7, 55, 0, 0, time.UTC)) {
		t.Fatalf("event OccurredAt = %v", ev.OccurredAt)
	}
	if !ev.ObservedAt.Equal(fixedClock()) {
		t.Fatalf("event ObservedAt = %v, want %v", ev.ObservedAt, fixedClock())
	}
	if string(ev.Payload) != `{"entity_key":"entity-a","kind":"entity","relation":"linked_to","score":0.9}` {
		t.Fatalf("event payload = %s", ev.Payload)
	}
	if err := ev.Validate(); err != nil {
		t.Fatalf("event Validate: %v", err)
	}
	if second := first.Events[1]; string(second.Payload) != `{"entity_key":"entity-b","relation":"mentions"}` {
		t.Fatalf("null payload = %s", second.Payload)
	}
	if second := first.Events[1]; second.OccurredAt == nil || second.OccurredAt.Nanosecond() != 500000000 {
		t.Fatalf("fractional occurred_at lost: %v", second.OccurredAt)
	}

	next, err := poll(context.Background(), first.NextCursor)
	if err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if next.NextCursor != "cursor-2" {
		t.Fatalf("empty next_cursor did not preserve input cursor: %q", next.NextCursor)
	}
	if len(next.Events) != 1 || next.Events[0].EventID != "ev-3" {
		t.Fatalf("second poll events = %+v", next.Events)
	}
	if string(next.Events[0].Payload) != `{"entity_key":"entity-c","relation":"refutes"}` {
		t.Fatalf("missing payload = %s", next.Events[0].Payload)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(cursors, []string{"", "cursor-2"}) {
		t.Fatalf("cursors = %v, want [\"\" \"cursor-2\"]", cursors)
	}
}

func testPollSignalNameOverride(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"events":[{"event_id":"ev-9","entity_key":"entity-z","payload":{}}],"next_cursor":"n1"}`)
	}))
	t.Cleanup(server.Close)
	poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		ID:         "collector-42",
		Provider:   "erya",
		SignalType: signalContextLink,
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{HTTPClient: testHTTPClient(server), Now: fixedClock})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	result, err := poll(context.Background(), "")
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(result.Events) != 1 || result.Events[0].SignalName != "collector-42" {
		t.Fatalf("signal name override lost: %+v", result.Events)
	}
}

func testPollExposesEntityKeyAndRelation(t *testing.T) {
	t.Parallel()
	const (
		eventID  = "ev-euv"
		entity   = "euv"
		relation = "breakthrough"
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != contextLinksPath {
			t.Errorf("request = %s %s, want GET %s", r.Method, r.URL.Path, contextLinksPath)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, `{"events":[{"event_id":"ev-euv","entity_key":"euv","relation":"breakthrough","occurred_at":"2026-07-20T07:55:00Z","payload":{}}],"next_cursor":"next"}`)
	}))
	t.Cleanup(server.Close)

	poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		ID:         "context-links",
		Provider:   "erya",
		SignalType: signalContextLink,
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{HTTPClient: testHTTPClient(server), Now: fixedClock})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	result, err := poll(context.Background(), "")
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(result.Events) != 1 {
		t.Fatalf("events = %d, want 1", len(result.Events))
	}
	ev := result.Events[0]
	if ev.EventID != eventID || ev.ResourceKey != entity {
		t.Fatalf("event envelope = %+v", ev)
	}

	var emitted map[string]any
	if err := json.Unmarshal(ev.Payload, &emitted); err != nil {
		t.Fatalf("decode emitted payload: %v (payload=%s)", err, ev.Payload)
	}
	if emitted["entity_key"] != entity || emitted["relation"] != relation {
		t.Fatalf("emitted payload = %s, want entity_key=%q relation=%q", ev.Payload, entity, relation)
	}

	eventMap := runtimeEventMap(ev)
	if eventMap["entity_key"] != entity || eventMap["relation"] != relation {
		t.Fatalf("runtime event map = %#v, want entity_key=%q relation=%q", eventMap, entity, relation)
	}
	if eventMap["event_id"] != eventID || eventMap["resource_key"] != entity {
		t.Fatalf("runtime event map lost envelope fields: %#v", eventMap)
	}
}

func runtimeEventMap(ev plugin.EventEnvelope) map[string]any {
	eventMap := map[string]any{}
	if len(ev.Payload) > 0 {
		_ = json.Unmarshal(ev.Payload, &eventMap)
		if eventMap == nil {
			eventMap = map[string]any{}
		}
	}
	eventMap["event_id"] = ev.EventID
	eventMap["signal_type"] = ev.SignalType
	eventMap["signal_name"] = ev.SignalName
	eventMap["resource_key"] = ev.ResourceKey
	if !ev.ObservedAt.IsZero() {
		eventMap["observed_at"] = ev.ObservedAt.UTC().Format(time.RFC3339Nano)
	}
	if ev.OccurredAt != nil {
		eventMap["occurred_at"] = ev.OccurredAt.UTC().Format(time.RFC3339Nano)
	}
	return eventMap
}

func testPollRetryAndErrors(t *testing.T) {
	t.Parallel()
	var mode atomic.Int32
	var hits atomic.Int32
	var seenCursor atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		seenCursor.Store(r.URL.Query().Get("cursor"))
		switch mode.Load() {
		case 0:
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"slow down"}`)
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
		case 2:
			_, _ = io.WriteString(w, `{not-json`)
		default:
			_, _ = io.WriteString(w, `{"events":[]}`)
		}
	}))
	t.Cleanup(server.Close)
	poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		ID:         "collector-1",
		Provider:   "erya",
		SignalType: signalContextLink,
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{HTTPClient: testHTTPClient(server), Now: fixedClock})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}

	mode.Store(0)
	rateLimited, err := poll(context.Background(), "cursor-abc")
	if err == nil {
		t.Fatal("429 poll returned nil error")
	}
	if rateLimited.RetryAfter != 7*time.Second {
		t.Fatalf("RetryAfter = %s, want 7s", rateLimited.RetryAfter)
	}
	if rateLimited.NextCursor != "" || len(rateLimited.Events) != 0 {
		t.Fatalf("429 poll advanced cursor or events: %+v", rateLimited)
	}
	if got := seenCursor.Load(); got != "cursor-abc" {
		t.Fatalf("server saw cursor %v, want cursor-abc", got)
	}

	mode.Store(1)
	zero, err := poll(context.Background(), "cursor-abc")
	if err == nil {
		t.Fatal("500 poll returned nil error")
	}
	if zero.NextCursor != "" || len(zero.Events) != 0 || zero.RetryAfter != 0 {
		t.Fatalf("500 poll result = %+v, want zero", zero)
	}

	mode.Store(2)
	if _, err := poll(context.Background(), "cursor-abc"); err == nil {
		t.Fatal("malformed JSON poll returned nil error")
	}

	// A canceled context must fail before issuing an HTTP request.
	before := hits.Load()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := poll(canceled, "cursor-abc"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled poll error = %v, want context.Canceled", err)
	}
	if hits.Load() != before {
		t.Fatalf("canceled poll issued %d HTTP request(s)", hits.Load()-before)
	}
}

func testPollMalformedEvents(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
	}{
		{name: "missing_event_id", body: `{"events":[{"entity_key":"e","payload":{}}]}`},
		{name: "missing_entity_key", body: `{"events":[{"event_id":"e1","payload":{}}]}`},
		{name: "invalid_occurred_at", body: `{"events":[{"event_id":"e1","entity_key":"e","occurred_at":"yesterday","payload":{}}]}`},
		{name: "oversized_payload", body: `{"events":[{"event_id":"e1","entity_key":"e","payload":{"big":"` + strings.Repeat("x", 4200) + `"}}]}`},
		{name: "merged_payload_exceeds_limit", body: `{"events":[{"event_id":"e1","entity_key":"euv","relation":"breakthrough","payload":{"big":"` + strings.Repeat("x", 4065) + `"}}]}`},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(server.Close)
			poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
				ID:         "collector-1",
				Provider:   "erya",
				SignalType: signalContextLink,
				Execution:  spi.ExecutionPureNetworkIO,
				ConfigJSON: jsonConfig(t, server.URL, ""),
			}, plugin.ProviderDeps{HTTPClient: testHTTPClient(server), Now: fixedClock})
			if err != nil {
				t.Fatalf("NewPoller: %v", err)
			}
			if _, err := poll(context.Background(), "c1"); err == nil {
				t.Fatalf("%s: poll accepted malformed event", tc.name)
			}
		})
	}
}

func testRecordObservationWrites(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	stored := map[string]string{}
	var requests []struct {
		method, path, key, auth string
		body                    map[string]any
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		echoRequestCheck(t, r, "observation")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == observationsPath:
			key := r.Header.Get("Idempotency-Key")
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode observation body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			requests = append(requests, struct {
				method, path, key, auth string
				body                    map[string]any
			}{r.Method, r.URL.Path, key, r.Header.Get("Authorization"), body})
			id, ok := stored[key]
			if !ok {
				id = "obs-" + strconv.Itoa(len(stored)+1)
				stored[key] = id
			}
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"observation_id": id})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, observationsPath+"/by-op/"):
			opID := strings.TrimPrefix(r.URL.Path, observationsPath+"/by-op/")
			mu.Lock()
			id, ok := stored[opID]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"observation_id": id})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"secret.erya_token.ref": canaryToken})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, server.URL, "secret.erya_token.ref"), plugin.ProviderDeps{
		Secrets:    secrets,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	positive := map[string]any{
		"story_key":    "euv-story",
		"evidence_key": "ev-1",
		"polarity":     "positive",
		"summary":      "breakthrough reported",
		"source_url":   "https://news.example/euv",
		"topic":        "china_euv_supply_chain",
		"is_retracted": false,
		"artifact_ref": "artifact://news/1",
	}
	receipt, err := handler.Execute(context.Background(), actionRequest(t, "op-positive", positive))
	if err != nil {
		t.Fatalf("Execute positive: %v", err)
	}
	if receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "obs-1" {
		t.Fatalf("positive receipt = %+v", receipt)
	}
	if receipt.OperationID != "op-positive" || !receipt.ObservedAt.Equal(fixedClock()) {
		t.Fatalf("positive receipt metadata = %+v", receipt)
	}
	reconciled, err := handler.Reconcile(context.Background(), "op-positive", "")
	if err != nil {
		t.Fatalf("Reconcile positive: %v", err)
	}
	if reconciled.Status != spi.ActionStatusSucceeded || reconciled.RemoteRef != "obs-1" {
		t.Fatalf("positive reconcile = %+v", reconciled)
	}

	retraction := map[string]any{
		"story_key":    "euv-story",
		"evidence_key": "ev-2",
		"polarity":     "retraction",
		"summary":      "official retraction",
		"source_url":   "https://gov.example/retract",
		"topic":        "china_euv_supply_chain",
		"is_retracted": true,
		"artifact_ref": "artifact://news/2",
	}
	receipt, err = handler.Execute(context.Background(), actionRequest(t, "op-retraction", retraction))
	if err != nil {
		t.Fatalf("Execute retraction: %v", err)
	}
	if receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "obs-2" {
		t.Fatalf("retraction receipt = %+v", receipt)
	}
	reconciled, err = handler.Reconcile(context.Background(), "op-retraction", "")
	if err != nil {
		t.Fatalf("Reconcile retraction: %v", err)
	}
	if reconciled.Status != spi.ActionStatusSucceeded || reconciled.RemoteRef != "obs-2" {
		t.Fatalf("retraction reconcile = %+v", reconciled)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 2 {
		t.Fatalf("observation requests = %d, want 2", len(requests))
	}
	for i, req := range requests {
		if req.key == "" {
			t.Errorf("request %d missing Idempotency-Key", i)
		}
		if req.auth != "Bearer "+canaryToken {
			t.Errorf("request %d Authorization = %q", i, req.auth)
		}
	}
	if requests[0].key != "op-positive" || requests[1].key != "op-retraction" {
		t.Fatalf("idempotency keys = %q, %q", requests[0].key, requests[1].key)
	}
	if requests[0].body["polarity"] != "positive" || requests[0].body["is_retracted"] != false {
		t.Fatalf("positive body = %v", requests[0].body)
	}
	if requests[1].body["polarity"] != "retraction" || requests[1].body["is_retracted"] != true {
		t.Fatalf("retraction body = %v", requests[1].body)
	}
	if requests[1].body["evidence_key"] != "ev-2" || requests[1].body["topic"] != "china_euv_supply_chain" {
		t.Fatalf("retraction passthrough body = %v", requests[1].body)
	}
}

func testRecordObservationValidation(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"observation_id":"obs-should-not-happen"}`)
	}))
	t.Cleanup(server.Close)
	handler, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	for _, polarity := range []string{"bogus", "", "Positive"} {
		receipt, err := handler.Execute(context.Background(), actionRequest(t, "op-bad-"+polarity, map[string]any{"polarity": polarity}))
		if err != nil {
			t.Fatalf("invalid polarity %q returned error: %v", polarity, err)
		}
		if receipt.Status != spi.ActionStatusFailed {
			t.Fatalf("invalid polarity %q receipt = %+v, want failed", polarity, receipt)
		}
		if receipt.OperationID == "" || receipt.ObservedAt.IsZero() {
			t.Fatalf("invalid polarity %q receipt missing metadata: %+v", polarity, receipt)
		}
	}

	malformed := actionRequest(t, "op-malformed", map[string]any{"polarity": "positive"})
	malformed.PayloadJSON = []byte("{not-json")
	receipt, _ := handler.Execute(context.Background(), malformed)
	if receipt.Status != spi.ActionStatusFailed {
		t.Fatalf("malformed payload receipt = %+v, want failed", receipt)
	}

	complexReq := actionRequest(t, "op-offload", map[string]any{"polarity": "positive"})
	complexReq.Execution = spi.ExecutionComplexOffload
	receipt, err = handler.Execute(context.Background(), complexReq)
	if !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload error = %v, want ErrNibRequired", err)
	}
	if receipt.Status != spi.ActionStatusUnknown || receipt.OperationID != "op-offload" || receipt.ObservedAt.IsZero() {
		t.Fatalf("complex offload receipt = %+v", receipt)
	}

	if hits.Load() != 0 {
		t.Fatalf("validation/offload path issued %d HTTP request(s)", hits.Load())
	}

	if _, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		SignalType: signalContextLink,
		Execution:  spi.ExecutionComplexOffload,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{HTTPClient: testHTTPClient(server)}); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload poller error = %v, want ErrNibRequired", err)
	}
	if _, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		SignalType: "erya_unknown",
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL, ""),
	}, plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "unsupported signal type") {
		t.Fatalf("unknown signal error = %v", err)
	}
	if _, err := erya.NewProvider().NewActionHandler("erya_unknown", jsonConfig(t, server.URL, ""), plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "unsupported action type") {
		t.Fatalf("unknown action error = %v", err)
	}
}

func testReconcileStatuses(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	var escapedPath atomic.Value
	status := atomic.Int32{}
	body := atomic.Value{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		escapedPath.Store(r.URL.EscapedPath())
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	t.Cleanup(server.Close)
	handler, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	receipt, err := handler.Reconcile(context.Background(), "   ", "")
	if err != nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("blank reconcile = (%+v, %v), want unknown", receipt, err)
	}
	if hits.Load() != 0 {
		t.Fatalf("blank reconcile issued %d HTTP request(s)", hits.Load())
	}

	status.Store(http.StatusOK)
	body.Store(`{"observation_id":"obs-99"}`)
	receipt, err = handler.Reconcile(context.Background(), "op/find me", "")
	if err != nil || receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "obs-99" {
		t.Fatalf("200 reconcile = (%+v, %v)", receipt, err)
	}
	if got := escapedPath.Load(); got != "/api/v1/observations/by-op/op%2Ffind%20me" {
		t.Fatalf("reconcile path = %v, want escaped operation ID", got)
	}

	status.Store(http.StatusNotFound)
	body.Store(`{}`)
	receipt, err = handler.Reconcile(context.Background(), "op-missing", "")
	if err != nil || receipt.Status != spi.ActionStatusFailed {
		t.Fatalf("404 reconcile = (%+v, %v), want failed", receipt, err)
	}

	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		status.Store(int32(code))
		body.Store(`{}`)
		receipt, err = handler.Reconcile(context.Background(), "op-denied", "")
		if err != nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("%d reconcile = (%+v, %v), want unknown", code, receipt, err)
		}
	}

	for _, code := range []int{http.StatusTooManyRequests, http.StatusBadGateway} {
		status.Store(int32(code))
		body.Store(`{}`)
		receipt, err = handler.Reconcile(context.Background(), "op-transient", "")
		if err == nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("%d reconcile = (%+v, %v), want unknown with error", code, receipt, err)
		}
	}
}

func testTransportSecurity(t *testing.T) {
	t.Parallel()
	bad := []string{
		"",
		"http://api.example.com",
		"http://10.0.0.5:8080",
		"http://user:pass@127.0.0.1:8080",
		"https://user:pass@api.example.com",
		"ftp://127.0.0.1:8080",
		"http://127.0.0.1:8080?x=1",
		"http://127.0.0.1:8080#frag",
		"http://",
	}
	for _, base := range bad {
		if _, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, base, ""), plugin.ProviderDeps{}); err == nil {
			t.Errorf("NewActionHandler accepted insecure base_url %q", base)
		}
		spec := plugin.CollectorSpec{
			ID:         "collector-1",
			Provider:   "erya",
			SignalType: signalContextLink,
			Execution:  spi.ExecutionPureNetworkIO,
			ConfigJSON: jsonConfig(t, base, ""),
		}
		if _, err := erya.NewProvider().NewPoller(spec, plugin.ProviderDeps{}); err == nil {
			t.Errorf("NewPoller accepted insecure base_url %q", base)
		}
	}

	good := []string{
		"http://localhost:8080",
		"http://127.0.0.1:8080",
		"http://[::1]:8080",
		"https://api.example.com",
	}
	for _, base := range good {
		if _, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, base, ""), plugin.ProviderDeps{}); err != nil {
			t.Errorf("NewActionHandler rejected safe base_url %q: %v", base, err)
		}
	}

	if _, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, "http://127.0.0.1:8080", "bad..ref"), plugin.ProviderDeps{}); err == nil {
		t.Error("invalid token_ref accepted")
	}
	if _, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, "http://127.0.0.1:8080", "secret.erya_token.ref"), plugin.ProviderDeps{}); err == nil {
		t.Error("token_ref accepted without secret resolver")
	}
	if _, err := erya.NewProvider().NewActionHandler(actionObservation, []byte("{not-json"), plugin.ProviderDeps{}); err == nil {
		t.Error("malformed config JSON accepted")
	}
}

func testTrailingSlashAndTokenRedaction(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var seenPaths []string
	status := http.StatusOK
	responseBody := `{"observation_id":"obs-1"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenPaths = append(seenPaths, r.RequestURI)
		code := status
		body := responseBody
		mu.Unlock()
		echoRequestCheck(t, r, "trailing-slash")
		if r.Header.Get("Authorization") != "Bearer "+canaryToken {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"secret.erya_token.ref": canaryToken})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, server.URL+"/", "secret.erya_token.ref"), plugin.ProviderDeps{
		Secrets:    secrets,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	if _, err := handler.Execute(context.Background(), actionRequest(t, "op-1", map[string]any{"polarity": "positive"})); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	mu.Lock()
	if len(seenPaths) != 1 || seenPaths[0] != observationsPath {
		t.Fatalf("trailing slash produced path %v, want %q", seenPaths, observationsPath)
	}
	mu.Unlock()

	// 500 response body containing the bearer token must never leak into ErrorMessage or error text.
	mu.Lock()
	status = http.StatusInternalServerError
	responseBody = `{"error":"upstream rejected token ` + canaryToken + `"}`
	mu.Unlock()
	receipt, err := handler.Execute(context.Background(), actionRequest(t, "op-2", map[string]any{"polarity": "positive"}))
	if err == nil {
		t.Fatal("500 response returned nil error")
	}
	if receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("500 receipt = %+v, want unknown", receipt)
	}
	if strings.Contains(receipt.ErrorMessage, canaryToken) || strings.Contains(err.Error(), canaryToken) {
		t.Fatalf("token leaked: message=%q err=%q", receipt.ErrorMessage, err.Error())
	}
	if receipt.ErrorMessage == "" || !receipt.ObservedAt.Equal(fixedClock()) {
		t.Fatalf("500 receipt metadata = %+v", receipt)
	}

	// 429 response must return unknown with error and no token leakage.
	mu.Lock()
	status = http.StatusTooManyRequests
	responseBody = `{"error":"Bearer ` + canaryToken + `"}`
	mu.Unlock()
	receipt, err = handler.Execute(context.Background(), actionRequest(t, "op-3", map[string]any{"polarity": "positive"}))
	if err == nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("429 receipt = (%+v, %v), want unknown with error", receipt, err)
	}
	if strings.Contains(receipt.ErrorMessage, canaryToken) || strings.Contains(err.Error(), canaryToken) {
		t.Fatalf("429 token leaked: message=%q err=%q", receipt.ErrorMessage, err.Error())
	}

	// 400/401/403 map to failed with nil error.
	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden} {
		mu.Lock()
		status = code
		responseBody = `{"error":"token ` + canaryToken + `"}`
		mu.Unlock()
		receipt, err = handler.Execute(context.Background(), actionRequest(t, "op-fail", map[string]any{"polarity": "positive"}))
		if err != nil || receipt.Status != spi.ActionStatusFailed {
			t.Fatalf("%d receipt = (%+v, %v), want failed with nil error", code, receipt, err)
		}
		if strings.Contains(receipt.ErrorMessage, canaryToken) {
			t.Fatalf("%d token leaked in ErrorMessage", code)
		}
	}

	// Trailing slash on the poller must also yield a single slash path.
	poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		ID:         "collector-1",
		Provider:   "erya",
		SignalType: signalContextLink,
		Execution:  spi.ExecutionPureNetworkIO,
		ConfigJSON: jsonConfig(t, server.URL+"/", "secret.erya_token.ref"),
	}, plugin.ProviderDeps{
		Secrets:    secrets,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	mu.Lock()
	status = http.StatusOK
	responseBody = `{"events":[],"next_cursor":""}`
	seenPaths = seenPaths[:0]
	mu.Unlock()
	if _, err := poll(context.Background(), ""); err != nil {
		t.Fatalf("poll: %v", err)
	}
	mu.Lock()
	finalPaths := slices.Clone(seenPaths)
	mu.Unlock()
	if len(finalPaths) != 1 || !strings.HasPrefix(finalPaths[0], contextLinksPath+"?cursor=") {
		t.Fatalf("poll URI = %v, want %s?cursor=", finalPaths, contextLinksPath)
	}
}

type rotatingResolver struct {
	mu   sync.Mutex
	next int
}

func (r *rotatingResolver) Resolve(_ context.Context, _ string) (plugin.SecretValue, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	return plugin.NewSecretValue("rotating-token-" + strconv.Itoa(r.next)), nil
}

func testSecretsResolvedPerRequest(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var auths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"observation_id":"obs-x"}`)
	}))
	t.Cleanup(server.Close)
	resolver := &rotatingResolver{}
	handler, err := erya.NewProvider().NewActionHandler(actionObservation, jsonConfig(t, server.URL, "secret.rotating"), plugin.ProviderDeps{
		Secrets:    resolver,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := handler.Execute(context.Background(), actionRequest(t, "op-"+strconv.Itoa(i), map[string]any{"polarity": "positive"})); err != nil {
			t.Fatalf("Execute %d: %v", i, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"Bearer rotating-token-1", "Bearer rotating-token-2"}
	if !slices.Equal(auths, want) {
		t.Fatalf("Authorization headers = %v, want %v", auths, want)
	}
}

func testSchemasAndRegistry(t *testing.T) {
	t.Parallel()
	provider := erya.NewProvider()
	if provider.Name() != "erya" {
		t.Fatalf("Name = %q", provider.Name())
	}
	schemas := provider.Schemas()
	if len(schemas) != 2 {
		t.Fatalf("Schemas = %d, want 2", len(schemas))
	}
	byType := map[string]plugin.BlockSchema{}
	for _, schema := range schemas {
		if err := schema.Validate(); err != nil {
			t.Fatalf("schema %q invalid: %v", schema.TypeName, err)
		}
		if schema.Provider != "erya" || schema.Execution != spi.ExecutionPureNetworkIO {
			t.Fatalf("schema %q metadata = %+v", schema.TypeName, schema)
		}
		byType[schema.TypeName] = schema
	}
	signalSchema, ok := byType[signalContextLink]
	if !ok || signalSchema.Kind != plugin.KindSignal {
		t.Fatalf("missing signal schema: %+v", signalSchema)
	}
	if !signalSchema.Attributes["token_ref"].SecretRef || signalSchema.Attributes["token_ref"].Type != ctyString() {
		t.Fatalf("token_ref attribute = %+v", signalSchema.Attributes["token_ref"])
	}
	for _, out := range []string{"event_id", "entity_key", "relation", "occurred_at"} {
		if _, ok := signalSchema.Outputs[out]; !ok {
			t.Fatalf("signal schema missing output %q", out)
		}
	}
	reflexSchema, ok := byType[actionObservation]
	if !ok || reflexSchema.Kind != plugin.KindReflex || reflexSchema.Idempotency != spi.IdempotencyIdempotent {
		t.Fatalf("missing reflex schema: %+v", reflexSchema)
	}
	for _, attr := range []string{"base_url", "token_ref", "story_key", "evidence_key", "polarity", "summary", "source_url", "topic", "is_retracted", "artifact_ref"} {
		if _, ok := reflexSchema.Attributes[attr]; !ok {
			t.Fatalf("reflex schema missing attribute %q", attr)
		}
	}
	if !reflexSchema.Attributes["token_ref"].SecretRef {
		t.Fatal("reflex token_ref not marked SecretRef")
	}
	if _, ok := reflexSchema.Outputs["observation_id"]; !ok {
		t.Fatal("reflex schema missing observation_id output")
	}

	registry := plugin.NewRegistry()
	if err := registry.Register(provider); err != nil {
		t.Fatalf("Register: %v", err)
	}
	schemaReg := lang.NewSchemaRegistry()
	if err := registry.RegisterSchemas(schemaReg); err != nil {
		t.Fatalf("RegisterSchemas: %v", err)
	}
	if _, ok := schemaReg.Lookup(plugin.KindSignal, signalContextLink); !ok {
		t.Fatal("signal schema not installed")
	}
	if _, ok := schemaReg.Lookup(plugin.KindReflex, actionObservation); !ok {
		t.Fatal("reflex schema not installed")
	}
	// Exercise the exported Config type.
	cfg := erya.Config{BaseURL: "https://api.example.com", TokenRef: "secret.token"}
	if cfg.BaseURL == "" {
		t.Fatal("unreachable")
	}
}

func ctyString() cty.Type {
	return cty.String
}

func testForbiddenImports(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"github.com/lonegunmanb/nib",
		"github.com/lonegunmanb/sofa/nib",
		"modernc.org/sqlite",
		"database/sql",
		"os/exec",
		"internal/runtime/engine",
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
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
	if checked < 2 {
		t.Fatalf("checked %d non-test Go files, want at least provider.go and client.go", checked)
	}
}
