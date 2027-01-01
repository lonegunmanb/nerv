package r42_test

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
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/erya"
	"github.com/lonegunmanb/nerv/providers/r42"
	"github.com/zclconf/go-cty/cty"
)

const (
	researchesPath = "/api/v1/researches"
	actionResearch = "r42_new_research"
	canarySecret   = "r42-canary-secret-token"
)

func TestEryaAndR42Providers_Adversarial(t *testing.T) {
	// Probe 3: r42 submission, 409/412 conflicts, disconnect, and read-only reconcile status mapping.
	// Probe 4: conflict-free registration of erya + r42 and unsupported entrypoint validation.
	// Probe 5: zero nib/SQLite/os-exec imports across both provider packages.
	t.Parallel()
	t.Run("probe3_submit_and_passthrough", testSubmitAndPassthrough)
	t.Run("probe3_execute_statuses", testExecuteStatuses)
	t.Run("probe3_disconnect_then_reconcile", testDisconnectThenReconcile)
	t.Run("probe3_reconcile_status_matrix", testReconcileStatusMatrix)
	t.Run("probe3_reconcile_targets_and_readonly", testReconcileTargetsAndReadOnly)
	t.Run("probe4_registry_and_entrypoints", testRegistryAndEntrypoints)
	t.Run("probe4_compile_provider_rules", testCompileProviderRules)
	t.Run("probe4_section54_expressions_resolve", testSection54ExpressionsResolve)
	t.Run("probe5_forbidden_imports", testForbiddenImports)
	t.Run("security_and_redaction", testSecurityAndRedaction)
}

func fixedClock() time.Time {
	return time.Date(2026, 7, 20, 9, 0, 0, 0, time.UTC)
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

func researchRequest(t *testing.T, opID string, payload any) plugin.ActionRequest {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return plugin.ActionRequest{
		Causal: plugin.CausalEnvelope{
			ResourceKey: "euv-story",
			EventID:     "evt-1",
			OperationID: opID,
		},
		Provider:    "r42",
		ActionType:  actionResearch,
		Idempotency: spi.IdempotencyReconcilable,
		Execution:   spi.ExecutionPureNetworkIO,
		PayloadJSON: body,
	}
}

type injectingTransport struct {
	base http.RoundTripper
}

func (t injectingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	cloned := r.Clone(r.Context())
	cloned.Header.Set("X-R42-Test-Client", "injected")
	return t.base.RoundTrip(cloned)
}

func testHTTPClient(server *httptest.Server) *http.Client {
	client := *server.Client()
	client.Transport = injectingTransport{base: client.Transport}
	return &client
}

func checkInjected(t *testing.T, r *http.Request) {
	t.Helper()
	if r.Header.Get("X-R42-Test-Client") != "injected" {
		t.Errorf("provider bypassed the injected HTTP client")
	}
}

func testSubmitAndPassthrough(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var got map[string]any
	var gotKey, gotAuth, gotMethod, gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkInjected(t, r)
		mu.Lock()
		gotKey = r.Header.Get("Idempotency-Key")
		gotAuth = r.Header.Get("Authorization")
		gotMethod = r.Method
		gotPath = r.URL.Path
		mu.Unlock()
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode research body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"research_id":"res-1","status":"queued"}`)
	}))
	t.Cleanup(server.Close)

	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"secret.r42_token.ref": canarySecret})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL, "secret.r42_token.ref"), plugin.ProviderDeps{
		Secrets:    secrets,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	payload := map[string]any{
		"topic_key":     "euv-story",
		"workflow_plan": "s3://machine-plans/r42/euv.r42plan",
		"brief":         "investigate EUV optics gap",
		"inputs": map[string]any{
			"seed_news_text":     "breakthrough report",
			"research_questions": []string{"how far behind?", "market impact?"},
		},
		"evidence_lineage": []map[string]any{
			{"evidence_key": "ev-1", "weight": 0.9},
		},
	}
	receipt, err := handler.Execute(context.Background(), researchRequest(t, "op-research-1", payload))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "res-1" {
		t.Fatalf("receipt = %+v", receipt)
	}
	if receipt.OperationID != "op-research-1" || !receipt.ObservedAt.Equal(fixedClock()) {
		t.Fatalf("receipt metadata = %+v", receipt)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotMethod != http.MethodPost || gotPath != researchesPath {
		t.Fatalf("request = %s %s, want POST %s", gotMethod, gotPath, researchesPath)
	}
	if gotKey != "op-research-1" || gotAuth != "Bearer "+canarySecret {
		t.Fatalf("headers = key:%q auth:%q", gotKey, gotAuth)
	}
	if got["topic_key"] != "euv-story" || got["workflow_plan"] != "s3://machine-plans/r42/euv.r42plan" ||
		got["brief"] != "investigate EUV optics gap" {
		t.Fatalf("scalar passthrough = %v", got)
	}
	inputs, ok := got["inputs"].(map[string]any)
	if !ok || inputs["seed_news_text"] != "breakthrough report" {
		t.Fatalf("inputs passthrough = %v", got["inputs"])
	}
	questions, ok := inputs["research_questions"].([]any)
	if !ok || len(questions) != 2 || questions[0] != "how far behind?" {
		t.Fatalf("inputs.research_questions = %v", inputs["research_questions"])
	}
	lineage, ok := got["evidence_lineage"].([]any)
	if !ok || len(lineage) != 1 {
		t.Fatalf("evidence_lineage = %v", got["evidence_lineage"])
	}
}

func testExecuteStatuses(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	var status atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		checkInjected(t, r)
		code := int(status.Load())
		w.WriteHeader(code)
		switch code {
		case http.StatusConflict, http.StatusPreconditionFailed:
			_, _ = io.WriteString(w, `{"error":"already exists"}`)
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests, http.StatusServiceUnavailable:
			_, _ = io.WriteString(w, `{"error":"nope"}`)
		default:
			_, _ = io.WriteString(w, `{"research_id":"res-200"}`)
		}
	}))
	t.Cleanup(server.Close)
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	status.Store(http.StatusOK)
	receipt, err := handler.Execute(context.Background(), researchRequest(t, "op-200", map[string]any{"topic_key": "a"}))
	if err != nil || receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "res-200" {
		t.Fatalf("200 receipt = (%+v, %v)", receipt, err)
	}

	for _, code := range []int{http.StatusConflict, http.StatusPreconditionFailed} {
		status.Store(int32(code))
		receipt, err = handler.Execute(context.Background(), researchRequest(t, "op-conflict", map[string]any{"topic_key": "a"}))
		if err != nil || receipt.Status != spi.ActionStatusConflict {
			t.Fatalf("%d receipt = (%+v, %v), want conflict", code, receipt, err)
		}
		if receipt.OperationID != "op-conflict" || receipt.ObservedAt.IsZero() {
			t.Fatalf("%d receipt metadata = %+v", code, receipt)
		}
	}

	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden} {
		status.Store(int32(code))
		receipt, err = handler.Execute(context.Background(), researchRequest(t, "op-fail", map[string]any{"topic_key": "a"}))
		if err != nil || receipt.Status != spi.ActionStatusFailed {
			t.Fatalf("%d receipt = (%+v, %v), want failed", code, receipt, err)
		}
	}

	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		status.Store(int32(code))
		receipt, err = handler.Execute(context.Background(), researchRequest(t, "op-retry", map[string]any{"topic_key": "a"}))
		if err == nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("%d receipt = (%+v, %v), want unknown with error", code, receipt, err)
		}
		if receipt.OperationID != "op-retry" || receipt.ObservedAt.IsZero() {
			t.Fatalf("%d receipt metadata = %+v", code, receipt)
		}
	}

	// Complex offload must fail closed before any HTTP request.
	before := hits.Load()
	complexReq := researchRequest(t, "op-offload", map[string]any{"topic_key": "a"})
	complexReq.Execution = spi.ExecutionComplexOffload
	receipt, err = handler.Execute(context.Background(), complexReq)
	if !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload error = %v, want ErrNibRequired", err)
	}
	if receipt.Status != spi.ActionStatusUnknown || receipt.OperationID != "op-offload" || receipt.ObservedAt.IsZero() {
		t.Fatalf("complex offload receipt = %+v", receipt)
	}
	if hits.Load() != before {
		t.Fatalf("complex offload issued %d HTTP request(s)", hits.Load()-before)
	}

	malformed := researchRequest(t, "op-malformed", map[string]any{"topic_key": "a"})
	malformed.PayloadJSON = []byte("{bad-json")
	receipt, _ = handler.Execute(context.Background(), malformed)
	if receipt.Status != spi.ActionStatusFailed {
		t.Fatalf("malformed payload receipt = %+v, want failed", receipt)
	}
}

func testDisconnectThenReconcile(t *testing.T) {
	t.Parallel()
	var mode atomic.Int32
	var mu sync.Mutex
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkInjected(t, r)
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		switch mode.Load() {
		case 0:
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("server does not support hijacking")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_ = conn.Close()
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			_, _ = io.WriteString(w, `{"status":"running","research_id":"res-1"}`)
		}
	}))
	t.Cleanup(server.Close)
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	// Abrupt disconnect (EOF) during submission must yield unknown + error.
	mode.Store(0)
	receipt, err := handler.Execute(context.Background(), researchRequest(t, "op-eof", map[string]any{"topic_key": "euv"}))
	if err == nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("EOF execute = (%+v, %v), want unknown with error", receipt, err)
	}
	if receipt.OperationID != "op-eof" || receipt.ObservedAt.IsZero() {
		t.Fatalf("EOF receipt metadata = %+v", receipt)
	}

	// After reconnecting, read-only reconcile discovers the running research.
	mode.Store(2)
	reconciled, err := handler.Reconcile(context.Background(), "op-eof", "")
	if err != nil || reconciled.Status != spi.ActionStatusSucceeded || reconciled.RemoteRef != "res-1" {
		t.Fatalf("reconcile after EOF = (%+v, %v)", reconciled, err)
	}

	// A 503 submission also yields unknown + error, then reconciles via by-op.
	mode.Store(1)
	receipt, err = handler.Execute(context.Background(), researchRequest(t, "op-503", map[string]any{"topic_key": "euv"}))
	if err == nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("503 execute = (%+v, %v), want unknown with error", receipt, err)
	}
	mode.Store(2)
	reconciled, err = handler.Reconcile(context.Background(), "op-503", "")
	if err != nil || reconciled.Status != spi.ActionStatusSucceeded {
		t.Fatalf("reconcile after 503 = (%+v, %v)", reconciled, err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		researchesPath,
		researchesPath + "/by-op/op-eof",
		researchesPath,
		researchesPath + "/by-op/op-503",
	}
	if !slices.Equal(paths, want) {
		t.Fatalf("request paths = %v, want %v", paths, want)
	}
}

func testReconcileStatusMatrix(t *testing.T) {
	t.Parallel()
	var status atomic.Int32
	var body atomic.Value
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		checkInjected(t, r)
		if r.Method != http.MethodGet {
			t.Errorf("reconcile issued %s, want read-only GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	t.Cleanup(server.Close)
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	status.Store(http.StatusOK)
	cases := []struct {
		status string
		want   spi.ActionStatus
	}{
		{status: "queued", want: spi.ActionStatusSucceeded},
		{status: "running", want: spi.ActionStatusSucceeded},
		{status: "succeeded", want: spi.ActionStatusSucceeded},
		{status: "completed", want: spi.ActionStatusSucceeded},
		{status: "pending", want: spi.ActionStatusPending},
		{status: "failed", want: spi.ActionStatusFailed},
		{status: "canceled", want: spi.ActionStatusFailed},
		{status: "cancelled", want: spi.ActionStatusFailed},
		{status: "something_new", want: spi.ActionStatusUnknown},
		{status: "", want: spi.ActionStatusUnknown},
	}
	for _, tc := range cases {
		body.Store(`{"research_id":"res-1","status":"` + tc.status + `"}`)
		receipt, err := handler.Reconcile(context.Background(), "op-matrix", "")
		if err != nil {
			t.Fatalf("status %q returned error: %v", tc.status, err)
		}
		if receipt.Status != tc.want {
			t.Fatalf("status %q -> %q, want %q", tc.status, receipt.Status, tc.want)
		}
		if receipt.OperationID != "op-matrix" || receipt.ObservedAt.IsZero() {
			t.Fatalf("status %q receipt metadata = %+v", tc.status, receipt)
		}
	}

	status.Store(http.StatusNotFound)
	body.Store(`{}`)
	receipt, err := handler.Reconcile(context.Background(), "op-missing", "")
	if err != nil || receipt.Status != spi.ActionStatusFailed {
		t.Fatalf("404 reconcile = (%+v, %v), want failed", receipt, err)
	}

	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		status.Store(int32(code))
		body.Store(`{}`)
		receipt, err = handler.Reconcile(context.Background(), "op-denied", "")
		if err != nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("%d reconcile = (%+v, %v), want unknown with nil error", code, receipt, err)
		}
	}

	for _, code := range []int{http.StatusTooManyRequests, http.StatusInternalServerError} {
		status.Store(int32(code))
		body.Store(`{}`)
		receipt, err = handler.Reconcile(context.Background(), "op-transient", "")
		if err == nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("%d reconcile = (%+v, %v), want unknown with error", code, receipt, err)
		}
	}

	// Both identifiers blank: zero HTTP requests, fail closed unknown.
	before := hits.Load()
	receipt, err = handler.Reconcile(context.Background(), "  ", "  ")
	if err != nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("blank reconcile = (%+v, %v), want unknown", receipt, err)
	}
	if hits.Load() != before {
		t.Fatalf("blank reconcile issued %d HTTP request(s)", hits.Load()-before)
	}
}

func testReconcileTargetsAndReadOnly(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var escapedPaths []string
	var methods []string
	var response atomic.Value
	response.Store(`{"status":"running","research_id":"res-body"}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkInjected(t, r)
		if r.Method != http.MethodGet {
			t.Errorf("reconcile issued %s, want GET", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		escapedPaths = append(escapedPaths, r.URL.EscapedPath())
		methods = append(methods, r.Method)
		mu.Unlock()
		_, _ = io.WriteString(w, response.Load().(string))
	}))
	t.Cleanup(server.Close)
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL, ""), plugin.ProviderDeps{
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}

	// remoteRef takes precedence over operationID.
	receipt, err := handler.Reconcile(context.Background(), "op-ignored", "res/one")
	if err != nil || receipt.Status != spi.ActionStatusSucceeded {
		t.Fatalf("remoteRef reconcile = (%+v, %v)", receipt, err)
	}
	if receipt.RemoteRef != "res-body" {
		t.Fatalf("remoteRef reconcile receipt = %+v, want research_id from body", receipt)
	}

	// Fall back to by-op when remoteRef is blank.
	receipt, err = handler.Reconcile(context.Background(), "op/two", "")
	if err != nil || receipt.Status != spi.ActionStatusSucceeded {
		t.Fatalf("by-op reconcile = (%+v, %v)", receipt, err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		researchesPath + "/res%2Fone",
		researchesPath + "/by-op/op%2Ftwo",
	}
	if !slices.Equal(escapedPaths, want) {
		t.Fatalf("reconcile paths = %v, want %v", escapedPaths, want)
	}
	if !slices.Equal(methods, []string{http.MethodGet, http.MethodGet}) {
		t.Fatalf("reconcile methods = %v, want GET only", methods)
	}
}

func testRegistryAndEntrypoints(t *testing.T) {
	t.Parallel()
	registry := plugin.NewRegistry()
	eryaProvider := erya.NewProvider()
	r42Provider := r42.NewProvider()
	if err := registry.Register(eryaProvider); err != nil {
		t.Fatalf("register erya: %v", err)
	}
	if err := registry.Register(r42Provider); err != nil {
		t.Fatalf("register r42: %v", err)
	}
	if names := registry.Names(); !slices.Equal(names, []string{"erya", "r42"}) {
		t.Fatalf("registry names = %v", names)
	}
	schemaReg := lang.NewSchemaRegistry()
	if err := registry.RegisterSchemas(schemaReg); err != nil {
		t.Fatalf("RegisterSchemas: %v", err)
	}
	for _, want := range []struct {
		kind plugin.BlockKind
		name string
	}{
		{plugin.KindSignal, "erya_context_linked"},
		{plugin.KindReflex, "erya_record_observation"},
		{plugin.KindReflex, "r42_new_research"},
	} {
		if _, ok := schemaReg.Lookup(want.kind, want.name); !ok {
			t.Fatalf("schema %s %q not registered", want.kind, want.name)
		}
	}

	if r42Provider.Name() != "r42" {
		t.Fatalf("r42 Name = %q", r42Provider.Name())
	}
	schemas := r42Provider.Schemas()
	if len(schemas) != 1 {
		t.Fatalf("r42 schemas = %d, want 1", len(schemas))
	}
	schema := schemas[0]
	if err := schema.Validate(); err != nil {
		t.Fatalf("r42 schema invalid: %v", err)
	}
	if schema.Kind != plugin.KindReflex || schema.Provider != "r42" || schema.TypeName != actionResearch ||
		schema.Execution != spi.ExecutionPureNetworkIO || schema.Idempotency != spi.IdempotencyReconcilable {
		t.Fatalf("r42 schema metadata = %+v", schema)
	}
	for _, attr := range []string{"base_url", "token_ref", "topic_key", "workflow_plan", "brief", "inputs", "evidence_lineage"} {
		if _, ok := schema.Attributes[attr]; !ok {
			t.Fatalf("r42 schema missing attribute %q", attr)
		}
	}
	if !schema.Attributes["token_ref"].SecretRef {
		t.Fatal("r42 token_ref not marked SecretRef")
	}
	if schema.Outputs["research_id"] != cty.String {
		t.Fatalf("r42 research_id output type = %v", schema.Outputs["research_id"])
	}

	if _, err := r42Provider.NewPoller(plugin.CollectorSpec{SignalType: actionResearch}, plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("r42 NewPoller error = %v, want explicit unsupported error", err)
	}
	if _, err := r42Provider.NewActionHandler("r42_unknown", jsonConfig(t, "http://127.0.0.1:8080", ""), plugin.ProviderDeps{}); err == nil || !strings.Contains(err.Error(), "unsupported action type") {
		t.Fatalf("r42 unknown action error = %v", err)
	}
	// Exercise the exported Config type.
	cfg := r42.Config{BaseURL: "https://api.example.com", TokenRef: "secret.token"}
	if cfg.TokenRef == "" {
		t.Fatal("unreachable")
	}
}

func testForbiddenImports(t *testing.T) {
	t.Parallel()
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
	for _, dir := range []string{".", "../erya"} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			checked++
			full := dir + string(os.PathSeparator) + name
			file, err := parser.ParseFile(fset, full, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", full, err)
			}
			for _, imp := range file.Imports {
				path, err := strconv.Unquote(imp.Path.Value)
				if err != nil {
					t.Fatalf("unquote import %s in %s: %v", imp.Path.Value, full, err)
				}
				for _, fragment := range forbidden {
					if strings.Contains(path, fragment) {
						t.Errorf("%s imports forbidden package %q", full, path)
					}
				}
			}
		}
	}
	if checked < 4 {
		t.Fatalf("checked %d non-test Go files across both providers, want at least 4", checked)
	}
}

func testSecurityAndRedaction(t *testing.T) {
	t.Parallel()
	bad := []string{
		"",
		"http://api.example.com",
		"http://10.1.2.3:9000",
		"http://user:pass@127.0.0.1:8080",
		"https://user:pass@api.example.com",
		"ftp://127.0.0.1",
		"http://127.0.0.1:8080?x=1",
		"http://127.0.0.1:8080#frag",
	}
	for _, base := range bad {
		if _, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, base, ""), plugin.ProviderDeps{}); err == nil {
			t.Errorf("r42 accepted insecure base_url %q", base)
		}
	}
	for _, base := range []string{"http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]:8080", "https://api.example.com"} {
		if _, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, base, ""), plugin.ProviderDeps{}); err != nil {
			t.Errorf("r42 rejected safe base_url %q: %v", base, err)
		}
	}
	if _, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, "http://127.0.0.1:8080", "bad..ref"), plugin.ProviderDeps{}); err == nil {
		t.Error("r42 accepted invalid token_ref")
	}
	if _, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, "http://127.0.0.1:8080", "secret.r42_token.ref"), plugin.ProviderDeps{}); err == nil {
		t.Error("r42 accepted token_ref without secret resolver")
	}

	var mu sync.Mutex
	var seenURI string
	var seenAuth string
	status := http.StatusCreated
	responseBody := `{"research_id":"res-1"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkInjected(t, r)
		mu.Lock()
		seenURI = r.RequestURI
		seenAuth = r.Header.Get("Authorization")
		code := status
		body := responseBody
		mu.Unlock()
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	secrets, err := plugin.NewStaticSecretResolver(map[string]string{"secret.r42_token.ref": canarySecret})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := r42.NewProvider().NewActionHandler(actionResearch, jsonConfig(t, server.URL+"/", "secret.r42_token.ref"), plugin.ProviderDeps{
		Secrets:    secrets,
		HTTPClient: testHTTPClient(server),
		Now:        fixedClock,
	})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	if _, err := handler.Execute(context.Background(), researchRequest(t, "op-slash", map[string]any{"topic_key": "euv"})); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	mu.Lock()
	if seenURI != researchesPath {
		t.Fatalf("trailing slash produced URI %q, want %q", seenURI, researchesPath)
	}
	if seenAuth != "Bearer "+canarySecret {
		t.Fatalf("Authorization = %q", seenAuth)
	}
	status = http.StatusInternalServerError
	responseBody = `{"error":"rejected token ` + canarySecret + `"}`
	mu.Unlock()

	receipt, err := handler.Execute(context.Background(), researchRequest(t, "op-500", map[string]any{"topic_key": "euv"}))
	if err == nil || receipt.Status != spi.ActionStatusUnknown {
		t.Fatalf("500 execute = (%+v, %v), want unknown with error", receipt, err)
	}
	if strings.Contains(receipt.ErrorMessage, canarySecret) || strings.Contains(err.Error(), canarySecret) {
		t.Fatalf("token leaked: message=%q err=%q", receipt.ErrorMessage, err.Error())
	}
	if receipt.ErrorMessage == "" {
		t.Fatal("500 receipt missing sanitized error message")
	}

	mu.Lock()
	status = http.StatusOK
	responseBody = `{"status":"running","error":"token ` + canarySecret + `"}`
	mu.Unlock()
	reconciled, err := handler.Reconcile(context.Background(), "op-500", "")
	if err != nil || reconciled.Status != spi.ActionStatusSucceeded {
		t.Fatalf("reconcile = (%+v, %v)", reconciled, err)
	}
	if strings.Contains(reconciled.ErrorMessage, canarySecret) {
		t.Fatal("token leaked in reconcile ErrorMessage")
	}
}

const section54Rules = `
signal "erya_context_linked" "context_links" {
  base_url  = "https://erya.example.com"
  token_ref = secret.erya_token.ref
}

reflex "erya_record_observation" "record_euv_evidence" {
  on           = signal.erya_context_linked.context_links
  when         = self.event.relation != ""
  topic        = "china_euv_supply_chain"
  story_key    = self.event.entity_key
  evidence_key = self.event.event_id
  polarity     = "positive"
  is_retracted = false
  artifact_ref = self.event.event_id
}

reflex "r42_new_research" "euv_gap_and_market_study" {
  on            = signal.erya_context_linked.context_links
  when          = self.event.relation == "breakthrough"
  topic_key     = self.event.entity_key
  workflow_plan = "s3://machine-plans/r42/tech-chokepoint-and-market-impact.r42plan"
  brief         = self.event.relation
  inputs = {
    seed_news_text     = self.event.entity_key
    research_questions = ["how far behind?", "market impact?"]
  }
  evidence_lineage = [self.event.event_id]
}
`

func testCompileProviderRules(t *testing.T) {
	t.Parallel()
	loaded, parseDiags, err := lang.LoadSourceBytes("section54.nerv.hcl", []byte(section54Rules))
	if err != nil || parseDiags.HasErrors() {
		t.Fatalf("invalid HCL fixture: %v; %v", err, parseDiags)
	}
	registry := plugin.NewRegistry()
	schemas := lang.NewSchemaRegistry()
	if err := registry.Register(erya.NewProvider()); err != nil {
		t.Fatalf("register erya: %v", err)
	}
	if err := registry.Register(r42.NewProvider()); err != nil {
		t.Fatalf("register r42: %v", err)
	}
	if err := registry.RegisterSchemas(schemas); err != nil {
		t.Fatalf("register schemas: %v", err)
	}
	plan, diags, err := lang.CompileModule(loaded, schemas, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile: err=%v diags=%v", err, diags)
	}
	if plan.NibRequired || len(plan.Signals) != 1 || len(plan.Reflexes) != 2 {
		t.Fatalf("wrong compiled rule shape: signals=%d reflexes=%d nib=%v", len(plan.Signals), len(plan.Reflexes), plan.NibRequired)
	}
	if plan.Reflexes[0].Idempotency != spi.IdempotencyIdempotent || plan.Reflexes[1].Idempotency != spi.IdempotencyReconcilable {
		t.Fatalf("reflex idempotency = %q / %q", plan.Reflexes[0].Idempotency, plan.Reflexes[1].Idempotency)
	}
}

func testSection54ExpressionsResolve(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/events/context-links" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, `{"events":[{"event_id":"ev-euv","entity_key":"euv","relation":"breakthrough","occurred_at":"2026-07-20T08:55:00Z","payload":{}}],"next_cursor":"n1"}`)
	}))
	t.Cleanup(server.Close)

	poll, err := erya.NewProvider().NewPoller(plugin.CollectorSpec{
		ID:         "context_links",
		Provider:   "erya",
		SignalType: "erya_context_linked",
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

	eventMap := runtimeEventMap(result.Events[0])
	if eventMap["entity_key"] != "euv" || eventMap["relation"] != "breakthrough" {
		t.Fatalf("runtime event map = %#v, want entity_key=euv relation=breakthrough", eventMap)
	}

	loaded, parseDiags, err := lang.LoadSourceBytes("section54.nerv.hcl", []byte(section54Rules))
	if err != nil || parseDiags.HasErrors() {
		t.Fatalf("invalid HCL fixture: %v; %v", err, parseDiags)
	}
	registry := plugin.NewRegistry()
	schemas := lang.NewSchemaRegistry()
	if err := registry.Register(erya.NewProvider()); err != nil {
		t.Fatalf("register erya: %v", err)
	}
	if err := registry.Register(r42.NewProvider()); err != nil {
		t.Fatalf("register r42: %v", err)
	}
	if err := registry.RegisterSchemas(schemas); err != nil {
		t.Fatalf("register schemas: %v", err)
	}
	plan, diags, err := lang.CompileModule(loaded, schemas, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil {
		t.Fatalf("compile: err=%v diags=%v", err, diags)
	}
	evaluator, err := replay.NewExprEvaluator(plan)
	if err != nil {
		t.Fatalf("NewExprEvaluator: %v", err)
	}
	evalCtx := replay.EvalContext{SelfEvent: eventMap}

	whenObservation, err := evaluator.EvalReflexWhen("reflex.erya_record_observation.record_euv_evidence", evalCtx)
	if err != nil || !whenObservation {
		t.Fatalf("erya_record_observation when = (%v, %v), want (true, nil)", whenObservation, err)
	}
	observationAttrs, err := evaluator.EvalReflexAttrs("reflex.erya_record_observation.record_euv_evidence", evalCtx)
	if err != nil {
		t.Fatalf("EvalReflexAttrs erya_record_observation: %v", err)
	}
	if observationAttrs["story_key"] != "euv" {
		t.Fatalf("erya_record_observation story_key = %#v, want euv", observationAttrs["story_key"])
	}

	whenResearch, err := evaluator.EvalReflexWhen("reflex.r42_new_research.euv_gap_and_market_study", evalCtx)
	if err != nil || !whenResearch {
		t.Fatalf("r42_new_research when = (%v, %v), want (true, nil)", whenResearch, err)
	}
	researchAttrs, err := evaluator.EvalReflexAttrs("reflex.r42_new_research.euv_gap_and_market_study", evalCtx)
	if err != nil {
		t.Fatalf("EvalReflexAttrs r42_new_research: %v", err)
	}
	if researchAttrs["topic_key"] != "euv" || researchAttrs["brief"] != "breakthrough" {
		t.Fatalf("r42_new_research attrs = %#v, want topic_key=euv brief=breakthrough", researchAttrs)
	}
	inputs, ok := researchAttrs["inputs"].(map[string]any)
	if !ok || inputs["seed_news_text"] != "euv" {
		t.Fatalf("r42_new_research inputs = %#v, want seed_news_text=euv", researchAttrs["inputs"])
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
