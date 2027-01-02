package nibadapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestNibCodeEval_Adversarial(t *testing.T) {
	t.Parallel()
	t.Run("probe2_singleflight_cancel_and_cache_hit", testEvalSingleflightCancelAndCacheHit)
	t.Run("probe3_offline_run_and_failed_build_retry", testEvalOfflineRunAndFailedBuildRetry)
	t.Run("probe4_persistent_store_and_manifest_invalidation", testEvalPersistentStoreAndManifestInvalidation)
	t.Run("probe5_static_imports", testEvalStaticImports)
}

func TestNibCodeEval_CompileDeadlinePreventsRunSubmission(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCompile := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer releaseCompile()

	harness := newEvalTestHarness(t, false, release)
	adapter := harness.adapter(t, nil)
	payload := rustEvalPayload(t, "dev")
	request := evalTaskRequest("op-compile-timeout", "nib_rust_eval", payload)
	request.Timeout = 50 * time.Millisecond

	type runOutcome struct {
		result spi.TaskResult
		err    error
	}
	done := make(chan runOutcome, 1)
	go func() {
		result, err := adapter.TaskRunner().RunTask(context.Background(), request)
		done <- runOutcome{result: result, err: err}
	}()

	select {
	case <-harness.compileObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("compile request did not reach the fake nib server")
	}

	releaseTimer := time.AfterFunc(500*time.Millisecond, releaseCompile)
	defer releaseTimer.Stop()

	var outcome runOutcome
	select {
	case outcome = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunTask did not return after the compile request deadline")
	}
	select {
	case <-release:
		t.Fatal("RunTask returned only after the held compile was released")
	default:
	}
	if outcome.result.Status != spi.TaskStatusTimeout || !errors.Is(outcome.err, context.DeadlineExceeded) {
		t.Fatalf("RunTask(cold compile timeout) = %+v, err = %v, want Timeout/DeadlineExceeded", outcome.result, outcome.err)
	}
	compileCalls, runCalls := harness.counts()
	if compileCalls != 1 {
		t.Fatalf("compile submissions = %d, want 1", compileCalls)
	}
	if runCalls != 0 {
		t.Fatalf("phase=run submissions = %d, want 0", runCalls)
	}
}

type evalTestHarness struct {
	inner *fakeNibServer
	outer *httptest.Server

	mu               sync.Mutex
	compileCalls     int
	runCalls         int
	compileTaskIDs   []string
	compilePayloads  []map[string]any
	runPayloads      []map[string]any
	failFirstCompile bool
	compileGate      <-chan struct{}
	compileObserved  chan struct{}
	artifactRef      string
}

func newEvalTestHarness(t *testing.T, failFirstCompile bool, compileGate <-chan struct{}) *evalTestHarness {
	t.Helper()
	harness := &evalTestHarness{
		inner:            newFakeNibServer(t),
		failFirstCompile: failFirstCompile,
		compileGate:      compileGate,
		compileObserved:  make(chan struct{}, 1),
		artifactRef:      "artifact://eval/compiled",
	}
	harness.outer = httptest.NewServer(http.HandlerFunc(harness.serveHTTP))
	t.Cleanup(harness.outer.Close)
	return harness
}

func (h *evalTestHarness) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks" {
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			writeFakeAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(rawBody))
		r.ContentLength = int64(len(rawBody))
		var envelope struct {
			Spec fakeTaskSpec `json:"spec"`
		}
		if err := json.Unmarshal(rawBody, &envelope); err == nil {
			var payload map[string]any
			_ = json.Unmarshal(envelope.Spec.Payload, &payload)
			switch payloadString(payload, "phase") {
			case "compile":
				h.handleCompileSubmit(envelope.Spec.TaskID, payload, r.Context())
			case "run":
				h.mu.Lock()
				h.runCalls++
				h.runPayloads = append(h.runPayloads, cloneEvalMap(payload))
				h.mu.Unlock()
				h.configureSuccess(envelope.Spec.TaskID, []byte(`{"answer":42}`))
			}
		}
	}
	h.inner.ServeHTTP(w, r)
}

func (h *evalTestHarness) handleCompileSubmit(taskID string, payload map[string]any, requestCtx context.Context) {
	h.mu.Lock()
	h.compileCalls++
	callNumber := h.compileCalls
	h.compileTaskIDs = append(h.compileTaskIDs, taskID)
	h.compilePayloads = append(h.compilePayloads, cloneEvalMap(payload))
	gate := h.compileGate
	fail := h.failFirstCompile && callNumber == 1
	h.mu.Unlock()

	if gate != nil {
		select {
		case h.compileObserved <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-requestCtx.Done():
			return
		}
	}
	if fail {
		h.inner.setSubmitStatusFor(taskID, "FAILED")
		return
	}
	compileOutput, _ := json.Marshal(map[string]any{"artifact_ref": h.artifactRef})
	h.configureSuccess(taskID, compileOutput)
}

func (h *evalTestHarness) configureSuccess(taskID string, resultData []byte) {
	key := "ns/nerv/blobs/sha256/" + sha256Hex(resultData)
	h.inner.seedBlob(key, resultData)
	digest := "sha256:" + sha256Hex(resultData)
	refs := []fakeArtifactRef{{
		Name:      "result.json",
		RelPath:   "result.json",
		BlobKey:   key,
		Digest:    digest,
		SizeBytes: int64(len(resultData)),
	}}
	terminal := &fakeTerminalReceipt{
		TaskID:        taskID,
		Generation:    1,
		Status:        "SUCCEEDED",
		OutcomeDigest: aggregateOutcomeDigest(refs),
		ArtifactRefs:  refs,
		FinishedAt:    fixedTestNow,
	}
	h.inner.setSubmitTerminalFor(taskID, "SUCCEEDED", terminal)
}

func (h *evalTestHarness) adapter(t *testing.T, cacheStore store.Store) *nibadapter.Adapter {
	t.Helper()
	adapter, err := nibadapter.New(nibadapter.Config{
		BaseURL:        h.outer.URL,
		BearerToken:    testBearerToken,
		HTTPClient:     &http.Client{Timeout: 5 * time.Second},
		PollInterval:   time.Millisecond,
		CleanupTimeout: 2 * time.Second,
		Now:            func() time.Time { return fixedTestNow },
		EvalCacheStore: cacheStore,
	})
	if err != nil {
		t.Fatalf("nibadapter.New() error = %v", err)
	}
	return adapter
}

func (h *evalTestHarness) counts() (compileCalls, runCalls int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.compileCalls, h.runCalls
}

func testEvalSingleflightCancelAndCacheHit(t *testing.T) {
	release := make(chan struct{})
	harness := newEvalTestHarness(t, false, release)
	adapter := harness.adapter(t, nil)
	payload := rustEvalPayload(t, "dev")

	const workers = 8
	contexts := make([]context.Context, workers)
	cancels := make([]context.CancelFunc, workers)
	results := make([]spi.TaskResult, workers)
	errs := make([]error, workers)
	done := make(chan int, workers)
	for index := 0; index < workers; index++ {
		contexts[index], cancels[index] = context.WithCancel(context.Background())
		go func(worker int) {
			results[worker], errs[worker] = adapter.TaskRunner().RunTask(
				contexts[worker],
				evalTaskRequest(fmt.Sprintf("op-rust-%d", worker), "nib_rust_eval", payload),
			)
			done <- worker
		}(index)
	}

	select {
	case <-harness.compileObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("compile request did not reach the fake nib server")
	}
	cancels[0]()
	select {
	case worker := <-done:
		if worker != 0 {
			t.Fatalf("worker %d finished before canceled waiter", worker)
		}
		if !errors.Is(errs[0], context.Canceled) {
			t.Fatalf("canceled waiter error = %v, want context.Canceled", errs[0])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled waiter did not return promptly")
	}
	close(release)

	for completed := 0; completed < workers-1; completed++ {
		select {
		case worker := <-done:
			if worker == 0 {
				t.Fatalf("worker 0 completed twice")
			}
			if errs[worker] != nil || results[worker].Status != spi.TaskStatusSucceeded {
				t.Fatalf("worker %d result = %+v, err = %v", worker, results[worker], errs[worker])
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d waiters completed", completed, workers-1)
		}
	}
	for _, cancel := range cancels {
		cancel()
	}

	compileCalls, runCalls := harness.counts()
	if compileCalls != 1 || runCalls != workers-1 {
		t.Fatalf("calls after singleflight = compile %d, run %d; want compile 1, run %d", compileCalls, runCalls, workers-1)
	}
	if _, err := adapter.TaskRunner().RunTask(context.Background(), evalTaskRequest("op-rust-cached", "nib_rust_eval", payload)); err != nil {
		t.Fatalf("cached RunTask error = %v", err)
	}
	compileCalls, runCalls = harness.counts()
	if compileCalls != 1 || runCalls != workers {
		t.Fatalf("calls after cache hit = compile %d, run %d; want compile 1, run %d", compileCalls, runCalls, workers)
	}
}

func testEvalOfflineRunAndFailedBuildRetry(t *testing.T) {
	harness := newEvalTestHarness(t, true, nil)
	adapter := harness.adapter(t, nil)
	payload := rustEvalPayload(t, "dev")
	ctx := context.Background()

	if _, err := adapter.PrewarmCodeEval(ctx, "nib_rust_eval", payload); err == nil {
		t.Fatal("first compile unexpectedly succeeded")
	}
	if _, err := adapter.PrewarmCodeEval(ctx, "nib_rust_eval", payload); err != nil {
		t.Fatalf("retry compile error = %v", err)
	}
	harness.mu.Lock()
	compileCalls := harness.compileCalls
	compileTaskIDs := append([]string(nil), harness.compileTaskIDs...)
	compilePayloads := make([]map[string]any, len(harness.compilePayloads))
	for index := range harness.compilePayloads {
		compilePayloads[index] = cloneEvalMap(harness.compilePayloads[index])
	}
	harness.mu.Unlock()
	if compileCalls != 2 || len(compileTaskIDs) != 2 || compileTaskIDs[0] == compileTaskIDs[1] {
		t.Fatalf("compile attempts = %d ids = %v, want 2 unique task IDs", compileCalls, compileTaskIDs)
	}
	for index, compilePayload := range compilePayloads {
		if payloadString(compilePayload, "phase") != "compile" {
			t.Fatalf("compile payload %d phase = %v", index, compilePayload["phase"])
		}
		if payloadBool(compilePayload, "verify_lockfile") != true {
			t.Fatalf("compile payload %d verify_lockfile = %v", index, compilePayload["verify_lockfile"])
		}
		assertStringSlice(t, compilePayload["cache_mounts"], []string{"cargo_home", "sccache"})
	}

	result, err := adapter.TaskRunner().RunTask(ctx, evalTaskRequest("op-offline", "nib_rust_eval", payload))
	if err != nil || result.Status != spi.TaskStatusSucceeded {
		t.Fatalf("RunTask(offline) = %+v, err = %v", result, err)
	}
	harness.mu.Lock()
	compileAfterRun := harness.compileCalls
	runPayloads := make([]map[string]any, len(harness.runPayloads))
	for index := range harness.runPayloads {
		runPayloads[index] = cloneEvalMap(harness.runPayloads[index])
	}
	harness.mu.Unlock()
	if compileAfterRun != 2 {
		t.Fatalf("compile calls after cached run = %d, want 2", compileAfterRun)
	}
	if len(runPayloads) != 1 {
		t.Fatalf("run submissions = %d, want 1", len(runPayloads))
	}
	runPayload := runPayloads[0]
	if payloadString(runPayload, "phase") != "run" {
		t.Fatalf("run phase = %v", runPayload["phase"])
	}
	if payloadString(runPayload, "network") != "none" {
		t.Fatalf("run network = %v, want none", runPayload["network"])
	}
	for _, field := range []string{"offline", "frozen", "read_only_fs"} {
		if payloadBool(runPayload, field) != true {
			t.Fatalf("run %s = %v, want true", field, runPayload[field])
		}
	}
	if payloadString(runPayload, "artifact_ref") != harness.artifactRef {
		t.Fatalf("run artifact_ref = %v, want %q", runPayload["artifact_ref"], harness.artifactRef)
	}
	input, ok := runPayload["input"].(map[string]any)
	if !ok || input["n"] != float64(7) {
		t.Fatalf("run input = %#v, want map with n=7", runPayload["input"])
	}
}

func testEvalPersistentStoreAndManifestInvalidation(t *testing.T) {
	harness := newEvalTestHarness(t, false, nil)
	cacheStore := store.NewMemStore()
	ctx := context.Background()
	payload := goEvalPayload(t, "module example.com/eval\n\ngo 1.24\n")

	first := harness.adapter(t, cacheStore)
	if _, err := first.PrewarmCodeEval(ctx, "nib_go_eval", payload); err != nil {
		t.Fatalf("first PrewarmCodeEval error = %v", err)
	}
	second := harness.adapter(t, cacheStore)
	if _, err := second.PrewarmCodeEval(ctx, "nib_go_eval", payload); err != nil {
		t.Fatalf("cold-restart PrewarmCodeEval error = %v", err)
	}
	compileCalls, _ := harness.counts()
	if compileCalls != 1 {
		t.Fatalf("compile calls after persistent cache hit = %d, want 1", compileCalls)
	}

	modified := goEvalPayload(t, "module example.com/eval\n\ngo 1.25\n")
	if _, err := second.PrewarmCodeEval(ctx, "nib_go_eval", modified); err != nil {
		t.Fatalf("modified-manifest PrewarmCodeEval error = %v", err)
	}
	compileCalls, _ = harness.counts()
	if compileCalls != 2 {
		t.Fatalf("compile calls after manifest change = %d, want 2", compileCalls)
	}
}

func testEvalStaticImports(t *testing.T) {
	t.Parallel()
	checkFile := func(path string, wantProviderImport bool) {
		t.Helper()
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		foundProvider := false
		for _, imp := range file.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import %s in %s: %v", imp.Path.Value, path, err)
			}
			if importPath == "os/exec" {
				t.Fatalf("%s imports forbidden os/exec", path)
			}
			if importPath == "github.com/lonegunmanb/nerv/providers/nib" {
				foundProvider = true
			}
			if strings.HasPrefix(path, "../../providers/nib") && isForbiddenEvalImport(importPath) {
				t.Fatalf("%s imports forbidden package %q", path, importPath)
			}
		}
		if wantProviderImport && !foundProvider {
			t.Fatalf("%s does not import providers/nib", path)
		}
	}
	checkFile("eval_cache.go", true)
	checkFile("../../providers/nib/code_eval.go", false)
}

func evalTaskRequest(operationID, taskType string, payload []byte) spi.TaskRequest {
	return spi.TaskRequest{
		OperationID: operationID,
		Provider:    "nib",
		TaskType:    taskType,
		Execution:   spi.ExecutionComplexOffload,
		Timeout:     5 * time.Second,
		PayloadJSON: payload,
		Causal:      causalEnvelope(operationID),
	}
}

func rustEvalPayload(t *testing.T, profile string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"code":              "fn main() { println!(\"ok\"); }\n",
		"cargo_toml":        "[package]\nname = \"eval\"\nversion = \"0.1.0\"\n",
		"cargo_lock":        "version = 3\n",
		"toolchain_version": "1.82.0",
		"profile":           profile,
		"input":             map[string]any{"n": 7},
	})
	if err != nil {
		t.Fatalf("marshal rust eval payload: %v", err)
	}
	return raw
}

func goEvalPayload(t *testing.T, goMod string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"code":              "package main\n\nfunc main() {}\n",
		"go_mod":            goMod,
		"go_sum":            "example.com/dep v1.0.0 h1:abc\n",
		"toolchain_version": "go1.24.0",
		"input":             map[string]any{"n": 7},
	})
	if err != nil {
		t.Fatalf("marshal go eval payload: %v", err)
	}
	return raw
}

func cloneEvalMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	raw, err := json.Marshal(source)
	if err != nil {
		return source
	}
	var cloned map[string]any
	if err := json.Unmarshal(raw, &cloned); err != nil {
		return source
	}
	return cloned
}

func payloadString(payload map[string]any, key string) string {
	value, _ := payload[key].(string)
	return value
}

func payloadBool(payload map[string]any, key string) bool {
	value, _ := payload[key].(bool)
	return value
}

func assertStringSlice(t *testing.T, raw any, want []string) {
	t.Helper()
	values, ok := raw.([]any)
	if !ok || len(values) != len(want) {
		t.Fatalf("slice = %#v, want %v", raw, want)
	}
	for index, expected := range want {
		if values[index] != expected {
			t.Fatalf("slice[%d] = %v, want %q", index, values[index], expected)
		}
	}
}

func isForbiddenEvalImport(path string) bool {
	return path == "github.com/lonegunmanb/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/nib/") ||
		path == "github.com/lonegunmanb/sofa/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/sofa/nib/") ||
		path == "github.com/lonegunmanb/nerv/adapters/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/nerv/adapters/nib/")
}
